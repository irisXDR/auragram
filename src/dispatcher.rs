//  auragram - Telegram MTProto API Client Library for Rust
//  Copyright (C) 2026-present irisXDR <https://github.com/irisXDR>
//
//  This file is part of auragram.
//
//  auragram is free software: you can redistribute it and/or modify
//  it under the terms of the GNU Affero General Public License v3.0 as published
//  by the Free Software Foundation, either version 3 of the License, or
//  (at your option) any later version.
//
//  auragram is distributed in the hope that it will be useful,
//  but WITHOUT ANY WARRANTY; without even the implied warranty of
//  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
//  GNU Affero General Public License v3.0 for more details.
//
//  auragram is inspired from Pyroblack <https://github.com/eymarv/pyroblack>
//
//  You should have received a copy of the GNU Affero General Public License v3.0
//  along with auragram.  If not, see <http://www.gnu.org/licenses/>.

use crate::client::Client;
pub use crate::filters::UpdateFilter;
pub use crate::handlers::{BoxedHandlerFuture, UpdateContext, UpdateHandler};
use crate::tl::generated::types;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::RwLock;

fn unix_now() -> i32 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_secs().min(i32::MAX as u64) as i32)
        .unwrap_or_default()
}

fn update_pts(update: &types::Update) -> Option<i32> {
    match update {
        // Channel update pts values are scoped to their channel and must not
        // advance the account-wide recovery checkpoint.
        types::Update::UpdateNewMessage(value) => Some(value.pts),
        types::Update::UpdateEditMessage(value) => Some(value.pts),
        types::Update::UpdateDeleteMessages(value) => Some(value.pts),
        _ => None,
    }
}

fn state_fields(state: &types::UpdatesState) -> (i32, i32, i32, i32) {
    let types::UpdatesState::UpdatesState(value) = state;
    (value.pts, value.qts, value.date, value.seq)
}

fn message_update(message: types::Message) -> types::Update {
    let channel = matches!(message, types::Message::Message(ref value) if matches!(*value.peer_id, types::Peer::PeerChannel(_)));
    let message = Box::new(message);
    if channel {
        types::Update::UpdateNewChannelMessage(types::ctor::UpdateNewChannelMessage {
            message,
            pts: 0,
            pts_count: 0,
        })
    } else {
        types::Update::UpdateNewMessage(types::ctor::UpdateNewMessage {
            message,
            pts: 0,
            pts_count: 0,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitForError {
    Timeout,
    Closed,
}

impl std::fmt::Display for WaitForError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout => formatter.write_str("timed out waiting for update"),
            Self::Closed => formatter.write_str("update listener closed"),
        }
    }
}

impl std::error::Error for WaitForError {}

pub struct Dispatcher {
    client: Arc<Client>,
    handlers: Arc<RwLock<Vec<(usize, UpdateFilter, UpdateHandler)>>>,
    next_handler_id: AtomicUsize,
}

impl Dispatcher {
    pub fn new(client: Arc<Client>) -> Arc<Self> {
        Arc::new(Self {
            client,
            handlers: Arc::new(RwLock::new(Vec::new())),
            next_handler_id: AtomicUsize::new(1),
        })
    }

    pub async fn on<F, Fut>(&self, filter: UpdateFilter, handler: F) -> usize
    where
        F: Fn(UpdateContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler: UpdateHandler = Arc::new(move |context| Box::pin(handler(context)));
        let id = self.next_handler_id.fetch_add(1, Ordering::Relaxed);
        self.handlers.write().await.push((id, filter, handler));
        id
    }

    pub async fn remove_handler(&self, id: usize) -> bool {
        let mut handlers = self.handlers.write().await;
        let before = handlers.len();
        handlers.retain(|(handler_id, _, _)| *handler_id != id);
        handlers.len() != before
    }

    /// Register a temporary one-shot listener and return the first matching
    /// update context. This is the Rust equivalent of pyromod's
    /// `listen`/`wait_for_message` conversational primitive.
    pub async fn wait_for(
        &self,
        filter: UpdateFilter,
        timeout: Duration,
    ) -> Result<UpdateContext, WaitForError> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let sender = Arc::new(std::sync::Mutex::new(Some(sender)));
        let handler_id = self
            .on(filter, move |context| {
                let sender = sender.clone();
                async move {
                    if let Some(sender) = sender.lock().ok().and_then(|mut value| value.take()) {
                        let _ = sender.send(context);
                    }
                }
            })
            .await;
        let result = tokio::time::timeout(timeout, receiver).await;
        self.remove_handler(handler_id).await;
        match result {
            Ok(Ok(context)) => Ok(context),
            Ok(Err(_)) => Err(WaitForError::Closed),
            Err(_) => Err(WaitForError::Timeout),
        }
    }

    pub async fn dispatch(&self, update: types::Update) {
        let context = UpdateContext {
            client: self.client.clone(),
            update,
        };
        let handlers = self.handlers.read().await.clone();
        let mut tasks = Vec::new();
        for (_, filter, handler) in handlers {
            if filter.matches(&context) {
                let context = context.clone();
                tasks.push(tokio::spawn(async move { handler(context).await }));
            }
        }
        for task in tasks {
            let _ = task.await;
        }
    }

    /// Recover updates missed while the process was offline. Recovery is
    /// commit-after-dispatch: checkpoints are durable only after recovered
    /// handlers complete, so a crash can cause at-least-once duplication but
    /// does not guarantee the absence of update gaps.
    pub async fn recover_missed_updates(&self) -> Result<(), crate::client::ClientError> {
        let types::UpdatesState::UpdatesState(current) = self.client.updates_state().await?;
        let Some(saved) = self.client.load_stored_update_state()? else {
            self.client
                .save_stored_update_state(crate::storage::StoredUpdateState {
                    pts: current.pts,
                    qts: current.qts,
                    date: current.date,
                    seq: current.seq,
                })?;
            return Ok(());
        };
        if saved.pts >= current.pts {
            return Ok(());
        }
        let mut pts = saved.pts;
        let mut qts = saved.qts;
        let mut date = saved.date;
        for _round in 0..100 {
            match self
                .client
                .updates_difference(pts, qts, date, 10_000)
                .await?
            {
                types::UpdatesDifference::UpdatesDifference(diff) => {
                    self.client.cache_users(&diff.users);
                    self.client.cache_chats(&diff.chats);
                    for message in diff.new_messages {
                        self.dispatch(message_update(message)).await;
                    }
                    for update in diff.other_updates {
                        self.dispatch(update).await;
                    }
                    let (pts, qts, date, seq) = state_fields(&diff.state);
                    self.client
                        .save_stored_update_state(crate::storage::StoredUpdateState {
                            pts,
                            qts,
                            date,
                            seq,
                        })?;
                    break;
                }
                types::UpdatesDifference::UpdatesDifferenceSlice(diff) => {
                    self.client.cache_users(&diff.users);
                    self.client.cache_chats(&diff.chats);
                    for message in diff.new_messages {
                        self.dispatch(message_update(message)).await;
                    }
                    for update in diff.other_updates {
                        self.dispatch(update).await;
                    }
                    let (next_pts, next_qts, next_date, next_seq) =
                        state_fields(&diff.intermediate_state);
                    pts = next_pts;
                    qts = next_qts;
                    date = next_date;
                    self.client
                        .save_stored_update_state(crate::storage::StoredUpdateState {
                            pts,
                            qts,
                            date,
                            seq: next_seq,
                        })?;
                }
                types::UpdatesDifference::UpdatesDifferenceTooLong(diff) => {
                    pts = diff.pts;
                }
                types::UpdatesDifference::UpdatesDifferenceEmpty(diff) => {
                    self.client
                        .save_stored_update_state(crate::storage::StoredUpdateState {
                            pts: current.pts,
                            qts: current.qts,
                            date: diff.date,
                            seq: diff.seq,
                        })?;
                    break;
                }
            }
        }
        Ok(())
    }

    /// Runs the update loop until the client connection or update stream fails.
    /// The caller owns process-level restart policy; use `run_forever` for an
    /// automatically resubscribing loop.
    pub async fn run(self: &Arc<Self>) -> Result<(), crate::client::ClientError> {
        self.recover_missed_updates().await?;
        let mut receiver = self.client.subscribe_updates().await?;
        // Subscribe before asking Telegram to start delivery on this session;
        // reversing the ordering can drop updates emitted between the two
        // calls after a reconnect.
        self.client.enable_updates().await?;
        loop {
            let updates = self.client.next_updates(&mut receiver).await?;
            for update in updates {
                let pts = update_pts(&update);
                let dispatcher = self.clone();
                // Handlers may wait for later updates, so dispatch must not block the loop.
                // Completion may be out of order; only advance the stored checkpoint.
                tokio::spawn(async move {
                    dispatcher.dispatch(update).await;
                    if let Some(pts) = pts {
                        if let Err(error) = dispatcher.client.advance_stored_update_pts(pts, unix_now()) {
                            tracing::warn!(%error, "could not save update checkpoint");
                        }
                    }
                });
            }
        }
    }

    pub async fn run_forever(self: &Arc<Self>) {
        loop {
            if let Err(err) = self.run().await {
                tracing::warn!(error = %err, "auragram dispatcher interrupted; resubscribing");
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::update_message;
    use crate::client::expand_short_update;

    const SELF_ID: i64 = 123;
    const CORRESPONDENT: i64 = 777;

    fn private_update(out: bool) -> types::Update {
        expand_short_update(
            types::Updates::UpdateShortMessage(types::ctor::UpdateShortMessage {
                out,
                mentioned: false,
                media_unread: false,
                silent: false,
                id: 42,
                user_id: CORRESPONDENT,
                message: "hello".into(),
                pts: 10,
                pts_count: 1,
                date: 1_700_000_000,
                fwd_from: None,
                via_bot_id: None,
                reply_to: None,
                entities: None,
                ttl_period: None,
            }),
            SELF_ID,
        )
        .expect("compact private fixture")
    }

    fn message_from(update: &types::Update) -> types::ctor::Message {
        let types::Update::UpdateNewMessage(update) = update else {
            panic!("fixture is not a new-message update");
        };
        match update.message.as_ref() {
            types::Message::Message(message) => message.clone(),
            _ => panic!("fixture is not a full message"),
        }
    }

    fn boxed_message(update: &types::Update) -> Box<types::Message> {
        Box::new(types::Message::Message(message_from(update)))
    }

    #[test]
    fn from_user_uses_actual_sender_for_private_messages() {
        let incoming = private_update(false);
        let outgoing = private_update(true);
        let filter = UpdateFilter::FromUser(CORRESPONDENT);
        assert!(filter.matches_update(&incoming));
        assert!(!filter.matches_update(&outgoing));
    }

    #[test]
    fn channel_post_requires_post_flag() {
        let mut message = message_from(&private_update(false));
        message.peer_id = Box::new(types::ctor::PeerChannel { channel_id: 900 }.into());
        message.post = false;
        let make = |post: bool| {
            let mut message = message.clone();
            message.post = post;
            types::Update::UpdateNewChannelMessage(types::ctor::UpdateNewChannelMessage {
                message: Box::new(types::Message::Message(message)),
                pts: 1,
                pts_count: 1,
            })
        };
        assert!(!UpdateFilter::ChannelPost.matches_update(&make(false)));
        assert!(UpdateFilter::ChannelPost.matches_update(&make(true)));
    }

    #[test]
    fn scheduled_and_business_messages_join_new_and_edited_filters() {
        let fixture = private_update(false);
        let scheduled =
            types::Update::UpdateNewScheduledMessage(types::ctor::UpdateNewScheduledMessage {
                message: boxed_message(&fixture),
            });
        assert!(UpdateFilter::NewMessage.matches_update(&scheduled));

        let business_new =
            types::Update::UpdateBotNewBusinessMessage(types::ctor::UpdateBotNewBusinessMessage {
                connection_id: "connection".into(),
                message: boxed_message(&fixture),
                reply_to_message: None,
                qts: 1,
            });
        assert!(UpdateFilter::NewMessage.matches_update(&business_new));

        let business_edit = types::Update::UpdateBotEditBusinessMessage(
            types::ctor::UpdateBotEditBusinessMessage {
                connection_id: "connection".into(),
                message: boxed_message(&fixture),
                reply_to_message: None,
                qts: 2,
            },
        );
        assert!(UpdateFilter::EditedMessage.matches_update(&business_edit));
        assert!(!UpdateFilter::NewMessage.matches_update(&business_edit));
    }

    #[test]
    fn inline_callback_joins_callback_filter() {
        let update = types::Update::UpdateInlineBotCallbackQuery(
            types::ctor::UpdateInlineBotCallbackQuery {
                query_id: 1,
                user_id: CORRESPONDENT,
                msg_id: Box::new(types::InputBotInlineMessageID::InputBotInlineMessageID(
                    types::ctor::InputBotInlineMessageID {
                        dc_id: 2,
                        id: 3,
                        access_hash: 4,
                    },
                )),
                chat_instance: 5,
                data: None,
                game_short_name: None,
            },
        );
        assert!(UpdateFilter::CallbackQuery.matches_update(&update));
    }

    #[test]
    fn ephemeral_delete_matches_ephemeral_and_deleted_filters() {
        let update = types::Update::UpdateDeleteEphemeralMessages(
            types::ctor::UpdateDeleteEphemeralMessages {
                peer: Box::new(
                    types::ctor::PeerUser {
                        user_id: CORRESPONDENT,
                    }
                    .into(),
                ),
                ids: vec![42],
            },
        );
        assert!(UpdateFilter::EphemeralMessage.matches_update(&update));
        assert!(UpdateFilter::DeletedMessage.matches_update(&update));
        assert!(update_message(&update).is_none());
    }

    #[test]
    fn compositional_filters_route_new_explicit_variants() {
        let update = types::Update::UpdateManagedBot(types::ctor::UpdateManagedBot {
            user_id: CORRESPONDENT,
            bot_id: 999,
            qts: 1,
        });
        let filter = UpdateFilter::And(vec![
            UpdateFilter::ManagedBot,
            UpdateFilter::Not(Box::new(UpdateFilter::NewMessage)),
        ]);
        assert!(filter.matches_update(&update));
        assert!(!UpdateFilter::Not(Box::new(UpdateFilter::ManagedBot)).matches_update(&update));
    }
}
