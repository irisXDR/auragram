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

use crate::client::{Client, ClientError, expand_short_update};
pub use crate::filters::UpdateFilter;
pub use crate::handlers::{BoxedHandlerFuture, HandlerPropagation, UpdateContext, UpdateHandler};
use crate::handlers::{GroupedUpdateHandler, update_chat_id};
use crate::mtproto::SessionError;
use crate::storage::StoredUpdateState;
use crate::tl::generated::{functions, types};
use futures::{StreamExt, stream::FuturesOrdered};
use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{RwLock, oneshot};
use tokio::task::JoinSet;

#[derive(Debug, Clone, PartialEq, Eq)]
struct EnvelopeCheckpoint {
    account: StoredUpdateState,
    channels: Vec<(i64, i32)>,
}

type PendingEnvelope = Pin<Box<dyn Future<Output = Result<EnvelopeCheckpoint, ClientError>> + Send>>;
type PendingEnvelopes = FuturesOrdered<PendingEnvelope>;

const MAX_GAP_RECOVERY_RETRIES: u8 = 5;

/// How long the live loop waits without receiving any update envelope before
/// it asks Telegram for the difference on its own.
const QUIET_RECOVERY_INTERVAL: Duration = Duration::from_secs(15 * 60);

/// How long an out-of-order envelope is held for the missing sequence to
/// arrive before giving up and reconciling through getDifference. Envelopes
/// often arrive slightly out of order and the gap closes by itself within a
/// fraction of a second; a full recovery round costs a resubscribe plus
/// difference requests, so a short grace is much cheaper.
const SEQ_GAP_GRACE: Duration = Duration::from_millis(500);
/// The grace buffer shares the intake budget with the live queue: it stays
/// well below the 256-envelope intake limit, and a burst wider than this is
/// treated as a real gap rather than buffered without bound.
const SEQ_GAP_BUFFER_CAP: usize = 64;

#[derive(Default)]
struct GapRecoveryBudget {
    retries: u8,
}

impl GapRecoveryBudget {
    fn retry_after_gap(&mut self, source: ClientError) -> Result<Duration, ClientError> {
        if self.retries >= MAX_GAP_RECOVERY_RETRIES {
            return Err(ClientError::UpdateRecoveryStalled {
                attempts: self.retries,
                source: Box::new(source),
            });
        }
        let delay = Duration::from_millis(250u64 << self.retries);
        self.retries += 1;
        Ok(delay)
    }

    fn checkpoint_progressed(&mut self) {
        self.retries = 0;
    }

    fn account_committed(&mut self, before: StoredUpdateState, after: StoredUpdateState) {
        if after.pts > before.pts || after.qts > before.qts || after.seq > before.seq {
            self.checkpoint_progressed();
        }
    }
}

fn stored_state_fields(state: &types::UpdatesState) -> StoredUpdateState {
    let types::UpdatesState::UpdatesState(value) = state;
    StoredUpdateState {
        pts: value.pts,
        qts: value.qts,
        date: value.date,
        seq: value.seq,
    }
}

fn channel_peer(peer: &types::Peer) -> Option<i64> {
    match peer {
        types::Peer::PeerChannel(value) => Some(value.channel_id),
        _ => None,
    }
}

fn channel_message_id(message: &types::Message) -> Option<i64> {
    match message {
        types::Message::Message(value) => channel_peer(&value.peer_id),
        types::Message::MessageService(value) => channel_peer(&value.peer_id),
        types::Message::MessageEmpty(value) => value.peer_id.as_deref().and_then(channel_peer),
    }
}

fn message_update(message: types::Message) -> types::Update {
    let channel = channel_message_id(&message).is_some();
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

fn encrypted_update(message: types::EncryptedMessage) -> types::Update {
    types::Update::UpdateNewEncryptedMessage(types::ctor::UpdateNewEncryptedMessage {
        message: Box::new(message),
        qts: 0,
    })
}

fn apply_counter(local: &mut i32, end: i32, count: i32) -> Result<bool, ClientError> {
    if end < 0 || count < 0 {
        return Err(ClientError::UpdateGap("negative update counter"));
    }
    let expected = i64::from(*local) + i64::from(count);
    let end = i64::from(end);
    if expected < end {
        return Err(ClientError::UpdateGap("missing update counter range"));
    }
    if expected > end {
        return Ok(false);
    }
    *local = end as i32;
    Ok(true)
}

fn update_pts(update: &types::Update) -> Option<(i32, i32)> {
    match update {
        types::Update::UpdateNewMessage(value) => Some((value.pts, value.pts_count)),
        types::Update::UpdateEditMessage(value) => Some((value.pts, value.pts_count)),
        types::Update::UpdateDeleteMessages(value) => Some((value.pts, value.pts_count)),
        types::Update::UpdateReadHistoryInbox(value) => Some((value.pts, value.pts_count)),
        types::Update::UpdateReadHistoryOutbox(value) => Some((value.pts, value.pts_count)),
        types::Update::UpdateWebPage(value) => Some((value.pts, value.pts_count)),
        types::Update::UpdateReadMessagesContents(value) => Some((value.pts, value.pts_count)),
        types::Update::UpdateFolderPeers(value) => Some((value.pts, value.pts_count)),
        types::Update::UpdatePinnedMessages(value) => Some((value.pts, value.pts_count)),
        types::Update::UpdateMessageWidgetData(value) => Some((value.pts, value.pts_count)),
        _ => None,
    }
}

fn update_qts(update: &types::Update) -> Option<i32> {
    match update {
        types::Update::UpdateNewEncryptedMessage(value) => Some(value.qts),
        types::Update::UpdateMessagePollVote(value) => Some(value.qts),
        types::Update::UpdateChatParticipant(value) => Some(value.qts),
        types::Update::UpdateChannelParticipant(value) => Some(value.qts),
        types::Update::UpdateBotStopped(value) => Some(value.qts),
        types::Update::UpdateBotChatInviteRequester(value) => Some(value.qts),
        types::Update::UpdateBotChatBoost(value) => Some(value.qts),
        types::Update::UpdateBotMessageReaction(value) => Some(value.qts),
        types::Update::UpdateBotMessageReactions(value) => Some(value.qts),
        types::Update::UpdateBotBusinessConnect(value) => Some(value.qts),
        types::Update::UpdateBotNewBusinessMessage(value) => Some(value.qts),
        types::Update::UpdateBotEditBusinessMessage(value) => Some(value.qts),
        types::Update::UpdateBotDeleteBusinessMessage(value) => Some(value.qts),
        types::Update::UpdateBotPurchasedPaidMedia(value) => Some(value.qts),
        types::Update::UpdateManagedBot(value) => Some(value.qts),
        types::Update::UpdateBotGuestChatQuery(value) => Some(value.qts),
        types::Update::UpdateBotStarsSubscription(value) => Some(value.qts),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChannelEvent {
    Counted { channel_id: i64, pts: i32, count: i32 },
    CatchUp { channel_id: i64, hint: Option<i32> },
    Read { channel_id: i64, pts: i32 },
}

fn channel_event(update: &types::Update) -> Option<ChannelEvent> {
    match update {
        types::Update::UpdateNewChannelMessage(value) => {
            channel_message_id(&value.message).map(|channel_id| ChannelEvent::Counted {
                channel_id,
                pts: value.pts,
                count: value.pts_count,
            })
        }
        types::Update::UpdateEditChannelMessage(value) => {
            channel_message_id(&value.message).map(|channel_id| ChannelEvent::Counted {
                channel_id,
                pts: value.pts,
                count: value.pts_count,
            })
        }
        types::Update::UpdateDeleteChannelMessages(value) => Some(ChannelEvent::Counted {
            channel_id: value.channel_id,
            pts: value.pts,
            count: value.pts_count,
        }),
        types::Update::UpdateChannelWebPage(value) => Some(ChannelEvent::Counted {
            channel_id: value.channel_id,
            pts: value.pts,
            count: value.pts_count,
        }),
        types::Update::UpdatePinnedChannelMessages(value) => Some(ChannelEvent::Counted {
            channel_id: value.channel_id,
            pts: value.pts,
            count: value.pts_count,
        }),
        types::Update::UpdateChannelTooLong(value) => Some(ChannelEvent::CatchUp {
            channel_id: value.channel_id,
            hint: value.pts,
        }),
        types::Update::UpdateReadChannelInbox(value) => Some(ChannelEvent::Read {
            channel_id: value.channel_id,
            pts: value.pts,
        }),
        _ => None,
    }
}

fn channel_pts_update(update: &types::Update) -> bool {
    channel_event(update).is_some()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SequenceClass {
    Unsequenced,
    Contiguous,
    Duplicate,
}

fn classify_sequence(prior: i32, start: i32, end: i32) -> Result<SequenceClass, ClientError> {
    if start == 0 && end == 0 {
        return Ok(SequenceClass::Unsequenced);
    }
    if start <= 0 || end <= 0 || end < start {
        return Err(ClientError::UpdateGap("malformed update sequence"));
    }
    if start <= prior {
        return Ok(SequenceClass::Duplicate);
    }
    if i64::from(start) > i64::from(prior) + 1 {
        return Err(ClientError::UpdateGap("missing update sequence"));
    }
    Ok(SequenceClass::Contiguous)
}

/// The sequence window an envelope carries, for gap buffering. Short-form
/// envelopes carry no sequence and are never buffered.
fn envelope_seq_window(envelope: &types::Updates) -> Option<(i32, i32)> {
    match envelope {
        types::Updates::Updates(value) if value.seq > 0 => Some((value.seq, value.seq)),
        types::Updates::UpdatesCombined(value) if value.seq_start > 0 => {
            Some((value.seq_start, value.seq))
        }
        _ => None,
    }
}

fn plan_envelope(
    envelope: types::Updates,
    self_id: i64,
    mut state: StoredUpdateState,
) -> Result<(Vec<types::Update>, StoredUpdateState), ClientError> {
    if let types::Updates::UpdateShortSentMessage(value) = envelope {
        if apply_counter(&mut state.pts, value.pts, value.pts_count)? && value.date != 0 {
            state.date = state.date.max(value.date);
        }
        return Ok((Vec::new(), state));
    }

    let (input, date, seq_start, seq): (Vec<types::Update>, i32, i32, i32) = match envelope {
        types::Updates::UpdatesTooLong(_) => {
            return Err(ClientError::UpdateGap("Telegram sent UpdatesTooLong"));
        }
        types::Updates::Updates(value) => {
            let seq = value.seq;
            (value.updates, value.date, seq, seq)
        }
        types::Updates::UpdatesCombined(value) => {
            (value.updates, value.date, value.seq_start, value.seq)
        }
        types::Updates::UpdateShort(value) => (vec![*value.update], value.date, 0, 0),
        types::Updates::UpdateShortMessage(value) => {
            let date = value.date;
            let update = expand_short_update(types::Updates::UpdateShortMessage(value), self_id);
            (update.into_iter().collect(), date, 0, 0)
        }
        types::Updates::UpdateShortChatMessage(value) => {
            let date = value.date;
            let update = expand_short_update(types::Updates::UpdateShortChatMessage(value), self_id);
            (update.into_iter().collect(), date, 0, 0)
        }
        types::Updates::UpdateShortSentMessage(_) => unreachable!(),
    };

    let sequence = classify_sequence(state.seq, seq_start, seq)?;
    let duplicate_sequence = sequence == SequenceClass::Duplicate;
    let mut output = Vec::new();
    for update in input {
        let mut include = true;
        let mut individually_sequenced = false;
        if let Some((end, count)) = update_pts(&update) {
            individually_sequenced = true;
            include = apply_counter(&mut state.pts, end, count)?;
        } else if let Some(qts) = update_qts(&update) {
            if qts != 0 {
                individually_sequenced = true;
                include = apply_counter(&mut state.qts, qts, 1)?;
            }
        }
        if duplicate_sequence && !individually_sequenced && !channel_pts_update(&update) {
            include = false;
        }
        if include {
            output.push(update);
        }
    }
    if sequence == SequenceClass::Contiguous {
        state.seq = seq;
    }
    if date != 0 && (!duplicate_sequence || !output.is_empty()) {
        state.date = state.date.max(date);
    }
    Ok((output, state))
}

fn validate_recovered_state(
    cursor: StoredUpdateState,
    next: StoredUpdateState,
) -> Result<(), ClientError> {
    if next.pts < cursor.pts
        || next.qts < cursor.qts
        || next.date < cursor.date
        || next.seq < cursor.seq
    {
        return Err(ClientError::UpdateRecoveryIncomplete(
            "updates difference state regressed",
        ));
    }
    Ok(())
}

fn validate_slice(cursor: StoredUpdateState, next: StoredUpdateState) -> Result<(), ClientError> {
    validate_recovered_state(cursor, next)?;
    if (next.pts, next.qts, next.date) == (cursor.pts, cursor.qts, cursor.date) {
        return Err(ClientError::UpdateRecoveryIncomplete(
            "updates difference slice did not advance",
        ));
    }
    Ok(())
}

fn normalize_recovered_state(cursor: StoredUpdateState, mut next: StoredUpdateState) -> StoredUpdateState {
    if next.qts == 0 {
        next.qts = cursor.qts;
    }
    if next.seq == 0 {
        next.seq = cursor.seq;
    }
    next
}

fn channel_gap(channel_id: i64) -> ClientError {
    ClientError::ChannelUpdateGap { channel_id }
}

fn stage_channel_events(
    input: Vec<types::Update>,
    mut cursor_for: impl FnMut(i64) -> Result<Option<i32>, ClientError>,
    mut seed_baseline: impl FnMut(i64, i32) -> Result<(), ClientError>,
) -> Result<(Vec<types::Update>, Vec<(i64, i32)>), ClientError> {
    let mut states: BTreeMap<i64, (Option<i32>, Option<i32>)> = BTreeMap::new();
    let mut output = Vec::new();
    for update in input {
        let Some(event) = channel_event(&update) else {
            output.push(update);
            continue;
        };
        match event {
            ChannelEvent::Counted { channel_id, pts, count } => {
                if pts < count || count < 0 {
                    return Err(ClientError::ChannelRecoveryIncomplete {
                        channel_id,
                        reason: "invalid channel update counter",
                    });
                }
                if pts == 0 && count == 0 {
                    output.push(update);
                    continue;
                }
                if !states.contains_key(&channel_id) {
                    states.insert(channel_id, (cursor_for(channel_id)?, None));
                }
                let (initial, current) = states.get_mut(&channel_id).expect("channel state inserted");
                if current.is_none() {
                    *current = *initial;
                }
                if current.is_none() {
                    let baseline = pts - count;
                    seed_baseline(channel_id, baseline)?;
                    *initial = Some(baseline);
                    *current = Some(baseline);
                }
                let mut cursor = current.expect("channel cursor initialized");
                match apply_counter(&mut cursor, pts, count) {
                    Ok(true) => {
                        *current = Some(cursor);
                        output.push(update);
                    }
                    Ok(false) => {}
                    Err(_) => return Err(channel_gap(channel_id)),
                }
            }
            ChannelEvent::CatchUp { channel_id, hint } => {
                if !states.contains_key(&channel_id) {
                    states.insert(channel_id, (cursor_for(channel_id)?, None));
                }
                let (initial, current) = states.get_mut(&channel_id).expect("channel state inserted");
                if current.is_none() {
                    *current = *initial;
                }
                match (*current, hint) {
                    (Some(cursor), Some(hint)) if hint >= 0 && hint <= cursor => {
                        output.push(update);
                    }
                    (None, Some(hint)) if hint >= 0 => {
                        seed_baseline(channel_id, hint)?;
                        *initial = Some(hint);
                        *current = Some(hint);
                        return Err(channel_gap(channel_id));
                    }
                    _ => return Err(channel_gap(channel_id)),
                }
            }
            ChannelEvent::Read { channel_id, pts } => {
                if !states.contains_key(&channel_id) {
                    states.insert(channel_id, (cursor_for(channel_id)?, None));
                }
                let (initial, current) = states.get_mut(&channel_id).expect("channel state inserted");
                if current.is_none() {
                    *current = *initial;
                }
                if current.is_some_and(|cursor| cursor < pts) {
                    return Err(channel_gap(channel_id));
                }
                output.push(update);
            }
        }
    }
    let changes = states
        .into_iter()
        .filter_map(|(channel_id, (initial, current))| {
            if current != initial {
                current.map(|pts| (channel_id, pts))
            } else {
                None
            }
        })
        .collect();
    Ok((output, changes))
}

fn validate_channel_difference_progress(
    channel_id: i64,
    cursor: i32,
    next: i32,
    r#final: bool,
) -> Result<bool, ClientError> {
    if next < cursor {
        return Err(ClientError::ChannelRecoveryIncomplete {
            channel_id,
            reason: "channel difference state regressed",
        });
    }
    if next == cursor && !r#final {
        return Err(ClientError::ChannelRecoveryIncomplete {
            channel_id,
            reason: "channel difference did not advance",
        });
    }
    Ok(r#final)
}

fn channel_too_long_pts(channel_id: i64, dialog: &types::Dialog) -> Result<i32, ClientError> {
    let types::Dialog::Dialog(dialog) = dialog else {
        return Err(ClientError::ChannelRecoveryIncomplete {
            channel_id,
            reason: "channel difference snapshot lacks dialog state",
        });
    };
    let matches = matches!(
        dialog.peer.as_ref(),
        types::Peer::PeerChannel(peer) if peer.channel_id == channel_id
    );
    if !matches {
        return Err(ClientError::ChannelRecoveryIncomplete {
            channel_id,
            reason: "channel difference snapshot is for another channel",
        });
    }
    dialog.pts.ok_or(ClientError::ChannelRecoveryIncomplete {
        channel_id,
        reason: "channel difference snapshot lacks channel pts",
    })
}

async fn join_handler_futures(
    futures: impl IntoIterator<Item = BoxedHandlerFuture>,
) -> Result<(), ClientError> {
    let mut tasks = JoinSet::new();
    for future in futures {
        tasks.spawn(future);
    }
    while let Some(result) = tasks.join_next().await {
        result.map_err(|_| ClientError::UpdateHandlerFailed)?;
    }
    Ok(())
}

/// Replay contiguous envelopes out of the grace buffer into the work
/// queue. The buffer shares the intake budget with the queue: draining
/// pauses rather than pushing the queue past its bound, and the completion
/// path re-drives it as work finishes.
fn drain_gap_buffer(
    dispatcher: &Arc<Dispatcher>,
    gap_buffer: &mut Vec<types::Updates>,
    pending: &mut PendingEnvelopes,
    received: &mut StoredUpdateState,
    received_channels: &mut HashMap<i64, i32>,
) -> Result<(), ClientError> {
    while let Some(head) = gap_buffer.first() {
        if pending.len() >= 256 {
            break;
        }
        let contiguous = envelope_seq_window(head)
            .map(|(start, _)| start <= received.seq + 1)
            .unwrap_or(true);
        if !contiguous {
            break;
        }
        let head = gap_buffer.remove(0);
        let (updates, account_next) = plan_envelope(
            head,
            dispatcher.client.stored().user_id as i64,
            *received,
        )?;
        let (updates, channels) = dispatcher.stage_live_channels(updates, received_channels)?;
        let next = EnvelopeCheckpoint {
            account: account_next,
            channels,
        };
        if !updates.is_empty() || next.account != *received || !next.channels.is_empty() {
            *received = next.account;
            queue_pending(pending, dispatcher, updates, next);
        }
    }
    Ok(())
}

fn queue_pending(
    pending: &mut PendingEnvelopes,
    dispatcher: &Arc<Dispatcher>,
    updates: Vec<types::Update>,
    next: EnvelopeCheckpoint,
) {
    let dispatcher = dispatcher.clone();
    // Take the per-chat places now, in receive order. Envelopes in the queue
    // are polled together, so places taken on first poll could swap.
    let updates = dispatcher.reserve_lanes(updates);
    pending.push_back(Box::pin(async move {
        dispatcher.dispatch_reserved(updates).await?;
        Ok(next)
    }));
}

/// How the dispatcher runs handlers for updates that arrive close together.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum UpdateOrdering {
    /// Handlers for different updates overlap freely, including updates from
    /// the same chat. This is the fastest mode and the default.
    #[default]
    Concurrent,
    /// Handlers for a chat's updates run one update at a time, in the order
    /// the updates were received. Different chats still overlap. It covers new
    /// and edited messages (service messages included) and channel message
    /// deletions; updates that do not name one chat stay concurrent.
    ///
    /// A slow handler holds back later updates of its own chat only. One-shot
    /// listeners ([`Dispatcher::listen`], [`Dispatcher::wait_for`]) are served
    /// for a whole batch before any of its handlers run, so they are never
    /// starved by the ordering itself. Arming order still applies to the
    /// update content: a listener only sees updates of batches delivered
    /// after it was armed, so the reliable pattern is to arm before sending
    /// whatever prompts the reply, not inside the handler that reacts to it.
    /// Updates passed to [`Dispatcher::dispatch`] by hand are not ordered.
    PerChat,
}

/// Per-chat queues for [`UpdateOrdering::PerChat`]. Each chat keeps only the
/// completion signal of its newest reservation; a new reservation takes that
/// signal to wait on and leaves its own behind, which forms the queue without
/// a task or a lock held across handlers.
#[derive(Default)]
struct ChatLanes {
    tails: Mutex<HashMap<i64, (u64, oneshot::Receiver<()>)>>,
    next_ticket: AtomicU64,
}

impl ChatLanes {
    fn reserve(self: &Arc<Self>, chat_id: i64) -> LaneTicket {
        let id = self.next_ticket.fetch_add(1, Ordering::Relaxed);
        let (done, finished) = oneshot::channel();
        let ahead = self
            .tails
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(chat_id, (id, finished))
            .map(|(_, ahead)| ahead);
        LaneTicket {
            lanes: self.clone(),
            chat_id,
            id,
            ahead,
            _done: done,
        }
    }
}

/// One update's place in its chat's queue. Dropping it, finished or not, lets
/// the next update of that chat run, so a cancelled batch never blocks a chat.
struct LaneTicket {
    lanes: Arc<ChatLanes>,
    chat_id: i64,
    id: u64,
    ahead: Option<oneshot::Receiver<()>>,
    _done: oneshot::Sender<()>,
}

impl LaneTicket {
    async fn wait_turn(&mut self) {
        if let Some(ahead) = self.ahead.as_mut() {
            // An error means the update ahead was dropped; either way it is our turn.
            let _ = ahead.await;
            self.ahead = None;
        }
    }
}

impl Drop for LaneTicket {
    fn drop(&mut self) {
        let mut tails = self
            .lanes
            .tails
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Nobody queued behind us: forget the chat so the map stays small.
        if tails.get(&self.chat_id).is_some_and(|(id, _)| *id == self.id) {
            tails.remove(&self.chat_id);
        }
    }
}

fn commit_envelope_completed(
    completed: Option<Result<EnvelopeCheckpoint, ClientError>>,
    committed: &mut StoredUpdateState,
    save_account: impl FnOnce(StoredUpdateState) -> Result<(), crate::storage::StorageError>,
    mut save_channel: impl FnMut(i64, i32) -> Result<(), crate::storage::StorageError>,
) -> Result<Vec<(i64, i32)>, ClientError> {
    let next = completed.expect("nonempty pending envelope queue")?;
    for (channel_id, pts) in &next.channels {
        save_channel(*channel_id, *pts)?;
    }
    if next.account != *committed {
        save_account(next.account)?;
        *committed = next.account;
    }
    Ok(next.channels)
}

fn receiver_lag_gap() -> ClientError {
    ClientError::UpdateGap("update receiver lagged")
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

struct ListenerEntry<T> {
    filter: UpdateFilter,
    sender: oneshot::Sender<T>,
}

struct Listeners<T> {
    entries: Mutex<BTreeMap<usize, ListenerEntry<T>>>,
}

impl<T> Default for Listeners<T> {
    fn default() -> Self {
        Self {
            entries: Mutex::default(),
        }
    }
}

impl<T> Listeners<T> {
    fn register(self: &Arc<Self>, id: usize, filter: UpdateFilter) -> Listener<T> {
        let (sender, receiver) = oneshot::channel();
        self.entries
            .lock()
            .expect("listener registry poisoned")
            .insert(id, ListenerEntry { filter, sender });
        Listener {
            id,
            registry: Arc::downgrade(self),
            receiver,
        }
    }

    fn deliver(&self, update: &types::Update, mut payload: impl FnMut() -> T) {
        // Remove matching senders under the lock, then wake listeners after releasing it.
        let matching = {
            let mut entries = self.entries.lock().expect("listener registry poisoned");
            let ids: Vec<_> = entries
                .iter()
                .filter_map(|(id, entry)| {
                    entry.filter.matches_update(update).then_some(*id)
                })
                .collect();
            ids.into_iter()
                .filter_map(|id| entries.remove(&id))
                .collect::<Vec<_>>()
        };
        for entry in matching {
            let _ = entry.sender.send(payload());
        }
    }
}

struct Listener<T> {
    id: usize,
    registry: std::sync::Weak<Listeners<T>>,
    receiver: oneshot::Receiver<T>,
}

impl<T> Listener<T> {
    async fn wait(mut self, timeout: Duration) -> Result<T, WaitForError> {
        match tokio::time::timeout(timeout, &mut self.receiver).await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(_)) => Err(WaitForError::Closed),
            Err(_) => Err(WaitForError::Timeout),
        }
    }
}

impl<T> Drop for Listener<T> {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            let removed = registry
                .entries
                .lock()
                .expect("listener registry poisoned")
                .remove(&self.id);
            drop(removed);
        }
    }
}

/// An armed one-shot update listener. Dropping it unregisters it immediately.
#[must_use = "dropping the listener unregisters it"]
pub struct UpdateListener(Listener<UpdateContext>);

impl UpdateListener {
    /// Wait for the matching update, including one received before this call.
    /// The timeout starts when this wait is polled.
    pub async fn wait(self, timeout: Duration) -> Result<UpdateContext, WaitForError> {
        self.0.wait(timeout).await
    }
}

#[derive(Clone, Default)]
struct HandlerRegistry {
    concurrent: Vec<(usize, UpdateFilter, UpdateHandler)>,
    groups: BTreeMap<i32, Vec<(usize, UpdateFilter, GroupedUpdateHandler)>>,
}

async fn run_handler_groups<G, T, F>(
    groups: impl IntoIterator<Item = G>,
    mut matching_handler: impl FnMut(T) -> Option<F>,
) where
    G: IntoIterator<Item = T>,
    F: Future<Output = HandlerPropagation>,
{
    for handlers in groups {
        for handler in handlers {
            let Some(future) = matching_handler(handler) else {
                continue;
            };
            match future.await {
                HandlerPropagation::NextGroup => break,
                HandlerPropagation::Continue => {}
                HandlerPropagation::Stop => return,
            }
        }
    }
}

pub struct Dispatcher {
    client: Arc<Client>,
    // Shared so dispatching an update takes a reference-counted snapshot
    // instead of copying every filter and handler. Registration is rare and
    // copies on write, leaving in-flight snapshots untouched.
    handlers: RwLock<Arc<HandlerRegistry>>,
    listeners: Arc<Listeners<UpdateContext>>,
    next_handler_id: AtomicUsize,
    ordering: UpdateOrdering,
    lanes: Arc<ChatLanes>,
}

impl Dispatcher {
    pub fn new(client: Arc<Client>) -> Arc<Self> {
        Self::with_ordering(client, UpdateOrdering::default())
    }

    /// Create a dispatcher that orders handler runs as `ordering` describes.
    /// [`Self::new`] uses [`UpdateOrdering::Concurrent`].
    pub fn with_ordering(client: Arc<Client>, ordering: UpdateOrdering) -> Arc<Self> {
        Arc::new(Self {
            client,
            handlers: RwLock::new(Arc::default()),
            listeners: Arc::default(),
            next_handler_id: AtomicUsize::new(1),
            ordering,
            lanes: Arc::default(),
        })
    }

    /// The ordering this dispatcher was created with.
    pub fn ordering(&self) -> UpdateOrdering {
        self.ordering
    }

    /// Register a concurrent handler. These callbacks fan out independently
    /// and are not subject to ordered group propagation.
    pub async fn on<F, Fut>(&self, filter: UpdateFilter, handler: F) -> usize
    where
        F: Fn(UpdateContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler: UpdateHandler = Arc::new(move |context| Box::pin(handler(context)));
        let id = self.next_handler_id.fetch_add(1, Ordering::Relaxed);
        Arc::make_mut(&mut *self.handlers.write().await)
            .concurrent
            .push((id, filter, handler));
        id
    }

    /// Register an ordered handler. Lower-numbered groups run first, with
    /// registration order within each group. Propagation applies only to these
    /// ordered handlers, not concurrent callbacks registered with [`Self::on`].
    pub async fn on_in_group<F, Fut>(&self, group: i32, filter: UpdateFilter, handler: F) -> usize
    where
        F: Fn(UpdateContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerPropagation> + Send + 'static,
    {
        let handler: GroupedUpdateHandler = Arc::new(move |context| Box::pin(handler(context)));
        let id = self.next_handler_id.fetch_add(1, Ordering::Relaxed);
        Arc::make_mut(&mut *self.handlers.write().await)
            .groups
            .entry(group)
            .or_default()
            .push((id, filter, handler));
        id
    }

    pub async fn remove_handler(&self, id: usize) -> bool {
        let mut shared = self.handlers.write().await;
        let handlers = Arc::make_mut(&mut *shared);
        let before = handlers.concurrent.len();
        handlers.concurrent.retain(|(handler_id, _, _)| *handler_id != id);
        if handlers.concurrent.len() != before {
            return true;
        }
        let mut removed = false;
        handlers.groups.retain(|_, group| {
            let before = group.len();
            group.retain(|(handler_id, _, _)| *handler_id != id);
            removed |= group.len() != before;
            !group.is_empty()
        });
        removed
    }

    /// Arm a one-shot listener immediately, for example before sending a prompt.
    ///
    /// Listeners are notified as update batches arrive, before any handler of
    /// the batch runs. A listener therefore only observes updates of batches
    /// delivered after this call: arming inside a handler cannot catch a
    /// reply that already arrived in the same batch as the update the handler
    /// is running for. Arm first, then trigger the action.
    /// Listeners observe matching updates without stopping other listeners or handlers.
    pub fn listen(&self, filter: UpdateFilter) -> UpdateListener {
        let id = self.next_handler_id.fetch_add(1, Ordering::Relaxed);
        UpdateListener(self.listeners.register(id, filter))
    }

    /// Arm a listener for an incoming message in a chat, using a signed chat ID.
    /// Add a sender or content constraint with `filter`; use [`UpdateFilter::All`] for none.
    pub fn listen_for_message(&self, chat_id: i64, filter: UpdateFilter) -> UpdateListener {
        self.listen(UpdateFilter::And(vec![
            UpdateFilter::IncomingMessage,
            UpdateFilter::MessageInChat(chat_id),
            filter,
        ]))
    }

    /// Wait for a matching update. Timing out or cancelling this future
    /// unregisters the listener. Use [`Self::listen`] to arm it before other work.
    pub async fn wait_for(
        &self,
        filter: UpdateFilter,
        timeout: Duration,
    ) -> Result<UpdateContext, WaitForError> {
        self.listen(filter).wait(timeout).await
    }

    /// Wait for a new incoming message in the chat matching the additional filter.
    pub async fn wait_for_message(
        &self,
        chat_id: i64,
        filter: UpdateFilter,
        timeout: Duration,
    ) -> Result<UpdateContext, WaitForError> {
        self.listen_for_message(chat_id, filter).wait(timeout).await
    }

    /// Dispatch one update to the current matching handlers, logging handler
    /// task failure. This callback-style compatibility API intentionally
    /// returns `()`; recovery and the live loop use checked dispatch.
    pub async fn dispatch(&self, update: types::Update) {
        if let Err(error) = self.dispatch_checked(update).await {
            tracing::warn!(%error, "update handler dispatch failed");
        }
    }

    fn stage_live_channels(
        &self,
        updates: Vec<types::Update>,
        received_channels: &mut HashMap<i64, i32>,
    ) -> Result<(Vec<types::Update>, Vec<(i64, i32)>), ClientError> {
        let (updates, changes) = stage_channel_events(
            updates,
            |channel_id| {
                if let Some(pts) = received_channels.get(&channel_id) {
                    return Ok(Some(*pts));
                }
                Ok(self.client.channel_update_pts(channel_id)?)
            },
            |channel_id, pts| {
                self.client.advance_channel_update_pts(channel_id, pts)?;
                Ok(())
            },
        )?;
        for (channel_id, pts) in &changes {
            received_channels.insert(*channel_id, *pts);
        }
        Ok((updates, changes))
    }

    async fn dispatch_checked(&self, update: types::Update) -> Result<(), ClientError> {
        let update = Arc::new(update);
        self.deliver_listeners(&update);
        self.dispatch_in_lane(update, None).await
    }

    /// Notify one-shot listeners about an update. This never runs behind a
    /// per-chat wait: a handler waiting for its chat's next message depends
    /// on that message reaching a listener even while earlier updates of the
    /// same batch are still inside the dispatch window.
    fn deliver_listeners(&self, update: &Arc<types::Update>) {
        let context = UpdateContext {
            client: self.client.clone(),
            update: update.clone(),
        };
        self.listeners.deliver(&context.update, || context.clone());
    }

    async fn dispatch_in_lane(
        &self,
        update: Arc<types::Update>,
        mut ticket: Option<LaneTicket>,
    ) -> Result<(), ClientError> {
        // One allocation for the update; every listener and handler below gets
        // a pointer to it instead of its own deep copy of the message.
        let context = UpdateContext {
            client: self.client.clone(),
            update,
        };
        if let Some(ticket) = ticket.as_mut() {
            ticket.wait_turn().await;
        }
        let handlers = Arc::clone(&*self.handlers.read().await);
        let mut futures = Vec::new();
        for (_, filter, handler) in &handlers.concurrent {
            if filter.matches(&context) {
                let context = context.clone();
                let handler = handler.clone();
                let future: BoxedHandlerFuture = Box::pin(async move { handler(context).await });
                futures.push(future);
            }
        }
        if !handlers.groups.is_empty() {
            futures.push(Box::pin(async move {
                run_handler_groups(handlers.groups.values(), |(_, filter, handler)| {
                    filter.matches(&context).then(|| handler(context.clone()))
                })
                .await;
            }));
        }
        let result = join_handler_futures(futures).await;
        // Held until the handlers are done; this lets the chat's next update in.
        drop(ticket);
        result
    }

    /// Give each update its place in its chat's queue, in the order given.
    /// With concurrent ordering no update gets a place.
    fn reserve_lanes(&self, updates: Vec<types::Update>) -> Vec<(types::Update, Option<LaneTicket>)> {
        updates
            .into_iter()
            .map(|update| {
                let ticket = match self.ordering {
                    UpdateOrdering::Concurrent => None,
                    UpdateOrdering::PerChat => {
                        update_chat_id(&update).map(|chat_id| self.lanes.reserve(chat_id))
                    }
                };
                (update, ticket)
            })
            .collect()
    }

    async fn dispatch_batch(&self, updates: Vec<types::Update>) -> Result<(), ClientError> {
        let updates = self.reserve_lanes(updates);
        self.dispatch_reserved(updates).await
    }

    async fn dispatch_reserved(
        &self,
        updates: Vec<(types::Update, Option<LaneTicket>)>,
    ) -> Result<(), ClientError> {
        let updates = updates
            .into_iter()
            .map(|(update, ticket)| (Arc::new(update), ticket))
            .collect::<Vec<_>>();
        // Listeners are served for the whole batch before any handler runs:
        // they must not depend on the dispatch window below, where a chat's
        // earliest handler can fill every slot while waiting for a message
        // that sits later in this same batch.
        for (update, _) in &updates {
            self.deliver_listeners(update);
        }
        // An update waiting for its chat's turn only ever waits on one reserved
        // earlier, and the earliest unfinished update of a batch is always
        // inside this window, so a full window cannot stall.
        let mut batch = futures::stream::iter(
            updates
                .into_iter()
                .map(|(update, ticket)| self.dispatch_in_lane(update, ticket)),
        )
        .buffer_unordered(64);
        while let Some(result) = batch.next().await {
            result?;
        }
        Ok(())
    }

    async fn input_channel_for_recovery(
        &self,
        channel_id: i64,
    ) -> Result<types::InputChannel, ClientError> {
        if let Some(channel) = self.client.input_channel(channel_id) {
            return Ok(channel);
        }
        self.client.refresh_dialog_peers(100).await?;
        self.client
            .input_channel(channel_id)
            .ok_or(ClientError::UnknownPeer(channel_id))
    }

    async fn channel_full_baseline(
        &self,
        channel_id: i64,
        channel: types::InputChannel,
    ) -> Result<i32, ClientError> {
        let response =
            crate::methods::channels::get_full_channel(self.client.clone(), channel).await?;
        let types::MessagesChatFull::MessagesChatFull(full) = response;
        self.client.cache_users(&full.users);
        self.client.cache_chats(&full.chats);
        match full.full_chat.as_ref() {
            types::ChatFull::ChannelFull(value) if value.id == channel_id && value.pts >= 0 => {
                Ok(value.pts)
            }
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    async fn recover_channel(
        &self,
        channel_id: i64,
        hint: Option<i32>,
        budget: &mut GapRecoveryBudget,
    ) -> Result<i32, ClientError> {
        let channel = self.input_channel_for_recovery(channel_id).await?;
        let mut cursor = if let Some(cursor) = self.client.channel_update_pts(channel_id)? {
            cursor
        } else {
            let baseline = match hint {
                Some(hint) if hint >= 0 => hint,
                _ => {
                    self.channel_full_baseline(channel_id, channel.clone())
                        .await?
                }
            };
            self.client.advance_channel_update_pts(channel_id, baseline)?;
            baseline
        };
        let limit = if self.client.stored().is_bot { 1000 } else { 100 };
        for _round in 0..100 {
            let response: types::UpdatesChannelDifference = self
                .client
                .invoke(
                    &functions::UpdatesGetChannelDifference {
                        force: true,
                        channel: Box::new(channel.clone()),
                        filter: Box::new(types::ChannelMessagesFilter::ChannelMessagesFilterEmpty(
                            types::ctor::ChannelMessagesFilterEmpty {},
                        )),
                        pts: cursor,
                        limit,
                    },
                    Duration::from_secs(60),
                )
                .await?;
            match response {
                types::UpdatesChannelDifference::UpdatesChannelDifference(diff) => {
                    let finished = validate_channel_difference_progress(
                        channel_id,
                        cursor,
                        diff.pts,
                        diff.r#final,
                    )?;
                    self.client.cache_users(&diff.users);
                    self.client.cache_chats(&diff.chats);
                    let mut recovered = Vec::new();
                    recovered.extend(diff.new_messages.into_iter().map(message_update));
                    recovered.extend(diff.other_updates);
                    self.dispatch_batch(recovered).await?;
                    self.client.advance_channel_update_pts(channel_id, diff.pts)?;
                    if diff.pts > cursor {
                        budget.checkpoint_progressed();
                    }
                    cursor = diff.pts;
                    if finished {
                        return Ok(cursor);
                    }
                }
                types::UpdatesChannelDifference::UpdatesChannelDifferenceEmpty(diff) => {
                    let finished = validate_channel_difference_progress(
                        channel_id,
                        cursor,
                        diff.pts,
                        diff.r#final,
                    )?;
                    self.client.advance_channel_update_pts(channel_id, diff.pts)?;
                    if diff.pts > cursor {
                        budget.checkpoint_progressed();
                    }
                    cursor = diff.pts;
                    if finished {
                        return Ok(cursor);
                    }
                }
                types::UpdatesChannelDifference::UpdatesChannelDifferenceTooLong(diff) => {
                    let next = channel_too_long_pts(channel_id, &diff.dialog)?;
                    let finished = validate_channel_difference_progress(
                        channel_id,
                        cursor,
                        next,
                        diff.r#final,
                    )?;
                    tracing::warn!(
                        channel_id,
                        "channel difference retention expired; delivering available snapshot"
                    );
                    self.client.cache_users(&diff.users);
                    self.client.cache_chats(&diff.chats);
                    let recovered = diff
                        .messages
                        .into_iter()
                        .map(message_update)
                        .collect::<Vec<_>>();
                    self.dispatch_batch(recovered).await?;
                    self.client.advance_channel_update_pts(channel_id, next)?;
                    if next > cursor {
                        budget.checkpoint_progressed();
                    }
                    cursor = next;
                    if finished {
                        return Ok(cursor);
                    }
                }
            }
        }
        Err(ClientError::ChannelRecoveryIncomplete {
            channel_id,
            reason: "channel difference recovery budget exhausted",
        })
    }

    fn stage_one_recovered_channel(
        &self,
        update: types::Update,
    ) -> Result<(Vec<types::Update>, Vec<(i64, i32)>), ClientError> {
        stage_channel_events(
            vec![update],
            |channel_id| Ok(self.client.channel_update_pts(channel_id)?),
            |channel_id, pts| {
                self.client.advance_channel_update_pts(channel_id, pts)?;
                Ok(())
            },
        )
    }

    async fn dispatch_staged_channel(
        &self,
        (updates, changes): (Vec<types::Update>, Vec<(i64, i32)>),
        budget: &mut GapRecoveryBudget,
    ) -> Result<(), ClientError> {
        self.dispatch_batch(updates).await?;
        for (channel_id, pts) in changes {
            self.client.advance_channel_update_pts(channel_id, pts)?;
            budget.checkpoint_progressed();
        }
        Ok(())
    }

    async fn dispatch_recovered_channel_item(
        &self,
        update: types::Update,
        budget: &mut GapRecoveryBudget,
    ) -> Result<(), ClientError> {
        match self.stage_one_recovered_channel(update.clone()) {
            Ok(staged) => self.dispatch_staged_channel(staged, budget).await,
            Err(ClientError::ChannelUpdateGap { channel_id }) => {
                self.recover_channel(channel_id, None, budget).await?;
                match self.stage_one_recovered_channel(update) {
                    Ok(staged) => self.dispatch_staged_channel(staged, budget).await,
                    Err(ClientError::ChannelUpdateGap { channel_id }) => {
                        Err(ClientError::ChannelRecoveryIncomplete {
                            channel_id,
                            reason: "channel update remains missing after recovery",
                        })
                    }
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Dispatch account-difference updates as bounded ordered prefixes. Ordinary
    /// updates are batched; each channel-sequenced item is preceded by a checked
    /// flush of that batch so targeted recovery cannot commit undelivered events.
    async fn dispatch_recovered(
        &self,
        updates: Vec<types::Update>,
        budget: &mut GapRecoveryBudget,
    ) -> Result<(), ClientError> {
        let mut ordinary = Vec::new();
        for update in updates {
            match channel_event(&update) {
                None => ordinary.push(update),
                Some(ChannelEvent::Counted { pts: 0, count: 0, .. }) => ordinary.push(update),
                Some(ChannelEvent::CatchUp { channel_id, hint }) => {
                    self.dispatch_batch(std::mem::take(&mut ordinary)).await?;
                    self.recover_channel(channel_id, hint, budget).await?;
                    self.dispatch_batch(vec![update]).await?;
                }
                Some(ChannelEvent::Counted { .. } | ChannelEvent::Read { .. }) => {
                    self.dispatch_batch(std::mem::take(&mut ordinary)).await?;
                    self.dispatch_recovered_channel_item(update, budget).await?;
                }
            }
        }
        self.dispatch_batch(ordinary).await
    }

    /// Recover updates missed while the process was offline. Recovery provides
    /// at-least-once delivery only for events Telegram can replay: checkpoints
    /// are durable after recovered handlers finish, so a crash or cancellation
    /// can repeat a prefix. Channel cursors are recovered independently and
    /// recovery order is not a total event order. `UpdatesDifferenceTooLong`
    /// requires an explicit application reset or manual reconciliation; no
    /// history is skipped automatically. Keep handlers short where possible
    /// because checkpoints wait for the recovered batch.
    pub async fn recover_missed_updates(&self) -> Result<(), ClientError> {
        let _guard = self
            .client
            .update_dispatch_lock
            .try_lock()
            .map_err(|_| ClientError::UpdateDispatcherBusy)?;
        let mut budget = GapRecoveryBudget::default();
        self.recover(&mut budget).await.map(|_| ())
    }

    async fn recover(
        &self,
        budget: &mut GapRecoveryBudget,
    ) -> Result<StoredUpdateState, ClientError> {
        let Some(mut cursor) = self.client.load_stored_update_state()? else {
            let current = self.client.updates_state().await?;
            let initial = stored_state_fields(&current);
            self.client.save_stored_update_state(initial)?;
            return Ok(initial);
        };

        for _round in 0..100 {
            match self
                .client
                .updates_difference(cursor.pts, cursor.qts, cursor.date, 10_000)
                .await?
            {
                types::UpdatesDifference::UpdatesDifference(diff) => {
                    let next = normalize_recovered_state(cursor, stored_state_fields(&diff.state));
                    validate_recovered_state(cursor, next)?;
                    self.client.cache_users(&diff.users);
                    self.client.cache_chats(&diff.chats);
                    let mut recovered = Vec::new();
                    recovered.extend(diff.new_messages.into_iter().map(message_update));
                    recovered.extend(diff.new_encrypted_messages.into_iter().map(encrypted_update));
                    recovered.extend(diff.other_updates);
                    self.dispatch_recovered(recovered, budget).await?;
                    self.client.save_stored_update_state(next)?;
                    budget.account_committed(cursor, next);
                    return Ok(next);
                }
                types::UpdatesDifference::UpdatesDifferenceSlice(diff) => {
                    let next = normalize_recovered_state(
                        cursor,
                        stored_state_fields(&diff.intermediate_state),
                    );
                    validate_slice(cursor, next)?;
                    self.client.cache_users(&diff.users);
                    self.client.cache_chats(&diff.chats);
                    let mut recovered = Vec::new();
                    recovered.extend(diff.new_messages.into_iter().map(message_update));
                    recovered.extend(diff.new_encrypted_messages.into_iter().map(encrypted_update));
                    recovered.extend(diff.other_updates);
                    self.dispatch_recovered(recovered, budget).await?;
                    self.client.save_stored_update_state(next)?;
                    budget.account_committed(cursor, next);
                    cursor = next;
                }
                types::UpdatesDifference::UpdatesDifferenceTooLong(_) => {
                    return Err(ClientError::UpdateRecoveryIncomplete(
                        "Telegram cannot replay the full difference",
                    ));
                }
                types::UpdatesDifference::UpdatesDifferenceEmpty(diff) => {
                    let next = StoredUpdateState {
                        pts: cursor.pts,
                        qts: cursor.qts,
                        date: cursor.date.max(diff.date),
                        seq: cursor.seq.max(diff.seq),
                    };
                    if next != cursor {
                        self.client.save_stored_update_state(next)?;
                        budget.account_committed(cursor, next);
                    }
                    return Ok(next);
                }
            }
        }
        Err(ClientError::UpdateRecoveryIncomplete(
            "updates difference recovery budget exhausted",
        ))
    }

    /// Runs the update loop until the client connection or update stream
    /// fails. Live checkpoints are committed only in envelope completion order
    /// after handlers finish. Delivery is therefore at-least-once across
    /// crashes or recovery, not exactly-once. Channel continuity is tracked
    /// independently, so there is no total order across channels. Avoid
    /// long-running handler work where possible because it
    /// delays the ordered checkpoint prefix; a handler panic in a `panic=abort`
    /// build still aborts the process. Consecutive gaps are retried at most
    /// five times without account PTS/QTS/seq or channel PTS progress, with
    /// delays from 250 ms to 4 s; date-only movement does not count.
    pub async fn run(self: &Arc<Self>) -> Result<(), ClientError> {
        let _guard = self
            .client
            .update_dispatch_lock
            .try_lock()
            .map_err(|_| ClientError::UpdateDispatcherBusy)?;
        let mut channel_recovery = None;
        let mut budget = GapRecoveryBudget::default();
        loop {
            match self.run_live(channel_recovery.take(), &mut budget).await {
                Err(error @ ClientError::ChannelUpdateGap { channel_id }) => {
                    let delay = budget.retry_after_gap(error)?;
                    tracing::warn!(channel_id, "reconciling Telegram channel updates");
                    tokio::time::sleep(delay).await;
                    channel_recovery = Some(channel_id);
                }
                Err(error @ ClientError::UpdateGap(reason)) => {
                    let delay = budget.retry_after_gap(error)?;
                    tracing::warn!(reason, "reconciling Telegram updates");
                    tokio::time::sleep(delay).await;
                }
                result => return result,
            }
        }
    }

    async fn run_live(
        self: &Arc<Self>,
        recover_channel: Option<i64>,
        budget: &mut GapRecoveryBudget,
    ) -> Result<(), ClientError> {
        let mut receiver = self.client.subscribe_updates().await?;
        self.client.enable_updates().await?;
        if let Some(channel_id) = recover_channel {
            self.recover_channel(channel_id, None, budget).await?;
        }
        let mut committed = self.recover(budget).await?;
        let mut received = committed;
        let mut received_channels = HashMap::new();
        let mut pending = PendingEnvelopes::new();
        let mut quiet_until = tokio::time::Instant::now() + QUIET_RECOVERY_INTERVAL;
        // Out-of-order sequenced envelopes awaiting their missing predecessor,
        // sorted by sequence start so a gap-filler is replayed first.
        let mut gap_buffer: Vec<types::Updates> = Vec::new();
        let mut gap_deadline: Option<tokio::time::Instant> = None;
        loop {
            tokio::select! {
                _ = async {
                    if let Some(deadline) = gap_deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    // If the sequence did close but queue backpressure is
                    // still holding the replay, the deadline is not a gap:
                    // re-arm it and let completions keep draining.
                    let closed = gap_buffer
                        .first()
                        .and_then(|head| envelope_seq_window(head))
                        .map(|(start, _)| start <= received.seq + 1)
                        .unwrap_or(false);
                    if closed {
                        gap_deadline = Some(tokio::time::Instant::now() + SEQ_GAP_GRACE);
                        continue;
                    }
                    // The grace window closed without the missing sequence
                    // arriving; reconcile the way an immediate gap always did.
                    return Err(ClientError::UpdateGap("missing update sequence"));
                }
                // The server can stop pushing updates to a connection that is
                // otherwise healthy, and nothing on the wire reports it. After
                // a long silence, ask for the difference the same way startup
                // does. Envelopes that arrive meanwhile are deduplicated by
                // their counters against the state this returns.
                _ = tokio::time::sleep_until(quiet_until), if pending.is_empty() => {
                    tracing::debug!("no updates for a while; asking Telegram for missed ones");
                    committed = self.recover(budget).await?;
                    received = committed;
                    received_channels.clear();
                    quiet_until = tokio::time::Instant::now() + QUIET_RECOVERY_INTERVAL;
                }
                completed = pending.next(), if !pending.is_empty() => {
                    let before = committed;
                    // Collect what this envelope wants saved, then write the
                    // account and channel cursors in one storage transaction
                    // rather than one commit for each of them.
                    let mut account_cursor = None;
                    let mut channel_cursors = Vec::new();
                    let finished_channels = commit_envelope_completed(
                        completed,
                        &mut committed,
                        |state| {
                            account_cursor = Some(state);
                            Ok(())
                        },
                        |channel_id, pts| {
                            channel_cursors.push((channel_id, pts));
                            Ok(())
                        },
                    )?;
                    // redb commits end in an fsync; run the write on the
                    // blocking pool so the live loop is never parked behind
                    // disk latency. Completion is still awaited, so the
                    // durability semantics are unchanged — and even if a
                    // crash interleaves writes, cursor merges are monotonic
                    // and replay deduplicates, so ordering cannot corrupt.
                    let storage = self.client.storage_arc();
                    tokio::task::spawn_blocking(move || {
                        storage.save_checkpoint(account_cursor, &channel_cursors)
                    })
                    .await
                    .map_err(|_| ClientError::UpdateGap("checkpoint writer panicked"))??;
                    budget.account_committed(before, committed);
                    if !finished_channels.is_empty() {
                        budget.checkpoint_progressed();
                    }
                    for (channel_id, pts) in finished_channels {
                        if received_channels.get(&channel_id) == Some(&pts) {
                            received_channels.remove(&channel_id);
                        }
                    }
                    // A finished envelope frees an intake slot; resume a
                    // grace-buffer replay that paused on queue pressure.
                    if !gap_buffer.is_empty() {
                        drain_gap_buffer(
                            self,
                            &mut gap_buffer,
                            &mut pending,
                            &mut received,
                            &mut received_channels,
                        )?;
                        if gap_buffer.is_empty() {
                            gap_deadline = None;
                        }
                    }
                }
                body = receiver.recv(), if pending.len() < 256 => {
                    match body {
                        Ok(body) => {
                            quiet_until = tokio::time::Instant::now() + QUIET_RECOVERY_INTERVAL;
                            let envelope = self.client.decode_update_envelope(&body)?;
                            // Sequence gaps often close by themselves: envelopes
                            // travel parallel paths and arrive slightly out of
                            // order. Hold an out-of-order envelope for a short
                            // grace instead of paying a full recovery round.
                            if let Some((start, _)) = envelope_seq_window(&envelope) {
                                if start > received.seq + 1 {
                                    if gap_buffer.len() >= SEQ_GAP_BUFFER_CAP {
                                        // Too much is missing to reorder
                                        // cheaply; reconcile fully instead of
                                        // buffering without a bound.
                                        return Err(ClientError::UpdateGap(
                                            "missing update sequence",
                                        ));
                                    }
                                    let pos = gap_buffer
                                        .iter()
                                        .position(|buffered| {
                                            envelope_seq_window(buffered)
                                                .map(|(s, _)| s > start)
                                                .unwrap_or(false)
                                        })
                                        .unwrap_or(gap_buffer.len());
                                    gap_buffer.insert(pos, envelope);
                                    if gap_deadline.is_none() {
                                        gap_deadline = Some(tokio::time::Instant::now() + SEQ_GAP_GRACE);
                                    }
                                    continue;
                                }
                            }
                            if !gap_buffer.is_empty() {
                                // A contiguous envelope arrived; replay the
                                // buffer in order behind it, draining whatever
                                // is now contiguous.
                                let pos = gap_buffer
                                    .iter()
                                    .position(|buffered| {
                                        envelope_seq_window(buffered)
                                            .map(|(s, _)| s > envelope_seq_window(&envelope).map(|(s, _)| s).unwrap_or(0))
                                            .unwrap_or(false)
                                    })
                                    .unwrap_or(gap_buffer.len());
                                gap_buffer.insert(pos, envelope);
                                drain_gap_buffer(
                                    self,
                                    &mut gap_buffer,
                                    &mut pending,
                                    &mut received,
                                    &mut received_channels,
                                )?;
                                if gap_buffer.is_empty() {
                                    gap_deadline = None;
                                }
                                continue;
                            }
                            let (updates, account_next) = plan_envelope(
                                envelope,
                                self.client.stored().user_id as i64,
                                received,
                            )?;
                            let (updates, channels) =
                                self.stage_live_channels(updates, &mut received_channels)?;
                            let next = EnvelopeCheckpoint {
                                account: account_next,
                                channels,
                            };
                            if !updates.is_empty() || next.account != received || !next.channels.is_empty() {
                                received = next.account;
                                queue_pending(&mut pending, self, updates, next);
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            return Err(receiver_lag_gap());
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            return Err(ClientError::Session(SessionError::Closed));
                        }
                    }
                }
            }
        }
    }

    /// Resubscribe after transient dispatcher failures. `UpdateRecoveryStalled`
    /// is terminal for this loop and is logged at error level instead of
    /// starting another unbounded recovery cycle.
    pub async fn run_forever(self: &Arc<Self>) {
        loop {
            if let Err(err) = self.run().await {
                if matches!(err, ClientError::UpdateRecoveryStalled { .. }) {
                    tracing::error!(error = %err, "auragram dispatcher update recovery stalled");
                    break;
                }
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

    fn state(pts: i32, qts: i32, date: i32, seq: i32) -> StoredUpdateState {
        StoredUpdateState { pts, qts, date, seq }
    }

    fn account_update(pts: i32, pts_count: i32) -> types::Update {
        let types::Update::UpdateNewMessage(mut update) = private_update(false) else {
            panic!("fixture is not an account message update");
        };
        update.pts = pts;
        update.pts_count = pts_count;
        types::Update::UpdateNewMessage(update)
    }

    fn channel_pts_fixture() -> types::Update {
        let mut message = message_from(&private_update(false));
        message.peer_id = Box::new(types::ctor::PeerChannel { channel_id: 900 }.into());
        types::Update::UpdateNewChannelMessage(types::ctor::UpdateNewChannelMessage {
            message: Box::new(types::Message::Message(message)),
            pts: 77,
            pts_count: 1,
        })
    }


    fn delete_channel_update(channel_id: i64, pts: i32, count: i32) -> types::Update {
        types::Update::UpdateDeleteChannelMessages(types::ctor::UpdateDeleteChannelMessages {
            channel_id,
            messages: vec![1],
            pts,
            pts_count: count,
        })
    }

    fn read_channel_update(channel_id: i64, pts: i32) -> types::Update {
        types::Update::UpdateReadChannelInbox(types::ctor::UpdateReadChannelInbox {
            folder_id: None,
            channel_id,
            max_id: 10,
            still_unread_count: 0,
            pts,
        })
    }

    fn too_long_update(channel_id: i64, pts: Option<i32>) -> types::Update {
        types::Update::UpdateChannelTooLong(types::ctor::UpdateChannelTooLong {
            channel_id,
            pts,
            last_msg_id: None,
            last_msg_date: None,
        })
    }


    fn dialog_fixture(channel_id: i64, pts: Option<i32>) -> types::Dialog {
        types::Dialog::Dialog(types::ctor::Dialog {
            pinned: false,
            unread_mark: false,
            view_forum_as_messages: false,
            peer: Box::new(types::ctor::PeerChannel { channel_id }.into()),
            top_message: 0,
            read_inbox_max_id: 0,
            read_outbox_max_id: 0,
            unread_count: 0,
            unread_mentions_count: 0,
            unread_reactions_count: 0,
            unread_poll_votes_count: 0,
            notify_settings: Box::new(types::PeerNotifySettings::PeerNotifySettings(
                types::ctor::PeerNotifySettings {
                    show_previews: None,
                    silent: None,
                    mute_until: None,
                    ios_sound: None,
                    android_sound: None,
                    other_sound: None,
                    stories_muted: None,
                    stories_hide_sender: None,
                    stories_ios_sound: None,
                    stories_android_sound: None,
                    stories_other_sound: None,
                },
            )),
            pts,
            draft: None,
            folder_id: None,
            ttl_period: None,
        })
    }

    fn managed_bot(qts: i32) -> types::Update {
        types::Update::UpdateManagedBot(types::ctor::UpdateManagedBot {
            user_id: CORRESPONDENT,
            bot_id: 999,
            qts,
        })
    }

    fn checkpoint(account: StoredUpdateState) -> EnvelopeCheckpoint {
        EnvelopeCheckpoint {
            account,
            channels: Vec::new(),
        }
    }

    fn full_envelope(updates: Vec<types::Update>, seq: i32, date: i32) -> types::Updates {
        types::Updates::Updates(types::ctor::Updates {
            updates,
            users: Vec::new(),
            chats: Vec::new(),
            date,
            seq,
        })
    }

    fn short_envelope(update: types::Update, date: i32) -> types::Updates {
        types::Updates::UpdateShort(types::ctor::UpdateShort {
            update: Box::new(update),
            date,
        })
    }


    #[tokio::test]
    async fn listeners_capture_one_matching_update_before_wait_and_do_not_consume_it() {
        let registry = Arc::new(Listeners::default());
        let filter = UpdateFilter::And(vec![
            UpdateFilter::IncomingMessage,
            UpdateFilter::MessageInChat(CORRESPONDENT),
        ]);
        let first = registry.register(1, filter.clone());
        let second = registry.register(2, filter);
        registry.deliver(&private_update(true), || panic!("outgoing message matched"));
        registry.deliver(&channel_pts_fixture(), || panic!("different chat matched"));
        registry.deliver(&private_update(false), || 42);
        registry.deliver(&private_update(false), || panic!("listener fired twice"));
        assert_eq!(first.wait(Duration::ZERO).await.unwrap(), 42);
        assert_eq!(second.wait(Duration::ZERO).await.unwrap(), 42);
    }

    #[test]
    fn message_in_chat_respects_peer_kind_and_rejects_invalid_peer_ids() {
        let mut update = channel_pts_fixture();
        let types::Update::UpdateNewChannelMessage(inner) = &mut update else {
            unreachable!("channel fixture");
        };
        let types::Message::Message(message) = inner.message.as_mut() else {
            unreachable!("message fixture");
        };
        message.peer_id = Box::new(types::ctor::PeerChannel { channel_id: i64::MAX }.into());
        assert!(!UpdateFilter::MessageInChat(i64::MIN).matches_update(&update));

        let update = channel_pts_fixture();
        let signed = crate::model::signed_channel_id(900);
        assert!(UpdateFilter::MessageInChat(signed).matches_update(&update));
        assert!(!UpdateFilter::MessageInChat(900).matches_update(&update));
        assert!(!UpdateFilter::MessageInChat(-900).matches_update(&update));
    }

    #[tokio::test]
    async fn listeners_unregister_on_drop_timeout_or_wait_cancellation() {
        use futures::FutureExt;
        let registry = Arc::new(Listeners::<()>::default());
        drop(registry.register(1, UpdateFilter::All));
        assert!(registry.entries.lock().unwrap().is_empty());
        let listener = registry.register(2, UpdateFilter::All);
        assert_eq!(
            listener.wait(Duration::ZERO).await,
            Err(WaitForError::Timeout)
        );
        assert!(registry.entries.lock().unwrap().is_empty());
        let listener = registry.register(3, UpdateFilter::All);
        let mut waiting = Box::pin(listener.wait(Duration::from_secs(60)));
        assert!(waiting.as_mut().now_or_never().is_none());
        drop(waiting);
        assert!(registry.entries.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn listener_does_not_keep_dispatcher_registry_alive() {
        let registry = Arc::new(Listeners::<()>::default());
        let listener = registry.register(1, UpdateFilter::All);
        drop(registry);
        assert_eq!(
            listener.wait(Duration::ZERO).await,
            Err(WaitForError::Closed)
        );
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
    #[test]
    fn gap_budget_backs_off_then_boxes_latest_gap() {
        let mut budget = GapRecoveryBudget::default();
        for (round, expected_ms) in [250, 500, 1000, 2000, 4000].into_iter().enumerate() {
            let source = if round % 2 == 0 {
                ClientError::UpdateGap("account gap")
            } else {
                ClientError::ChannelUpdateGap { channel_id: 77 }
            };
            assert_eq!(
                budget.retry_after_gap(source).expect("retry delay"),
                Duration::from_millis(expected_ms)
            );
        }

        let error = budget
            .retry_after_gap(ClientError::UpdateGap("latest account gap"))
            .expect_err("sixth consecutive gap must stall");
        let ClientError::UpdateRecoveryStalled { attempts, source } = error else {
            panic!("sixth consecutive gap must produce UpdateRecoveryStalled");
        };
        assert_eq!(attempts, MAX_GAP_RECOVERY_RETRIES);
        assert!(matches!(*source, ClientError::UpdateGap("latest account gap")));
    }

    #[test]
    fn gap_budget_ignores_date_only_and_resets_on_checkpoint_progress() {
        let before = state(10, 20, 30, 40);
        let mut budget = GapRecoveryBudget {
            retries: 3,
        };
        budget.account_committed(before, state(10, 20, 31, 40));
        assert_eq!(budget.retries, 3, "date-only progress must not reset");

        for next in [
            state(11, 20, 30, 40),
            state(10, 21, 30, 40),
            state(10, 20, 30, 41),
        ] {
            budget.retries = 3;
            budget.account_committed(before, next);
            assert_eq!(budget.retries, 0);
        }

        budget.retries = 3;
        budget.checkpoint_progressed();
        assert_eq!(budget.retries, 0, "channel progress must reset");
    }

    #[test]
    fn planner_accepts_contiguous_and_rejects_missing_or_duplicate_pts() {
        let initial = state(10, 0, 0, 0);
        let (updates, next) = plan_envelope(
            short_envelope(account_update(12, 2), 30),
            SELF_ID,
            initial,
        )
        .expect("contiguous pts range");
        assert_eq!(updates.len(), 1);
        assert_eq!(next.pts, 12);
        assert_eq!(next.date, 30);

        let gap = plan_envelope(
            short_envelope(account_update(13, 2), 31),
            SELF_ID,
            initial,
        );
        assert!(matches!(gap, Err(ClientError::UpdateGap(_))));

        let (updates, next) = plan_envelope(
            short_envelope(account_update(12, 2), 32),
            SELF_ID,
            state(12, 0, 0, 0),
        )
        .expect("overlapping pts range is a duplicate, not a fatal gap");
        assert!(updates.is_empty());
        assert_eq!(next.pts, 12);
    }

    #[test]
    fn planner_keeps_channel_pts_out_of_account_cursor() {
        let (updates, next) = plan_envelope(
            short_envelope(channel_pts_fixture(), 40),
            SELF_ID,
            state(10, 0, 0, 0),
        )
        .expect("channel pts is independently scoped");
        assert_eq!(updates.len(), 1);
        assert_eq!(next.pts, 10);
        assert_eq!(next.date, 40);
    }

    #[test]
    fn planner_tracks_qts_and_seq_only_envelopes() {
        let (updates, next) = plan_envelope(
            short_envelope(managed_bot(1), 50),
            SELF_ID,
            state(0, 0, 0, 0),
        )
        .expect("contiguous qts");
        assert_eq!(updates.len(), 1);
        assert_eq!(next.qts, 1);
        assert!(matches!(
            plan_envelope(short_envelope(managed_bot(3), 51), SELF_ID, state(0, 1, 50, 0)),
            Err(ClientError::UpdateGap(_))
        ));

        let (updates, next) = plan_envelope(full_envelope(Vec::new(), 1, 60), SELF_ID, state(0, 1, 50, 0))
            .expect("seq-only envelope");
        assert!(updates.is_empty());
        assert_eq!(next.seq, 1);
        assert_eq!(next.date, 60);
    }

    #[test]
    fn duplicate_sequence_suppresses_plain_updates_but_not_new_counters_or_channel_pts() {
        let initial = state(10, 0, 0, 1);
        let envelope = full_envelope(
            vec![
                types::Update::UpdateConfig(types::ctor::UpdateConfig {}),
                channel_pts_fixture(),
                account_update(12, 2),
            ],
            1,
            70,
        );
        let (updates, next) = plan_envelope(envelope, SELF_ID, initial).expect("duplicate seq remains usable");
        assert_eq!(updates.len(), 2);
        assert!(matches!(updates[0], types::Update::UpdateNewChannelMessage(_)));
        assert!(matches!(updates[1], types::Update::UpdateNewMessage(_)));
        assert_eq!(next.pts, 12);
        assert_eq!(next.seq, 1);
    }

    #[test]
    fn planner_rejects_too_long_and_missing_pts_before_any_dispatch() {
        let initial = state(10, 0, 0, 0);
        assert!(matches!(
            plan_envelope(
                types::Updates::UpdatesTooLong(types::ctor::UpdatesTooLong {}),
                SELF_ID,
                initial,
            ),
            Err(ClientError::UpdateGap("Telegram sent UpdatesTooLong"))
        ));

        let missing = plan_envelope(
            short_envelope(account_update(13, 2), 80),
            SELF_ID,
            initial,
        );
        assert!(matches!(missing, Err(ClientError::UpdateGap(_))));
        assert!(matches!(receiver_lag_gap(), ClientError::UpdateGap("update receiver lagged")));
    }

    #[test]
    fn slice_validation_rejects_unchanged_seq_only_and_accepts_qts_progress() {
        let cursor = state(10, 20, 30, 40);
        assert!(matches!(
            validate_slice(cursor, state(10, 20, 30, 41)),
            Err(ClientError::UpdateRecoveryIncomplete(_))
        ));
        assert!(matches!(
            validate_slice(cursor, state(9, 20, 30, 40)),
            Err(ClientError::UpdateRecoveryIncomplete(
                "updates difference state regressed"
            ))
        ));
        validate_slice(cursor, state(10, 21, 30, 40)).expect("qts-only progress advances the RPC cursor");
    }

    #[tokio::test]
    async fn out_of_order_completion_cannot_commit_later_checkpoint() {
        use futures::FutureExt;

        let committed_state = state(1, 0, 0, 0);
        let first_state = state(2, 0, 0, 0);
        let second_state = state(3, 0, 0, 0);
        let mut committed = committed_state;
        let mut saved = Vec::new();
        let (first_tx, first_rx) = tokio::sync::oneshot::channel();
        let (second_tx, second_rx) = tokio::sync::oneshot::channel();
        let mut pending = PendingEnvelopes::new();
        pending.push_back(Box::pin(async move {
            first_rx.await.expect("first completion");
            Ok(checkpoint(first_state))
        }));
        pending.push_back(Box::pin(async move {
            second_rx.await.expect("second completion");
            Ok(checkpoint(second_state))
        }));

        second_tx.send(()).expect("complete later envelope");
        assert!(pending.next().now_or_never().is_none());
        first_tx.send(()).expect("complete earlier envelope");

        let first = pending.next().await;
        commit_envelope_completed(
            first,
            &mut committed,
            |next| {
                saved.push(next);
                Ok(())
            },
            |_, _| Ok(()),
        )
        .expect("commit first prefix");
        assert_eq!(saved, vec![first_state]);
        assert_eq!(committed, first_state);

        let second = pending.next().await;
        commit_envelope_completed(
            second,
            &mut committed,
            |next| {
                saved.push(next);
                Ok(())
            },
            |_, _| Ok(()),
        )
        .expect("commit second prefix");
        assert_eq!(saved, vec![first_state, second_state]);
        assert_eq!(committed, second_state);
    }

    #[tokio::test]
    async fn handler_groups_respect_priority_matching_and_propagation() {
        use HandlerPropagation::{Continue, NextGroup, Stop};
        let groups = BTreeMap::from([
            (10, vec![("later group", Some(NextGroup))]),
            (
                -5,
                vec![
                    ("not matched", None),
                    ("first", Some(Continue)),
                    ("second", Some(NextGroup)),
                    ("skipped peer", Some(Continue)),
                ],
            ),
            (
                0,
                vec![("stop", Some(Stop)), ("skipped after stop", Some(NextGroup))],
            ),
        ]);
        let mut seen = Vec::new();
        run_handler_groups(groups.into_values(), |(label, result)| {
            result.map(|result| {
                seen.push(label);
                std::future::ready(result)
            })
        })
        .await;
        assert_eq!(seen, ["first", "second", "stop"]);
    }

    #[tokio::test]
    async fn grouped_handler_factory_panic_is_error_and_no_checkpoint_is_written() {
        let groups = BTreeMap::from([(0, vec![()])]);
        let grouped: BoxedHandlerFuture = Box::pin(async move {
            run_handler_groups(
                groups.into_values(),
                |_| -> Option<std::future::Ready<HandlerPropagation>> {
                    panic!("controlled grouped handler construction panic");
                },
            )
            .await;
        });
        let result = join_handler_futures(vec![grouped]).await;
        assert!(matches!(result, Err(ClientError::UpdateHandlerFailed)));
    }

    #[tokio::test]
    async fn registry_snapshot_is_shared_until_a_handler_is_registered() {
        let handler: GroupedUpdateHandler =
            Arc::new(|_| Box::pin(std::future::ready(HandlerPropagation::Continue)));
        let mut shared = Arc::new(HandlerRegistry::default());
        Arc::make_mut(&mut shared)
            .groups
            .entry(0)
            .or_default()
            .push((1, UpdateFilter::All, handler.clone()));

        // Taking a snapshot for a dispatch copies nothing.
        let snapshot = Arc::clone(&shared);
        assert!(Arc::ptr_eq(&snapshot, &shared));

        // Registering while that dispatch is in flight leaves it untouched.
        Arc::make_mut(&mut shared)
            .groups
            .entry(0)
            .or_default()
            .push((2, UpdateFilter::All, handler));
        assert!(!Arc::ptr_eq(&snapshot, &shared));
        assert_eq!(snapshot.groups[&0].len(), 1);
        assert_eq!(shared.groups[&0].len(), 2);
    }

    #[tokio::test]
    async fn handler_groups_run_from_a_borrowed_registry() {
        use HandlerPropagation::{Continue, NextGroup};
        let groups = BTreeMap::from([
            (1, vec![("second group", Some(Continue))]),
            (0, vec![("first", Some(NextGroup)), ("skipped", Some(Continue))]),
        ]);
        let mut seen = Vec::new();
        run_handler_groups(groups.values(), |(label, result)| {
            result.map(|result| {
                seen.push(*label);
                std::future::ready(result)
            })
        })
        .await;
        assert_eq!(seen, ["first", "second group"]);
        // The registry is still there for the next update.
        assert_eq!(groups.len(), 2);
    }

    #[tokio::test]
    async fn handler_panic_is_error_and_no_checkpoint_is_written() {
        let panic_future: BoxedHandlerFuture = Box::pin(async {
            panic!("controlled handler panic");
        });
        let result = join_handler_futures(vec![panic_future]).await;
        assert!(matches!(result, Err(ClientError::UpdateHandlerFailed)));
    }


    #[test]
    fn channel_event_classifies_counted_catchup_and_read_updates() {
        assert_eq!(
            channel_event(&delete_channel_update(7, 12, 2)),
            Some(ChannelEvent::Counted { channel_id: 7, pts: 12, count: 2 })
        );
        assert_eq!(
            channel_event(&too_long_update(8, None)),
            Some(ChannelEvent::CatchUp { channel_id: 8, hint: None })
        );
        assert_eq!(
            channel_event(&read_channel_update(9, 14)),
            Some(ChannelEvent::Read { channel_id: 9, pts: 14 })
        );
    }

    #[test]
    fn channel_staging_seeds_first_baseline_and_tracks_channels_independently() {
        let mut seeds = Vec::new();
        let (updates, changes) = stage_channel_events(
            vec![
                delete_channel_update(7, 5, 1),
                delete_channel_update(7, 6, 1),
                delete_channel_update(8, 11, 1),
            ],
            |_| Ok(None),
            |channel_id, pts| {
                seeds.push((channel_id, pts));
                Ok(())
            },
        )
        .expect("first observed channel cursors seed baselines");
        assert_eq!(updates.len(), 3);
        assert_eq!(seeds, vec![(7, 4), (8, 10)]);
        assert_eq!(changes, vec![(7, 6), (8, 11)]);
    }

    #[test]
    fn channel_staging_deduplicates_and_rejects_gaps() {
        let (updates, changes) = stage_channel_events(
            vec![delete_channel_update(7, 5, 1)],
            |_| Ok(Some(5)),
            |_, _| Ok(()),
        )
        .expect("overlapping channel update is a duplicate");
        assert!(updates.is_empty());
        assert!(changes.is_empty());

        let gap = stage_channel_events(
            vec![delete_channel_update(7, 7, 2)],
            |_| Ok(Some(4)),
            |_, _| Ok(()),
        );
        assert!(matches!(gap, Err(ClientError::ChannelUpdateGap { channel_id: 7 })));
    }

    #[test]
    fn channel_staging_read_and_catchup_rules() {
        let (updates, _) = stage_channel_events(
            vec![read_channel_update(7, 9)],
            |_| Ok(None),
            |_, _| Ok(()),
        )
        .expect("read without a cursor does not initialize the channel");
        assert_eq!(updates.len(), 1);

        let read_gap = stage_channel_events(
            vec![read_channel_update(7, 9)],
            |_| Ok(Some(8)),
            |_, _| Ok(()),
        );
        assert!(matches!(read_gap, Err(ClientError::ChannelUpdateGap { channel_id: 7 })));

        let (updates, _) = stage_channel_events(
            vec![too_long_update(7, Some(8))],
            |_| Ok(Some(8)),
            |_, _| Ok(()),
        )
        .expect("already reconciled catch-up marker passes through");
        assert_eq!(updates.len(), 1);

        let mut seeds = Vec::new();
        let unknown = stage_channel_events(
            vec![too_long_update(7, Some(8))],
            |_| Ok(None),
            |channel_id, pts| {
                seeds.push((channel_id, pts));
                Ok(())
            },
        );
        assert!(matches!(unknown, Err(ClientError::ChannelUpdateGap { channel_id: 7 })));
        assert_eq!(seeds, vec![(7, 8)]);
    }



    #[test]
    fn channel_difference_progress_rejects_regression_and_nonfinal_stall() {
        assert!(matches!(
            validate_channel_difference_progress(7, 10, 9, true),
            Err(ClientError::ChannelRecoveryIncomplete {
                channel_id: 7,
                reason: "channel difference state regressed"
            })
        ));
        assert!(matches!(
            validate_channel_difference_progress(7, 10, 10, false),
            Err(ClientError::ChannelRecoveryIncomplete {
                channel_id: 7,
                reason: "channel difference did not advance"
            })
        ));
        assert!(validate_channel_difference_progress(7, 10, 10, true).unwrap());
        assert!(validate_channel_difference_progress(7, 10, 11, true).unwrap());
    }

    #[test]
    fn stale_duplicate_sequence_without_accepted_updates_does_not_move_date() {
        let initial = state(10, 0, 0, 1);
        let (_, next) = plan_envelope(
            full_envelope(vec![types::Update::UpdateConfig(types::ctor::UpdateConfig {})], 1, 90),
            SELF_ID,
            initial,
        )
        .expect("plain duplicate envelope is suppressed");
        assert_eq!(next.date, initial.date);
    }

    #[test]
    fn channel_checkpoint_commits_channel_cursor_before_account_cursor() {
        use std::sync::{Arc, Mutex};
        let order = Arc::new(Mutex::new(Vec::new()));
        let channel_order = order.clone();
        let account_order = order.clone();
        let mut committed = state(1, 0, 0, 0);
        let checkpoint = EnvelopeCheckpoint {
            account: state(2, 0, 0, 0),
            channels: vec![(7, 9)],
        };
        let channels = commit_envelope_completed(
            Some(Ok(checkpoint)),
            &mut committed,
            |next| {
                assert_eq!(next, state(2, 0, 0, 0));
                account_order.lock().unwrap().push("account");
                Ok(())
            },
            |channel_id, pts| {
                assert_eq!((channel_id, pts), (7, 9));
                channel_order.lock().unwrap().push("channel");
                Ok(())
            },
        )
        .expect("checkpoint commits");
        assert_eq!(channels, vec![(7, 9)]);
        assert_eq!(*order.lock().unwrap(), vec!["channel", "account"]);
    }

    #[tokio::test]
    async fn failed_earlier_envelope_blocks_later_channel_checkpoint() {
        use futures::FutureExt;
        let mut committed = state(1, 0, 0, 0);
        let mut channel_saves = Vec::new();
        let (first_tx, first_rx) = tokio::sync::oneshot::channel();
        let (second_tx, second_rx) = tokio::sync::oneshot::channel();
        let mut pending = PendingEnvelopes::new();
        pending.push_back(Box::pin(async move {
            first_rx.await.expect("first completion");
            Err(ClientError::UpdateHandlerFailed)
        }));
        pending.push_back(Box::pin(async move {
            second_rx.await.expect("second completion");
            Ok(EnvelopeCheckpoint {
                account: state(2, 0, 0, 0),
                channels: vec![(7, 9)],
            })
        }));

        second_tx.send(()).expect("complete later envelope");
        assert!(pending.next().now_or_never().is_none());
        first_tx.send(()).expect("complete earlier failed envelope");
        let first = pending.next().await;
        let result = commit_envelope_completed(
            first,
            &mut committed,
            |_| Ok(()),
            |channel_id, pts| {
                channel_saves.push((channel_id, pts));
                Ok(())
            },
        );
        assert!(matches!(result, Err(ClientError::UpdateHandlerFailed)));
        assert!(channel_saves.is_empty());
        assert_eq!(committed, state(1, 0, 0, 0));
    }



    #[test]
    fn channel_too_long_snapshot_requires_matching_dialog_pts() {
        assert_eq!(channel_too_long_pts(7, &dialog_fixture(7, Some(12))).unwrap(), 12);
        assert!(matches!(
            channel_too_long_pts(7, &dialog_fixture(8, Some(12))),
            Err(ClientError::ChannelRecoveryIncomplete {
                channel_id: 7,
                reason: "channel difference snapshot is for another channel"
            })
        ));
        assert!(matches!(
            channel_too_long_pts(7, &dialog_fixture(7, None)),
            Err(ClientError::ChannelRecoveryIncomplete {
                channel_id: 7,
                reason: "channel difference snapshot lacks channel pts"
            })
        ));
    }



    #[test]
    fn terminal_state_may_be_identical_but_slice_state_must_progress() {
        let cursor = state(10, 20, 30, 40);
        validate_recovered_state(cursor, cursor).expect("terminal channel-only state may be unchanged");
        assert!(matches!(
            validate_slice(cursor, cursor),
            Err(ClientError::UpdateRecoveryIncomplete(
                "updates difference slice did not advance"
            ))
        ));
    }

    #[test]
    fn chat_id_is_taken_from_messages_and_channel_deletions_only() {
        assert_eq!(update_chat_id(&private_update(false)), Some(CORRESPONDENT));
        let deleted = types::Update::UpdateDeleteChannelMessages(types::ctor::UpdateDeleteChannelMessages {
            channel_id: 55,
            messages: vec![1],
            pts: 2,
            pts_count: 1,
        });
        assert_eq!(update_chat_id(&deleted), Some(crate::model::signed_channel_id(55)));
        // Account-wide deletions do not say which chat they belong to.
        let anywhere = types::Update::UpdateDeleteMessages(types::ctor::UpdateDeleteMessages {
            messages: vec![1],
            pts: 2,
            pts_count: 1,
        });
        assert_eq!(update_chat_id(&anywhere), None);
    }

    #[tokio::test]
    async fn chat_lanes_keep_one_chat_in_order_while_other_chats_overlap() {
        let lanes = Arc::new(ChatLanes::default());
        // Reserved in receive order: chat 1 gets a, b and c; chat 2 gets one update between them.
        let tickets = vec![
            ("a", lanes.reserve(1)),
            ("b", lanes.reserve(1)),
            ("other", lanes.reserve(2)),
            ("c", lanes.reserve(1)),
        ];
        let log = Arc::new(Mutex::new(Vec::new()));
        let (release_a, a_may_finish) = oneshot::channel::<()>();
        let mut a_may_finish = Some(a_may_finish);
        let mut running = futures::stream::FuturesUnordered::new();
        // Pushed newest first, so poll order is the reverse of reservation order.
        for (name, mut ticket) in tickets.into_iter().rev() {
            let log = log.clone();
            let gate = if name == "a" { a_may_finish.take() } else { None };
            running.push(async move {
                ticket.wait_turn().await;
                log.lock().unwrap().push(format!("{name} start"));
                if let Some(gate) = gate {
                    gate.await.expect("release a");
                }
                tokio::task::yield_now().await;
                log.lock().unwrap().push(format!("{name} end"));
                drop(ticket);
            });
        }
        // While a's handler is still running, the other chat finishes and b has not started.
        for _ in 0..16 {
            let _ = futures::poll!(running.next());
            tokio::task::yield_now().await;
        }
        {
            let log = log.lock().unwrap();
            assert!(log.contains(&"a start".to_owned()) && log.contains(&"other end".to_owned()), "{log:?}");
            assert!(!log.iter().any(|line| line.starts_with('b') || line.starts_with('c')), "{log:?}");
        }
        release_a.send(()).expect("a is waiting");
        while running.next().await.is_some() {}
        let chat_one: Vec<_> = log
            .lock()
            .unwrap()
            .iter()
            .filter(|line| !line.starts_with("other"))
            .cloned()
            .collect();
        assert_eq!(chat_one, ["a start", "a end", "b start", "b end", "c start", "c end"]);
        assert!(lanes.tails.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn dropping_a_lane_ticket_lets_the_next_update_run() {
        let lanes = Arc::new(ChatLanes::default());
        let first = lanes.reserve(7);
        let mut second = lanes.reserve(7);
        assert!(futures::poll!(std::pin::pin!(second.wait_turn())).is_pending());
        // The update ahead is cancelled before its handlers ever ran.
        drop(first);
        second.wait_turn().await;
        assert_eq!(lanes.tails.lock().unwrap().len(), 1);
        drop(second);
        assert!(lanes.tails.lock().unwrap().is_empty());
    }
}
