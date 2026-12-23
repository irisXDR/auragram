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

use crate::{Client, ClientError};
use crate::tl::generated::{functions, types};
use std::sync::Arc;
use std::time::Duration;

pub async fn get_scheduled_history(
    client: Arc<Client>,
    peer: types::InputPeer,
) -> Result<Vec<types::Message>, ClientError> {
    let response: types::MessagesMessages = client
        .invoke(
            &functions::MessagesGetScheduledHistory {
                peer: Box::new(peer),
                hash: 0,
            },
            Duration::from_secs(20),
        )
        .await?;
    cache_messages_response(&client, &response);
    Ok(messages_from_response(response))
}

fn cache_messages_response(client: &Client, response: &types::MessagesMessages) {
    match response {
        types::MessagesMessages::MessagesMessages(value) => {
            client.cache_chats(&value.chats);
            client.cache_users(&value.users);
        }
        types::MessagesMessages::MessagesMessagesSlice(value) => {
            client.cache_chats(&value.chats);
            client.cache_users(&value.users);
        }
        types::MessagesMessages::MessagesChannelMessages(value) => {
            client.cache_chats(&value.chats);
            client.cache_users(&value.users);
        }
        types::MessagesMessages::MessagesMessagesNotModified(_) => {}
    }
}

pub fn messages_from_response(response: types::MessagesMessages) -> Vec<types::Message> {
    match response {
        types::MessagesMessages::MessagesMessages(value) => value.messages,
        types::MessagesMessages::MessagesMessagesSlice(value) => value.messages,
        types::MessagesMessages::MessagesChannelMessages(value) => value.messages,
        types::MessagesMessages::MessagesMessagesNotModified(_) => Vec::new(),
    }
}

pub async fn get_history(
    client: Arc<Client>,
    peer: types::InputPeer,
    offset_id: i32,
    limit: i32,
) -> Result<Vec<types::Message>, ClientError> {
    let response: types::MessagesMessages = client
        .invoke(
            &functions::MessagesGetHistory {
                peer: Box::new(peer),
                offset_id,
                offset_date: 0,
                add_offset: 0,
                limit,
                max_id: 0,
                min_id: 0,
                hash: 0,
            },
            Duration::from_secs(20),
        )
        .await?;
    cache_messages_response(&client, &response);
    Ok(messages_from_response(response))
}

pub async fn get_messages(
    client: Arc<Client>,
    ids: Vec<i32>,
) -> Result<Vec<types::Message>, ClientError> {
    let input_ids = ids
        .into_iter()
        .map(|id| types::InputMessage::InputMessageID(types::ctor::InputMessageID { id }))
        .collect();
    let response: types::MessagesMessages = client
        .invoke(
            &functions::MessagesGetMessages { id: input_ids },
            Duration::from_secs(20),
        )
        .await?;
    cache_messages_response(&client, &response);
    Ok(messages_from_response(response))
}

pub async fn mark_read(
    client: Arc<Client>,
    peer: types::InputPeer,
    max_id: i32,
) -> Result<bool, ClientError> {
    let response: types::MessagesAffectedMessages = client
        .invoke(
            &functions::MessagesReadHistory {
                peer: Box::new(peer),
                max_id,
            },
            Duration::from_secs(15),
        )
        .await?;
    Ok(matches!(
        response,
        types::MessagesAffectedMessages::MessagesAffectedMessages(_)
    ))
}

pub async fn search_messages(
    client: Arc<Client>,
    peer: types::InputPeer,
    query: String,
    filter: Option<types::MessagesFilter>,
    offset_id: i32,
    limit: i32,
) -> Result<Vec<types::Message>, ClientError> {
    let response: types::MessagesMessages = client
        .invoke(
            &functions::MessagesSearch {
                peer: Box::new(peer),
                q: query,
                from_id: None,
                saved_peer_id: None,
                saved_reaction: None,
                top_msg_id: None,
                filter: Box::new(filter.unwrap_or(
                    types::MessagesFilter::InputMessagesFilterEmpty(
                        types::ctor::InputMessagesFilterEmpty {},
                    ),
                )),
                min_date: 0,
                max_date: 0,
                offset_id,
                add_offset: 0,
                limit,
                max_id: 0,
                min_id: 0,
                hash: 0,
            },
            Duration::from_secs(20),
        )
        .await?;
    cache_messages_response(&client, &response);
    Ok(messages_from_response(response))
}

pub struct ChatHistory {
    client: Arc<Client>,
    peer: types::InputPeer,
    offset_id: i32,
    batch: std::collections::VecDeque<types::Message>,
    exhausted: bool,
    limit: i32,
}

impl ChatHistory {
    pub fn new(client: Arc<Client>, peer: types::InputPeer, limit: i32) -> Self {
        Self {
            client,
            peer,
            offset_id: 0,
            batch: std::collections::VecDeque::new(),
            exhausted: false,
            limit: limit.clamp(1, 100),
        }
    }

    pub async fn next(&mut self) -> Result<Option<types::Message>, ClientError> {
        loop {
            if let Some(message) = self.batch.pop_front() {
                let message_id = match &message {
                    types::Message::Message(value) => Some(value.id),
                    types::Message::MessageService(value) => Some(value.id),
                    types::Message::MessageEmpty(value) => Some(value.id),
                };
                if let Some(id) = message_id {
                    self.offset_id = id;
                }
                return Ok(Some(message));
            }
            if self.exhausted {
                return Ok(None);
            }
            let page = get_history(
                self.client.clone(),
                self.peer.clone(),
                self.offset_id,
                self.limit,
            )
            .await?;
            if page.is_empty() {
                self.exhausted = true;
                return Ok(None);
            }
            self.batch.extend(page);
        }
    }
}

pub fn history(client: Arc<Client>, peer: types::InputPeer, limit: i32) -> ChatHistory {
    ChatHistory::new(client, peer, limit)
}

pub async fn get_replies(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    offset_id: i32,
    limit: i32,
) -> Result<Vec<types::Message>, ClientError> {
    let response: types::MessagesMessages = client
        .invoke(
            &functions::MessagesGetReplies {
                peer: Box::new(peer),
                msg_id: message_id,
                offset_id,
                offset_date: 0,
                add_offset: 0,
                limit,
                max_id: 0,
                min_id: 0,
                hash: 0,
            },
            Duration::from_secs(20),
        )
        .await?;
    cache_messages_response(&client, &response);
    Ok(messages_from_response(response))
}

pub async fn get_discussion_message(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
) -> Result<types::MessagesDiscussionMessage, ClientError> {
    client
        .invoke(
            &functions::MessagesGetDiscussionMessage {
                peer: Box::new(peer),
                msg_id: message_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_unread_mentions(
    client: Arc<Client>,
    peer: types::InputPeer,
    limit: i32,
) -> Result<Vec<types::Message>, ClientError> {
    let response: types::MessagesMessages = client
        .invoke(
            &functions::MessagesGetUnreadMentions {
                peer: Box::new(peer),
                top_msg_id: None,
                offset_id: 0,
                add_offset: 0,
                limit,
                max_id: 0,
                min_id: 0,
            },
            Duration::from_secs(20),
        )
        .await?;
    cache_messages_response(&client, &response);
    Ok(messages_from_response(response))
}

pub async fn read_mentions(
    client: Arc<Client>,
    peer: types::InputPeer,
    top_msg_id: Option<i32>,
) -> Result<types::MessagesAffectedHistory, ClientError> {
    client
        .invoke(
            &functions::MessagesReadMentions {
                peer: Box::new(peer),
                top_msg_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn read_history(
    client: Arc<Client>,
    peer: types::InputPeer,
    max_id: i32,
) -> Result<types::MessagesAffectedMessages, ClientError> {
    client
        .invoke(
            &functions::MessagesReadHistory {
                peer: Box::new(peer),
                max_id,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn search_global(
    client: Arc<Client>,
    query: impl Into<String>,
    filter: types::MessagesFilter,
    offset_peer: types::InputPeer,
    offset_id: i32,
    limit: i32,
) -> Result<Vec<types::Message>, ClientError> {
    let response: types::MessagesMessages = client
        .invoke(
            &functions::MessagesSearchGlobal {
                broadcasts_only: false,
                groups_only: false,
                users_only: false,
                folder_id: None,
                community: None,
                q: query.into(),
                filter: Box::new(filter),
                min_date: 0,
                max_date: 0,
                offset_rate: 0,
                offset_peer: Box::new(offset_peer),
                offset_id,
                limit,
            },
            Duration::from_secs(20),
        )
        .await?;
    cache_messages_response(&client, &response);
    Ok(messages_from_response(response))
}

/// Fetch messages by id using the correct endpoint for the peer type.
/// `messages.getMessages` does not resolve channel messages, so channel peers
/// must go through `channels.getMessages`; this helper mirrors Pyroblack's
/// peer-aware `get_messages`.
pub async fn get_messages_for_peer(
    client: Arc<Client>,
    peer: types::InputPeer,
    ids: Vec<i32>,
) -> Result<Vec<types::Message>, ClientError> {
    let input_ids: Vec<types::InputMessage> = ids
        .into_iter()
        .map(|id| types::InputMessage::InputMessageID(types::ctor::InputMessageID { id }))
        .collect();
    if let types::InputPeer::InputPeerChannel(channel) = &peer {
        let response: types::MessagesMessages = client
            .invoke(
                &functions::ChannelsGetMessages {
                    channel: Box::new(types::InputChannel::InputChannel(
                        types::ctor::InputChannel {
                            channel_id: channel.channel_id,
                            access_hash: channel.access_hash,
                        },
                    )),
                    id: input_ids,
                },
                Duration::from_secs(20),
            )
            .await?;
        cache_messages_response(&client, &response);
        return Ok(messages_from_response(response));
    }
    let response: types::MessagesMessages = client
        .invoke(
            &functions::MessagesGetMessages { id: input_ids },
            Duration::from_secs(20),
        )
        .await?;
    cache_messages_response(&client, &response);
    Ok(messages_from_response(response))
}
