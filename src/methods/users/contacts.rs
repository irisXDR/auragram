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

use crate::client::{Client, ClientError};
use crate::storage::PeerKind;
use crate::tl::generated::{functions, types};
use std::sync::Arc;
use std::time::Duration;

pub async fn resolve_username(
    client: Arc<Client>,
    username: &str,
) -> Result<Option<types::InputPeer>, ClientError> {
    let username = username.trim_start_matches('@');
    let query = functions::ContactsResolveUsername {
        username: username.to_string(),
        referer: None,
    };
    let resolved: types::ContactsResolvedPeer =
        client.invoke(&query, Duration::from_secs(20)).await?;
    let types::ContactsResolvedPeer::ContactsResolvedPeer(value) = resolved;
    client.cache_users(&value.users);
    client.cache_chats(&value.chats);
    match *value.peer {
        types::Peer::PeerUser(peer) => Ok(client.input_peer_of_kind(
            PeerKind::User,
            peer.user_id,
        )),
        types::Peer::PeerChannel(peer) => {
            Ok(client
                .input_channel(peer.channel_id)
                .and_then(|channel| match channel {
                    types::InputChannel::InputChannel(value) => Some(
                        types::InputPeer::InputPeerChannel(types::ctor::InputPeerChannel {
                            channel_id: value.channel_id,
                            access_hash: value.access_hash,
                        }),
                    ),
                    _ => None,
                }))
        }
        types::Peer::PeerChat(peer) => Ok(Some(types::InputPeer::InputPeerChat(
            types::ctor::InputPeerChat {
                chat_id: peer.chat_id,
            },
        ))),
    }
}

pub async fn get_me(client: Arc<Client>) -> Result<types::User, ClientError> {
    let users: Vec<types::User> = client
        .invoke(
            &functions::UsersGetUsers {
                id: vec![types::InputUser::InputUserSelf(
                    types::ctor::InputUserSelf {},
                )],
            },
            Duration::from_secs(15),
        )
        .await?;
    client.cache_users(&users);
    users
        .into_iter()
        .next()
        .ok_or(ClientError::UnexpectedResponse)
}

pub async fn get_users(
    client: Arc<Client>,
    user_ids: Vec<i64>,
) -> Result<Vec<types::User>, ClientError> {
    let mut input_users = Vec::with_capacity(user_ids.len());
    for user_id in user_ids {
        match client.input_peer(user_id) {
            Some(types::InputPeer::InputPeerUser(value)) => {
                input_users.push(types::InputUser::InputUser(types::ctor::InputUser {
                    user_id: value.user_id,
                    access_hash: value.access_hash,
                }));
            }
            _ => return Err(ClientError::UnknownPeer(user_id)),
        }
    }
    let users: Vec<types::User> = client
        .invoke(
            &functions::UsersGetUsers { id: input_users },
            Duration::from_secs(20),
        )
        .await?;
    client.cache_users(&users);
    Ok(users)
}

pub async fn get_contacts(client: Arc<Client>) -> Result<types::ContactsContacts, ClientError> {
    let response: types::ContactsContacts = client
        .invoke(
            &functions::ContactsGetContacts { hash: 0 },
            Duration::from_secs(20),
        )
        .await?;
    if let types::ContactsContacts::ContactsContacts(value) = &response {
        client.cache_users(&value.users);
    }
    Ok(response)
}

pub async fn add_contact(
    client: Arc<Client>,
    phone: String,
    first_name: String,
    last_name: String,
) -> Result<types::ContactsImportedContacts, ClientError> {
    client
        .invoke(
            &functions::ContactsImportContacts {
                contacts: vec![types::InputContact::InputPhoneContact(
                    types::ctor::InputPhoneContact {
                        client_id: rand::random(),
                        phone,
                        first_name,
                        last_name,
                        note: None,
                    },
                )],
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_contacts(
    client: Arc<Client>,
    users: Vec<types::InputUser>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::ContactsDeleteContacts { id: users },
            Duration::from_secs(20),
        )
        .await
}

pub async fn block_peer(client: Arc<Client>, peer: types::InputPeer) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::ContactsBlock {
                my_stories_from: false,
                id: Box::new(peer),
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn unblock_peer(
    client: Arc<Client>,
    peer: types::InputPeer,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::ContactsUnblock {
                my_stories_from: false,
                id: Box::new(peer),
            },
            Duration::from_secs(15),
        )
        .await
}

#[derive(Clone, Debug)]
pub enum PeerRef {
    SelfPeer,
    Id(i64),
    Username(String),
    Input(types::InputPeer),
}

impl From<i64> for PeerRef {
    fn from(value: i64) -> Self {
        Self::Id(value)
    }
}

impl From<&str> for PeerRef {
    fn from(value: &str) -> Self {
        if value.eq_ignore_ascii_case("me") || value.eq_ignore_ascii_case("self") {
            Self::SelfPeer
        } else if let Ok(id) = value.parse::<i64>() {
            Self::Id(id)
        } else {
            Self::Username(value.to_string())
        }
    }
}

/// Resolve a user/channel/group identifier, username, or existing InputPeer.
/// Bot-API style `-100...` supergroup/channel IDs are normalized before cache
/// lookup. If the cache misses, one dialog-page refresh is attempted.
pub async fn resolve_peer(
    client: Arc<Client>,
    peer: impl Into<PeerRef>,
) -> Result<types::InputPeer, ClientError> {
    match peer.into() {
        PeerRef::SelfPeer => Ok(types::InputPeer::InputPeerSelf(
            types::ctor::InputPeerSelf {},
        )),
        PeerRef::Input(input) => Ok(input),
        PeerRef::Username(username) => resolve_username(client, &username)
            .await?
            .ok_or(ClientError::UnexpectedResponse),
        PeerRef::Id(id) => {
            if let Some(input) = client.input_peer(id) {
                return Ok(input);
            }
            // pyroblack resolve_peer parity: fetch the peer directly with
            // access_hash 0 — the server resolves membership itself, and the
            // response carries the real access hash. Crucially these three
            // are bot-legal, unlike messages.GetDialogs which bots cannot
            // call at all (BOT_METHOD_INVALID).
            if id >= 0 {
                let users: Vec<types::User> = client
                    .invoke(
                        &functions::UsersGetUsers {
                            id: vec![types::InputUser::InputUser(types::ctor::InputUser {
                                user_id: id,
                                access_hash: 0,
                            })],
                        },
                        Duration::from_secs(15),
                    )
                    .await
                    .map_err(|_| ClientError::UnknownPeer(id))?;
                client.cache_users(&users);
                return client.input_peer(id).ok_or(ClientError::UnknownPeer(id));
            }
            let channel_id = if id < -1_000_000_000_000 {
                -id - 1_000_000_000_000
            } else {
                -id
            };
            let response: types::MessagesChats = if id < -1_000_000_000_000 {
                client
                    .invoke(
                        &functions::ChannelsGetChannels {
                            id: vec![types::InputChannel::InputChannel(types::ctor::InputChannel {
                                channel_id,
                                access_hash: 0,
                            })],
                        },
                        Duration::from_secs(15),
                    )
                    .await
                    .map_err(|_| ClientError::UnknownPeer(id))?
            } else {
                client
                    .invoke(
                        &functions::MessagesGetChats {
                            id: vec![-id],
                        },
                        Duration::from_secs(15),
                    )
                    .await
                    .map_err(|_| ClientError::UnknownPeer(id))?
            };
            match &response {
                types::MessagesChats::MessagesChats(value) => client.cache_chats(&value.chats),
                types::MessagesChats::MessagesChatsSlice(value) => client.cache_chats(&value.chats),
                _ => {}
            }
            client.input_peer(id).ok_or(ClientError::UnknownPeer(id))
        }
    }
}

pub async fn get_dialogs(
    client: Arc<Client>,
    limit: i32,
) -> Result<types::MessagesDialogs, ClientError> {
    let response: types::MessagesDialogs = client
        .invoke(
            &functions::MessagesGetDialogs {
                exclude_pinned: false,
                folder_id: None,
                offset_date: 0,
                offset_id: 0,
                offset_peer: Box::new(types::InputPeer::InputPeerEmpty(
                    types::ctor::InputPeerEmpty {},
                )),
                limit,
                hash: 0,
            },
            Duration::from_secs(20),
        )
        .await?;
    match &response {
        types::MessagesDialogs::MessagesDialogs(value) => {
            client.cache_chats(&value.chats);
            client.cache_users(&value.users);
        }
        types::MessagesDialogs::MessagesDialogsSlice(value) => {
            client.cache_chats(&value.chats);
            client.cache_users(&value.users);
        }
        types::MessagesDialogs::MessagesDialogsNotModified(_) => {}
    }
    Ok(response)
}

pub async fn import_contacts(
    client: Arc<Client>,
    contacts: Vec<types::InputContact>,
) -> Result<types::ContactsImportedContacts, ClientError> {
    client
        .invoke(
            &functions::ContactsImportContacts { contacts },
            Duration::from_secs(30),
        )
        .await
}

pub fn input_phone_contact(
    client_id: i64,
    phone: impl Into<String>,
    first_name: impl Into<String>,
    last_name: impl Into<String>,
) -> types::InputContact {
    types::InputContact::InputPhoneContact(types::ctor::InputPhoneContact {
        client_id,
        phone: phone.into(),
        first_name: first_name.into(),
        last_name: last_name.into(),
        note: None,
    })
}

pub async fn delete_contacts_by_phones(
    client: Arc<Client>,
    phones: Vec<String>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::ContactsDeleteByPhones { phones },
            Duration::from_secs(20),
        )
        .await
}

pub async fn block_peer_with_stories(
    client: Arc<Client>,
    peer: types::InputPeer,
    my_stories_from: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::ContactsBlock {
                my_stories_from,
                id: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn unblock_peer_with_stories(
    client: Arc<Client>,
    peer: types::InputPeer,
    my_stories_from: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::ContactsUnblock {
                my_stories_from,
                id: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_blocked(
    client: Arc<Client>,
    my_stories_from: bool,
    offset: i32,
    limit: i32,
) -> Result<types::ContactsBlocked, ClientError> {
    let blocked: types::ContactsBlocked = client
        .invoke(
            &functions::ContactsGetBlocked {
                my_stories_from,
                offset,
                limit,
            },
            Duration::from_secs(20),
        )
        .await?;
    match &blocked {
        types::ContactsBlocked::ContactsBlocked(value) => {
            client.cache_users(&value.users);
            client.cache_chats(&value.chats);
        }
        types::ContactsBlocked::ContactsBlockedSlice(value) => {
            client.cache_users(&value.users);
            client.cache_chats(&value.chats);
        }
    }
    Ok(blocked)
}

pub async fn add_existing_contact(
    client: Arc<Client>,
    user: types::InputUser,
    first_name: impl Into<String>,
    last_name: impl Into<String>,
    phone: impl Into<String>,
    add_phone_privacy_exception: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::ContactsAddContact {
                add_phone_privacy_exception,
                id: Box::new(user),
                first_name: first_name.into(),
                last_name: last_name.into(),
                phone: phone.into(),
                note: None,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn accept_contact(
    client: Arc<Client>,
    user: types::InputUser,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::ContactsAcceptContact { id: Box::new(user) },
            Duration::from_secs(20),
        )
        .await
}

pub async fn toggle_top_peers(client: Arc<Client>, enabled: bool) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::ContactsToggleTopPeers { enabled },
            Duration::from_secs(20),
        )
        .await
}
