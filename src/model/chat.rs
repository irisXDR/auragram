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

use crate::tl::generated::types;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChatKind {
    Private,
    Group,
    Supergroup,
    Channel,
    Community,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChatInfo {
    /// Pyrogram/Bot-API-style signed id: basic groups are negative and
    /// channels/supergroups use the -100 prefix form.
    pub id: i64,
    pub bare_id: i64,
    pub kind: ChatKind,
    pub title: String,
    pub username: Option<String>,
    pub participants_count: Option<i32>,
    pub is_creator: bool,
    pub is_verified: bool,
}

pub fn signed_channel_id(bare_id: i64) -> i64 {
    -1_000_000_000_000 - bare_id
}

pub fn peer_numeric_id(peer: &types::Peer) -> i64 {
    match peer {
        types::Peer::PeerUser(value) => value.user_id,
        types::Peer::PeerChat(value) => -value.chat_id,
        types::Peer::PeerChannel(value) => signed_channel_id(value.channel_id),
    }
}

impl From<&types::Chat> for ChatInfo {
    fn from(value: &types::Chat) -> Self {
        match value {
            types::Chat::Chat(chat) => Self {
                id: -chat.id,
                bare_id: chat.id,
                kind: ChatKind::Group,
                title: chat.title.clone(),
                username: None,
                participants_count: Some(chat.participants_count),
                is_creator: chat.creator,
                is_verified: false,
            },
            types::Chat::Channel(channel) => Self {
                id: signed_channel_id(channel.id),
                bare_id: channel.id,
                kind: if channel.broadcast {
                    ChatKind::Channel
                } else {
                    ChatKind::Supergroup
                },
                title: channel.title.clone(),
                username: channel.username.clone(),
                participants_count: channel.participants_count,
                is_creator: channel.creator,
                is_verified: channel.verified,
            },
            types::Chat::ChatEmpty(chat) => Self {
                id: -chat.id,
                bare_id: chat.id,
                kind: ChatKind::Group,
                title: String::new(),
                username: None,
                participants_count: None,
                is_creator: false,
                is_verified: false,
            },
            types::Chat::ChatForbidden(chat) => Self {
                id: -chat.id,
                bare_id: chat.id,
                kind: ChatKind::Group,
                title: chat.title.clone(),
                username: None,
                participants_count: None,
                is_creator: false,
                is_verified: false,
            },
            types::Chat::Community(community) => Self {
                id: signed_channel_id(community.id),
                bare_id: community.id,
                kind: ChatKind::Community,
                title: community.title.clone(),
                username: None,
                participants_count: None,
                is_creator: community.creator,
                is_verified: false,
            },
            types::Chat::CommunityForbidden(community) => Self {
                id: signed_channel_id(community.id),
                bare_id: community.id,
                kind: ChatKind::Community,
                title: community.title.clone(),
                username: None,
                participants_count: None,
                is_creator: false,
                is_verified: false,
            },
            types::Chat::ChannelForbidden(channel) => Self {
                id: signed_channel_id(channel.id),
                bare_id: channel.id,
                kind: ChatKind::Channel,
                title: channel.title.clone(),
                username: None,
                participants_count: None,
                is_creator: false,
                is_verified: false,
            },
        }
    }
}
