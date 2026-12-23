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
use super::chat::peer_numeric_id;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaKind {
    Photo,
    Document,
    Geo,
    Contact,
    Poll,
    Dice,
    Venue,
    WebPage,
    Story,
    Other,
}

#[derive(Clone, Debug)]
pub struct MessageInfo {
    pub id: i32,
    pub chat_id: i64,
    pub from_id: Option<i64>,
    pub date: i32,
    pub text: String,
    pub outgoing: bool,
    pub post: bool,
    pub pinned: bool,
    pub edit_date: Option<i32>,
    pub views: Option<i32>,
    pub forwards: Option<i32>,
    pub grouped_id: Option<i64>,
    pub media_kind: Option<MediaKind>,
    pub entities: Vec<types::MessageEntity>,
}

pub fn media_kind(media: &types::MessageMedia) -> MediaKind {
    match media {
        types::MessageMedia::MessageMediaPhoto(_) => MediaKind::Photo,
        types::MessageMedia::MessageMediaDocument(_) => MediaKind::Document,
        types::MessageMedia::MessageMediaGeo(_) | types::MessageMedia::MessageMediaGeoLive(_) => {
            MediaKind::Geo
        }
        types::MessageMedia::MessageMediaContact(_) => MediaKind::Contact,
        types::MessageMedia::MessageMediaPoll(_) => MediaKind::Poll,
        types::MessageMedia::MessageMediaDice(_) => MediaKind::Dice,
        types::MessageMedia::MessageMediaVenue(_) => MediaKind::Venue,
        types::MessageMedia::MessageMediaWebPage(_) => MediaKind::WebPage,
        types::MessageMedia::MessageMediaStory(_) => MediaKind::Story,
        _ => MediaKind::Other,
    }
}

impl From<&types::ctor::Message> for MessageInfo {
    fn from(value: &types::ctor::Message) -> Self {
        Self {
            id: value.id,
            chat_id: peer_numeric_id(&value.peer_id),
            from_id: value.from_id.as_deref().map(peer_numeric_id),
            date: value.date,
            text: value.message.clone(),
            outgoing: value.out,
            post: value.post,
            pinned: value.pinned,
            edit_date: value.edit_date,
            views: value.views,
            forwards: value.forwards,
            grouped_id: value.grouped_id,
            media_kind: value.media.as_deref().map(media_kind),
            entities: value.entities.clone().unwrap_or_default(),
        }
    }
}

impl TryFrom<&types::Message> for MessageInfo {
    type Error = ();

    fn try_from(value: &types::Message) -> Result<Self, Self::Error> {
        match value {
            types::Message::Message(value) => Ok(MessageInfo::from(value)),
            types::Message::MessageEmpty(_) | types::Message::MessageService(_) => Err(()),
        }
    }
}
