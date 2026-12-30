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

//! Update handler context and callback types.

use crate::client::Client;
use crate::model::MessageInfo;
use crate::tl::generated::types;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub type BoxedHandlerFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
pub type UpdateHandler = Arc<dyn Fn(UpdateContext) -> BoxedHandlerFuture + Send + Sync>;

/// Controls which ordered handlers see the current update.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum HandlerPropagation {
    /// Skip the remaining handlers in this group and proceed to the next group.
    #[default]
    NextGroup,
    /// Try the next handler in the current group, if any.
    Continue,
    /// Skip the remaining ordered handlers for this update.
    Stop,
}

pub(crate) type GroupedHandlerFuture = Pin<Box<dyn Future<Output = HandlerPropagation> + Send>>;
pub(crate) type GroupedUpdateHandler =
    Arc<dyn Fn(UpdateContext) -> GroupedHandlerFuture + Send + Sync>;

#[derive(Clone)]
pub struct UpdateContext {
    pub client: Arc<Client>,
    /// The update, shared by every handler and listener that receives it.
    /// Cloning a context copies this pointer, not the update. It dereferences
    /// to [`types::Update`]; write `&*ctx.update` to match on the variants.
    pub update: Arc<types::Update>,
}

pub(crate) fn update_message(update: &types::Update) -> Option<&types::ctor::Message> {
    let message = match update {
        types::Update::UpdateNewMessage(update) => &update.message,
        types::Update::UpdateNewChannelMessage(update) => &update.message,
        types::Update::UpdateEditMessage(update) => &update.message,
        types::Update::UpdateEditChannelMessage(update) => &update.message,
        types::Update::UpdateNewScheduledMessage(update) => &update.message,
        types::Update::UpdateBotNewBusinessMessage(update) => &update.message,
        types::Update::UpdateBotEditBusinessMessage(update) => &update.message,
        _ => return None,
    };
    match message.as_ref() {
        types::Message::Message(message) => Some(message),
        _ => None,
    }
}

/// The signed chat id an update belongs to, for the updates that are ordered
/// per chat: new and edited messages of every kind, and channel deletions.
/// Other updates do not name one chat and return `None`.
pub(crate) fn update_chat_id(update: &types::Update) -> Option<i64> {
    let message = match update {
        types::Update::UpdateNewMessage(update) => &update.message,
        types::Update::UpdateNewChannelMessage(update) => &update.message,
        types::Update::UpdateEditMessage(update) => &update.message,
        types::Update::UpdateEditChannelMessage(update) => &update.message,
        types::Update::UpdateNewScheduledMessage(update) => &update.message,
        types::Update::UpdateBotNewBusinessMessage(update) => &update.message,
        types::Update::UpdateBotEditBusinessMessage(update) => &update.message,
        types::Update::UpdateDeleteChannelMessages(update) => {
            return Some(crate::model::signed_channel_id(update.channel_id));
        }
        _ => return None,
    };
    let peer = match message.as_ref() {
        types::Message::Message(message) => Some(message.peer_id.as_ref()),
        types::Message::MessageService(message) => Some(message.peer_id.as_ref()),
        types::Message::MessageEmpty(message) => message.peer_id.as_deref(),
    };
    peer.map(crate::model::peer_numeric_id)
}

impl UpdateContext {
    pub fn message_info(&self) -> Option<MessageInfo> {
        self.message().map(MessageInfo::from)
    }

    pub fn message(&self) -> Option<&types::ctor::Message> {
        update_message(&self.update)
    }
}
