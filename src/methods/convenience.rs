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
use crate::{channels, contacts, messages};
use crate::tl::generated::types;
use std::sync::Arc;

impl Client {
    pub async fn resolve_peer_ref(
        self: &Arc<Self>,
        peer: impl Into<contacts::PeerRef>,
    ) -> Result<types::InputPeer, ClientError> {
        contacts::resolve_peer(self.clone(), peer).await
    }

    pub async fn send_message_to(
        self: &Arc<Self>,
        peer: types::InputPeer,
        text: String,
    ) -> Result<i32, ClientError> {
        messages::send_text(self.clone(), peer, text)
            .await?
            .ok_or(ClientError::UnexpectedResponse)
    }

    pub async fn edit_message_text(
        self: &Arc<Self>,
        peer: types::InputPeer,
        message_id: i32,
        text: String,
    ) -> Result<(), ClientError> {
        messages::edit_text(self.clone(), peer, message_id, text).await
    }

    pub async fn delete_message_ids(
        self: &Arc<Self>,
        ids: Vec<i32>,
        revoke: bool,
    ) -> Result<(), ClientError> {
        messages::delete_messages(self.clone(), ids, revoke).await
    }

    pub async fn get_chat_history(
        self: &Arc<Self>,
        peer: types::InputPeer,
        offset_id: i32,
        limit: i32,
    ) -> Result<Vec<types::Message>, ClientError> {
        messages::get_history(self.clone(), peer, offset_id, limit).await
    }

    pub async fn mark_messages_read(
        self: &Arc<Self>,
        peer: types::InputPeer,
        max_id: i32,
    ) -> Result<bool, ClientError> {
        messages::mark_read(self.clone(), peer, max_id).await
    }

    pub async fn send_message_reaction(
        self: &Arc<Self>,
        peer: types::InputPeer,
        message_id: i32,
        emoticons: Vec<String>,
        big: bool,
    ) -> Result<(), ClientError> {
        messages::send_reaction(self.clone(), peer, message_id, emoticons, big).await
    }

    pub async fn send_action(
        self: &Arc<Self>,
        peer: types::InputPeer,
        action: types::SendMessageAction,
        top_message_id: Option<i32>,
    ) -> Result<bool, ClientError> {
        messages::send_chat_action(self.clone(), peer, action, top_message_id).await
    }

    pub async fn join(self: &Arc<Self>, channel: types::InputChannel) -> Result<(), ClientError> {
        channels::join_channel(self.clone(), channel).await
    }

    pub async fn leave(self: &Arc<Self>, channel: types::InputChannel) -> Result<(), ClientError> {
        channels::leave_channel(self.clone(), channel).await
    }

    pub async fn me(self: &Arc<Self>) -> Result<types::User, ClientError> {
        contacts::get_me(self.clone()).await
    }
}
