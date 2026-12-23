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
use crate::tl::primitives::TlBytes;
use std::sync::Arc;
use std::time::Duration;

#[allow(clippy::too_many_arguments)]
pub async fn send_ephemeral_message(
    client: Arc<Client>,
    receiver: types::InputUser,
    message: impl Into<String>,
    random_id: i64,
    peer: Option<types::InputPeer>,
    query_id: Option<i64>,
    entities: Option<Vec<types::MessageEntity>>,
    media: Option<types::InputMedia>,
    reply_markup: Option<types::ReplyMarkup>,
    reply_to: Option<types::InputReplyTo>,
    invert_media: bool,
    welcome: bool,
    noforwards: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::EphemeralSendMessage {
                invert_media,
                welcome,
                anchor: false,
                noforwards,
                peer: peer.map(Box::new),
                receiver_id: Box::new(receiver),
                query_id,
                message: message.into(),
                entities,
                media: media.map(Box::new),
                reply_markup: reply_markup.map(Box::new),
                rich_message: None,
                random_id,
                reply_to: reply_to.map(Box::new),
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn delete_ephemeral_message(
    client: Arc<Client>,
    receiver: types::InputUser,
    message_id: i32,
    peer: Option<types::InputPeer>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::EphemeralDeleteMessage {
                peer: peer.map(Box::new),
                receiver_id: Box::new(receiver),
                id: message_id,
            },
            Duration::from_secs(20),
        )
        .await
}

#[allow(clippy::too_many_arguments)]
pub async fn edit_ephemeral_message(
    client: Arc<Client>,
    receiver: types::InputUser,
    message_id: i32,
    message: Option<String>,
    entities: Option<Vec<types::MessageEntity>>,
    media: Option<types::InputMedia>,
    reply_markup: Option<types::ReplyMarkup>,
    peer: Option<types::InputPeer>,
    invert_media: bool,
    welcome: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::EphemeralEditMessage {
                invert_media,
                welcome,
                peer: peer.map(Box::new),
                receiver_id: Box::new(receiver),
                id: message_id,
                message,
                media: media.map(Box::new),
                entities,
                reply_markup: reply_markup.map(Box::new),
                rich_message: None,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_ephemeral_callback_answer(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    data: Option<Vec<u8>>,
) -> Result<types::MessagesBotCallbackAnswer, ClientError> {
    client
        .invoke(
            &functions::EphemeralGetCallbackAnswer {
                peer: Box::new(peer),
                id: message_id,
                data: data.map(TlBytes),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn report_ephemeral_message(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    option: Vec<u8>,
    message: impl Into<String>,
) -> Result<types::ReportResult, ClientError> {
    client
        .invoke(
            &functions::EphemeralReportMessage {
                peer: Box::new(peer),
                id: message_id,
                option: TlBytes(option),
                message: message.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_welcome_messages(
    client: Arc<Client>,
    peer: types::InputPeer,
    hash: i64,
) -> Result<types::EphemeralWelcomeMessages, ClientError> {
    client
        .invoke(
            &functions::EphemeralGetWelcomeMessages {
                peer: Box::new(peer),
                hash,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_welcome_message(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::EphemeralDeleteWelcomeMessage {
                peer: Box::new(peer),
                id: message_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_all_welcome_messages(
    client: Arc<Client>,
    peer: types::InputPeer,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::EphemeralDeleteAllWelcomeMessages {
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}
