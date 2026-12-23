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

pub async fn get_quick_replies(
    client: Arc<Client>,
    hash: i64,
) -> Result<types::MessagesQuickReplies, ClientError> {
    client
        .invoke(
            &functions::MessagesGetQuickReplies { hash },
            Duration::from_secs(20),
        )
        .await
}

pub async fn reorder_quick_replies(
    client: Arc<Client>,
    order: Vec<i32>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesReorderQuickReplies { order },
            Duration::from_secs(20),
        )
        .await
}

pub async fn edit_quick_reply_shortcut(
    client: Arc<Client>,
    shortcut_id: i32,
    shortcut: impl Into<String>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesEditQuickReplyShortcut {
                shortcut_id,
                shortcut: shortcut.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_quick_reply_shortcut(
    client: Arc<Client>,
    shortcut_id: i32,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesDeleteQuickReplyShortcut { shortcut_id },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_quick_reply_messages(
    client: Arc<Client>,
    shortcut_id: i32,
    ids: Option<Vec<i32>>,
    hash: i64,
) -> Result<types::MessagesMessages, ClientError> {
    client
        .invoke(
            &functions::MessagesGetQuickReplyMessages {
                shortcut_id,
                id: ids,
                hash,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn send_quick_reply_messages(
    client: Arc<Client>,
    peer: types::InputPeer,
    shortcut_id: i32,
    ids: Vec<i32>,
    random_ids: Vec<i64>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesSendQuickReplyMessages {
                peer: Box::new(peer),
                shortcut_id,
                id: ids,
                random_id: random_ids,
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn delete_quick_reply_messages(
    client: Arc<Client>,
    shortcut_id: i32,
    ids: Vec<i32>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesDeleteQuickReplyMessages {
                shortcut_id,
                id: ids,
            },
            Duration::from_secs(20),
        )
        .await
}
