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
use super::history::{get_history, get_messages};

pub fn extract_message_id(updates: &types::Updates) -> Option<i32> {
    match updates {
        types::Updates::Updates(value) => extract_from_updates(&value.updates),
        types::Updates::UpdatesCombined(value) => extract_from_updates(&value.updates),
        types::Updates::UpdateShortSentMessage(value) => Some(value.id),
        types::Updates::UpdateShortMessage(value) => Some(value.id),
        types::Updates::UpdateShortChatMessage(value) => Some(value.id),
        _ => None,
    }
}

fn extract_from_updates(updates: &[types::Update]) -> Option<i32> {
    updates.iter().find_map(|update| match update {
        types::Update::UpdateNewMessage(value) => match value.message.as_ref() {
            types::Message::Message(message) => Some(message.id),
            types::Message::MessageEmpty(_) | types::Message::MessageService(_) => None,
        },
        types::Update::UpdateNewChannelMessage(value) => match value.message.as_ref() {
            types::Message::Message(message) => Some(message.id),
            types::Message::MessageEmpty(_) | types::Message::MessageService(_) => None,
        },
        _ => None,
    })
}

/// Copy messages using Telegram's forwardMessages copy semantics. With
/// `drop_author=true` and captions retained, this matches Pyroblack's
/// `Message.copy()` behavior for media messages without reuploading content.
pub async fn copy_messages(
    client: Arc<Client>,
    from_peer: types::InputPeer,
    to_peer: types::InputPeer,
    ids: Vec<i32>,
) -> Result<Vec<i32>, ClientError> {
    let random_ids = (0..ids.len()).map(|_| rand::random()).collect();
    let response: types::Updates = client
        .invoke(
            &functions::MessagesForwardMessages {
                silent: false,
                background: false,
                with_my_score: false,
                drop_author: true,
                drop_media_captions: false,
                noforwards: false,
                allow_paid_floodskip: false,
                from_ephemeral: false,
                from_peer: Box::new(from_peer),
                id: ids,
                random_id: random_ids,
                to_peer: Box::new(to_peer),
                top_msg_id: None,
                reply_to: None,
                schedule_date: None,
                schedule_repeat_period: None,
                send_as: None,
                quick_reply_shortcut: None,
                effect: None,
                video_timestamp: None,
                allow_paid_stars: None,
                suggested_post: None,
            },
            Duration::from_secs(30),
        )
        .await?;
    Ok(extract_message_ids(&response))
}

pub fn extract_message_ids(updates: &types::Updates) -> Vec<i32> {
    let updates_slice = match updates {
        types::Updates::Updates(value) => &value.updates,
        types::Updates::UpdatesCombined(value) => &value.updates,
        _ => return extract_message_id(updates).into_iter().collect(),
    };
    updates_slice
        .iter()
        .filter_map(|update| match update {
            types::Update::UpdateNewMessage(value) => match value.message.as_ref() {
                types::Message::Message(message) => Some(message.id),
                _ => None,
            },
            types::Update::UpdateNewChannelMessage(value) => match value.message.as_ref() {
                types::Message::Message(message) => Some(message.id),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// Forward messages while preserving author attribution, matching the
/// high-level forward operation exposed by Pyroblack.
pub async fn forward_messages(
    client: Arc<Client>,
    from_peer: types::InputPeer,
    to_peer: types::InputPeer,
    ids: Vec<i32>,
) -> Result<Vec<i32>, ClientError> {
    forward_messages_internal(client, from_peer, to_peer, ids, false, false).await
}

/// Shared forward/copy implementation. `drop_author=true` is Telegram's copy
/// operation; `false` is a normal forward.
pub async fn forward_messages_internal(
    client: Arc<Client>,
    from_peer: types::InputPeer,
    to_peer: types::InputPeer,
    ids: Vec<i32>,
    drop_author: bool,
    drop_media_captions: bool,
) -> Result<Vec<i32>, ClientError> {
    let random_ids = (0..ids.len()).map(|_| rand::random()).collect();
    let response: types::Updates = client
        .invoke(
            &functions::MessagesForwardMessages {
                silent: false,
                background: false,
                with_my_score: false,
                drop_author,
                drop_media_captions,
                noforwards: false,
                allow_paid_floodskip: false,
                from_ephemeral: false,
                from_peer: Box::new(from_peer),
                id: ids,
                random_id: random_ids,
                to_peer: Box::new(to_peer),
                top_msg_id: None,
                reply_to: None,
                schedule_date: None,
                schedule_repeat_period: None,
                send_as: None,
                quick_reply_shortcut: None,
                effect: None,
                video_timestamp: None,
                allow_paid_stars: None,
                suggested_post: None,
            },
            Duration::from_secs(30),
        )
        .await?;
    Ok(extract_message_ids(&response))
}

/// Copy a complete media group by passing any one of its message ids, matching
/// Pyroblack's `copy_media_group`. Telegram groups album messages through
/// `grouped_id`; all sibling ids are copied together so the album structure is
/// preserved at the destination.
pub async fn copy_media_group(
    client: Arc<Client>,
    from_peer: types::InputPeer,
    to_peer: types::InputPeer,
    message_id: i32,
) -> Result<Vec<i32>, ClientError> {
    let anchor = get_messages(client.clone(), vec![message_id]).await?;
    let grouped_id = anchor.iter().find_map(|message| match message {
        types::Message::Message(value) => value.grouped_id,
        _ => None,
    });
    let Some(grouped_id) = grouped_id else {
        return copy_messages(client, from_peer, to_peer, vec![message_id]).await;
    };

    // Albums never exceed ten contiguous messages, so one window centered on
    // the anchor always contains every sibling.
    let mut ids = vec![message_id];
    let history = get_history(client.clone(), from_peer.clone(), message_id + 10, 20).await?;
    for message in history {
        if let types::Message::Message(value) = message {
            if value.grouped_id == Some(grouped_id) && !ids.contains(&value.id) {
                ids.push(value.id);
            }
        }
    }
    ids.sort_unstable();
    copy_messages(client, from_peer, to_peer, ids).await
}
