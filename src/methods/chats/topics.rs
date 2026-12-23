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
use crate::tl::generated::{functions, types};
use std::sync::Arc;
use std::time::Duration;

pub async fn create_forum_topic(
    client: Arc<Client>,
    peer: types::InputPeer,
    title: String,
    icon_color: Option<i32>,
    icon_emoji_id: Option<i64>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesCreateForumTopic {
                title_missing: false,
                peer: Box::new(peer),
                title,
                icon_color,
                icon_emoji_id,
                random_id: rand::random(),
                send_as: None,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn edit_forum_topic(
    client: Arc<Client>,
    peer: types::InputPeer,
    topic_id: i32,
    title: Option<String>,
    icon_emoji_id: Option<i64>,
    closed: Option<bool>,
    hidden: Option<bool>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesEditForumTopic {
                peer: Box::new(peer),
                topic_id,
                title,
                icon_emoji_id,
                closed,
                hidden,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_forum_topic(
    client: Arc<Client>,
    peer: types::InputPeer,
    topic_id: i32,
) -> Result<types::MessagesAffectedHistory, ClientError> {
    client
        .invoke(
            &functions::MessagesDeleteTopicHistory {
                peer: Box::new(peer),
                top_msg_id: topic_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_forum_topics(
    client: Arc<Client>,
    peer: types::InputPeer,
    query: Option<String>,
    offset_topic: i32,
    limit: i32,
) -> Result<types::MessagesForumTopics, ClientError> {
    client
        .invoke(
            &functions::MessagesGetForumTopics {
                peer: Box::new(peer),
                q: query,
                icon_emoji_id: None,
                closed: None,
                offset_date: 0,
                offset_id: 0,
                offset_topic,
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn close_forum_topic(
    client: Arc<Client>,
    peer: types::InputPeer,
    topic_id: i32,
) -> Result<types::Updates, ClientError> {
    edit_forum_topic(client, peer, topic_id, None, None, Some(true), None).await
}

pub async fn reopen_forum_topic(
    client: Arc<Client>,
    peer: types::InputPeer,
    topic_id: i32,
) -> Result<types::Updates, ClientError> {
    edit_forum_topic(client, peer, topic_id, None, None, Some(false), None).await
}

pub async fn hide_forum_topic(
    client: Arc<Client>,
    peer: types::InputPeer,
    topic_id: i32,
) -> Result<types::Updates, ClientError> {
    edit_forum_topic(client, peer, topic_id, None, None, None, Some(true)).await
}

pub async fn unhide_forum_topic(
    client: Arc<Client>,
    peer: types::InputPeer,
    topic_id: i32,
) -> Result<types::Updates, ClientError> {
    edit_forum_topic(client, peer, topic_id, None, None, None, Some(false)).await
}

pub async fn set_forum_topic_pinned(
    client: Arc<Client>,
    peer: types::InputPeer,
    topic_id: i32,
    pinned: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesUpdatePinnedForumTopic {
                peer: Box::new(peer),
                topic_id,
                pinned,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn pin_forum_topic(
    client: Arc<Client>,
    peer: types::InputPeer,
    topic_id: i32,
) -> Result<types::Updates, ClientError> {
    set_forum_topic_pinned(client, peer, topic_id, true).await
}

pub async fn unpin_forum_topic(
    client: Arc<Client>,
    peer: types::InputPeer,
    topic_id: i32,
) -> Result<types::Updates, ClientError> {
    set_forum_topic_pinned(client, peer, topic_id, false).await
}

pub async fn reorder_pinned_forum_topics(
    client: Arc<Client>,
    peer: types::InputPeer,
    order: Vec<i32>,
    force: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesReorderPinnedForumTopics {
                force,
                peer: Box::new(peer),
                order,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_forum_topics_by_id(
    client: Arc<Client>,
    peer: types::InputPeer,
    topics: Vec<i32>,
) -> Result<types::MessagesForumTopics, ClientError> {
    client
        .invoke(
            &functions::MessagesGetForumTopicsByID {
                peer: Box::new(peer),
                topics,
            },
            Duration::from_secs(20),
        )
        .await
}
