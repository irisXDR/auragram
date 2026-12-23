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

pub async fn get_broadcast_stats(
    client: Arc<Client>,
    channel: types::InputChannel,
    dark: bool,
) -> Result<types::StatsBroadcastStats, ClientError> {
    client
        .invoke(
            &functions::StatsGetBroadcastStats {
                dark,
                channel: Box::new(channel),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn load_async_graph(
    client: Arc<Client>,
    token: impl Into<String>,
    x: Option<i64>,
) -> Result<types::StatsGraph, ClientError> {
    client
        .invoke(
            &functions::StatsLoadAsyncGraph {
                token: token.into(),
                x,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_megagroup_stats(
    client: Arc<Client>,
    channel: types::InputChannel,
    dark: bool,
) -> Result<types::StatsMegagroupStats, ClientError> {
    client
        .invoke(
            &functions::StatsGetMegagroupStats {
                dark,
                channel: Box::new(channel),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_message_stats(
    client: Arc<Client>,
    channel: types::InputChannel,
    message_id: i32,
    dark: bool,
) -> Result<types::StatsMessageStats, ClientError> {
    client
        .invoke(
            &functions::StatsGetMessageStats {
                dark,
                channel: Box::new(channel),
                msg_id: message_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_story_stats(
    client: Arc<Client>,
    peer: types::InputPeer,
    story_id: i32,
    dark: bool,
) -> Result<types::StatsStoryStats, ClientError> {
    client
        .invoke(
            &functions::StatsGetStoryStats {
                dark,
                peer: Box::new(peer),
                id: story_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_message_public_forwards(
    client: Arc<Client>,
    channel: types::InputChannel,
    message_id: i32,
    offset: impl Into<String>,
    limit: i32,
) -> Result<types::StatsPublicForwards, ClientError> {
    client
        .invoke(
            &functions::StatsGetMessagePublicForwards {
                channel: Box::new(channel),
                msg_id: message_id,
                offset: offset.into(),
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_story_public_forwards(
    client: Arc<Client>,
    peer: types::InputPeer,
    story_id: i32,
    offset: impl Into<String>,
    limit: i32,
) -> Result<types::StatsPublicForwards, ClientError> {
    client
        .invoke(
            &functions::StatsGetStoryPublicForwards {
                peer: Box::new(peer),
                id: story_id,
                offset: offset.into(),
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_poll_stats(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    dark: bool,
) -> Result<types::StatsPollStats, ClientError> {
    client
        .invoke(
            &functions::StatsGetPollStats {
                dark,
                peer: Box::new(peer),
                msg_id: message_id,
            },
            Duration::from_secs(20),
        )
        .await
}
