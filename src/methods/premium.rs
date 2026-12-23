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

pub async fn get_boosts_list(
    client: Arc<Client>,
    peer: types::InputPeer,
    offset: impl Into<String>,
    limit: i32,
    gifts: bool,
) -> Result<types::PremiumBoostsList, ClientError> {
    client
        .invoke(
            &functions::PremiumGetBoostsList {
                gifts,
                peer: Box::new(peer),
                offset: offset.into(),
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_my_boosts(client: Arc<Client>) -> Result<types::PremiumMyBoosts, ClientError> {
    client
        .invoke(&functions::PremiumGetMyBoosts {}, Duration::from_secs(20))
        .await
}

pub async fn apply_boost(
    client: Arc<Client>,
    peer: types::InputPeer,
    slots: Option<Vec<i32>>,
) -> Result<types::PremiumMyBoosts, ClientError> {
    client
        .invoke(
            &functions::PremiumApplyBoost {
                slots,
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_boosts_status(
    client: Arc<Client>,
    peer: types::InputPeer,
) -> Result<types::PremiumBoostsStatus, ClientError> {
    client
        .invoke(
            &functions::PremiumGetBoostsStatus {
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_user_boosts(
    client: Arc<Client>,
    peer: types::InputPeer,
    user: types::InputUser,
) -> Result<types::PremiumBoostsList, ClientError> {
    client
        .invoke(
            &functions::PremiumGetUserBoosts {
                peer: Box::new(peer),
                user_id: Box::new(user),
            },
            Duration::from_secs(20),
        )
        .await
}
