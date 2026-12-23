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

pub async fn update_notify_settings(
    client: Arc<Client>,
    peer: types::InputNotifyPeer,
    settings: types::InputPeerNotifySettings,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountUpdateNotifySettings {
                peer: Box::new(peer),
                settings: Box::new(settings),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_notify_settings(
    client: Arc<Client>,
    peer: types::InputNotifyPeer,
) -> Result<types::PeerNotifySettings, ClientError> {
    client
        .invoke(
            &functions::AccountGetNotifySettings {
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn reset_notify_settings(client: Arc<Client>) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountResetNotifySettings {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_web_authorizations(
    client: Arc<Client>,
) -> Result<types::AccountWebAuthorizations, ClientError> {
    client
        .invoke(
            &functions::AccountGetWebAuthorizations {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn reset_web_authorization(client: Arc<Client>, hash: i64) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountResetWebAuthorization { hash },
            Duration::from_secs(20),
        )
        .await
}

pub async fn reset_web_authorizations(client: Arc<Client>) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountResetWebAuthorizations {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn set_content_settings(
    client: Arc<Client>,
    sensitive_enabled: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountSetContentSettings { sensitive_enabled },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_content_settings(
    client: Arc<Client>,
) -> Result<types::AccountContentSettings, ClientError> {
    client
        .invoke(
            &functions::AccountGetContentSettings {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn register_device(
    client: Arc<Client>,
    token_type: i32,
    token: impl Into<String>,
    app_sandbox: bool,
    secret: Vec<u8>,
    other_uids: Vec<i64>,
    no_muted: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountRegisterDevice {
                no_muted,
                token_type,
                token: token.into(),
                app_sandbox,
                secret: crate::tl::primitives::TlBytes(secret),
                other_uids,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn unregister_device(
    client: Arc<Client>,
    token_type: i32,
    token: impl Into<String>,
    other_uids: Vec<i64>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountUnregisterDevice {
                token_type,
                token: token.into(),
                other_uids,
            },
            Duration::from_secs(20),
        )
        .await
}
