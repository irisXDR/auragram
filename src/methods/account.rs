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

pub async fn get_active_sessions(
    client: Arc<Client>,
) -> Result<Vec<types::Authorization>, ClientError> {
    let response: types::AccountAuthorizations = client
        .invoke(
            &functions::AccountGetAuthorizations {},
            Duration::from_secs(15),
        )
        .await?;
    match response {
        types::AccountAuthorizations::AccountAuthorizations(value) => Ok(value.authorizations),
    }
}

pub async fn terminate_session(client: Arc<Client>, hash: i64) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountResetAuthorization { hash },
            Duration::from_secs(15),
        )
        .await
}

pub async fn terminate_all_other_sessions(client: Arc<Client>) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AuthResetAuthorizations {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn log_out(client: Arc<Client>) -> Result<bool, ClientError> {
    let response: types::AuthLoggedOut = client
        .invoke(&functions::AuthLogOut {}, Duration::from_secs(20))
        .await?;
    Ok(matches!(response, types::AuthLoggedOut::AuthLoggedOut(_)))
}

pub async fn update_profile(
    client: Arc<Client>,
    first_name: Option<String>,
    last_name: Option<String>,
    about: Option<String>,
) -> Result<types::User, ClientError> {
    client
        .invoke(
            &functions::AccountUpdateProfile {
                first_name,
                last_name,
                about,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn check_username(client: Arc<Client>, username: String) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountCheckUsername { username },
            Duration::from_secs(10),
        )
        .await
}

pub async fn update_username(
    client: Arc<Client>,
    username: String,
) -> Result<types::User, ClientError> {
    client
        .invoke(
            &functions::AccountUpdateUsername { username },
            Duration::from_secs(15),
        )
        .await
}

pub async fn get_privacy(
    client: Arc<Client>,
    key: types::InputPrivacyKey,
) -> Result<types::AccountPrivacyRules, ClientError> {
    client
        .invoke(
            &functions::AccountGetPrivacy { key: Box::new(key) },
            Duration::from_secs(15),
        )
        .await
}

pub async fn set_privacy(
    client: Arc<Client>,
    key: types::InputPrivacyKey,
    rules: Vec<types::InputPrivacyRule>,
) -> Result<types::AccountPrivacyRules, ClientError> {
    client
        .invoke(
            &functions::AccountSetPrivacy {
                key: Box::new(key),
                rules,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn update_status(client: Arc<Client>, offline: bool) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountUpdateStatus { offline },
            Duration::from_secs(10),
        )
        .await
}

pub async fn get_account_ttl(client: Arc<Client>) -> Result<types::AccountDaysTTL, ClientError> {
    client
        .invoke(&functions::AccountGetAccountTTL {}, Duration::from_secs(15))
        .await
}

pub async fn set_account_ttl(
    client: Arc<Client>,
    ttl: types::AccountDaysTTL,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountSetAccountTTL { ttl: Box::new(ttl) },
            Duration::from_secs(15),
        )
        .await
}

pub async fn set_inactive_session_ttl(
    client: Arc<Client>,
    authorization_ttl_days: i32,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountSetAuthorizationTTL {
                authorization_ttl_days,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn get_global_privacy_settings(
    client: Arc<Client>,
) -> Result<types::GlobalPrivacySettings, ClientError> {
    client
        .invoke(
            &functions::AccountGetGlobalPrivacySettings {},
            Duration::from_secs(15),
        )
        .await
}

pub async fn set_global_privacy_settings(
    client: Arc<Client>,
    settings: types::GlobalPrivacySettings,
) -> Result<types::GlobalPrivacySettings, ClientError> {
    client
        .invoke(
            &functions::AccountSetGlobalPrivacySettings {
                settings: Box::new(settings),
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn accept_terms_of_service(
    client: Arc<Client>,
    id: types::DataJSON,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::HelpAcceptTermsOfService { id: Box::new(id) },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_account(
    client: Arc<Client>,
    reason: impl Into<String>,
    password: Option<types::InputCheckPasswordSRP>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountDeleteAccount {
                reason: reason.into(),
                password: password.map(Box::new),
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn send_change_phone_code(
    client: Arc<Client>,
    phone_number: impl Into<String>,
    settings: types::CodeSettings,
) -> Result<types::AuthSentCode, ClientError> {
    client
        .invoke(
            &functions::AccountSendChangePhoneCode {
                phone_number: phone_number.into(),
                settings: Box::new(settings),
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn change_phone_number(
    client: Arc<Client>,
    phone_number: impl Into<String>,
    phone_code_hash: impl Into<String>,
    phone_code: impl Into<String>,
) -> Result<types::User, ClientError> {
    client
        .invoke(
            &functions::AccountChangePhone {
                phone_number: phone_number.into(),
                phone_code_hash: phone_code_hash.into(),
                phone_code: phone_code.into(),
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn update_password_settings(
    client: Arc<Client>,
    password: types::InputCheckPasswordSRP,
    new_settings: types::AccountPasswordInputSettings,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountUpdatePasswordSettings {
                password: Box::new(password),
                new_settings: Box::new(new_settings),
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn change_authorization_settings(
    client: Arc<Client>,
    hash: i64,
    encrypted_requests_disabled: Option<bool>,
    call_requests_disabled: Option<bool>,
    confirmed: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountChangeAuthorizationSettings {
                confirmed,
                hash,
                encrypted_requests_disabled,
                call_requests_disabled,
            },
            Duration::from_secs(20),
        )
        .await
}
