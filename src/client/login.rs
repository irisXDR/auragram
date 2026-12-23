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

use super::*;

pub struct PhoneLogin {
    client: Arc<Client>,
    api_id: i32,
    api_hash: String,
    phone_number: String,
    phone_code_hash: String,
}

impl PhoneLogin {
    pub async fn start(
        storage: Arc<Storage>,
        api_id: i32,
        api_hash: String,
        phone_number: String,
        dc_id: u8,
        params: ClientParams,
    ) -> Result<Self, ClientError> {
        let mut dc_id = dc_id;
        let mut last_error = None;
        for _ in 0..5 {
            match Self::start_once(
                storage.clone(),
                api_id,
                api_hash.clone(),
                phone_number.clone(),
                dc_id,
                params.clone(),
            )
            .await
            {
                Ok(login) => return Ok(login),
                Err(ClientError::Session(SessionError::Rpc { code: 303, message })) => {
                    if let Some(next_dc) = message
                        .strip_prefix("PHONE_MIGRATE_")
                        .and_then(|value| value.parse::<u8>().ok())
                    {
                        dc_id = next_dc;
                        continue;
                    }
                    last_error = Some(ClientError::Session(SessionError::Rpc {
                        code: 303,
                        message,
                    }));
                    break;
                }
                Err(err) => {
                    last_error = Some(err);
                    break;
                }
            }
        }
        Err(last_error.unwrap_or(ClientError::UnexpectedResponse))
    }

    async fn start_once(
        storage: Arc<Storage>,
        api_id: i32,
        api_hash: String,
        phone_number: String,
        dc_id: u8,
        params: ClientParams,
    ) -> Result<Self, ClientError> {
        let endpoint = production_dc(dc_id, false).ok_or(ClientError::UnknownDc(dc_id))?;
        let key = new_auth_key(endpoint.0, endpoint.1, params.proxy.as_ref()).await?;
        let stored_key = key.key;
        let session = reliable_connect(endpoint.0, endpoint.1, key, params.proxy.as_ref()).await?;
        let bootstrap = StoredSession {
            dc_id,
            api_id: Some(api_id as u32),
            test_mode: false,
            auth_key: stored_key,
            user_id: 0,
            is_bot: false,
        };
        let client = Arc::new(Client::with_primary(storage, bootstrap, params, session));
        client.initialize_session(&client.primary).await?;
        let sent: types::AuthSentCode = client
            .primary
            .invoke(
                &functions::AuthSendCode {
                    phone_number: phone_number.clone(),
                    api_id,
                    api_hash: api_hash.clone(),
                    settings: Box::new(types::CodeSettings::CodeSettings(
                        types::ctor::CodeSettings {
                            allow_flashcall: false,
                            current_number: false,
                            allow_app_hash: false,
                            allow_missed_call: false,
                            allow_firebase: false,
                            unknown_number: false,
                            logout_tokens: None,
                            token: None,
                            app_sandbox: None,
                        },
                    )),
                },
                Duration::from_secs(20),
            )
            .await?;
        let phone_code_hash = match sent {
            types::AuthSentCode::AuthSentCode(value) => value.phone_code_hash,
            types::AuthSentCode::AuthSentCodeSuccess(_) => String::new(),
            types::AuthSentCode::AuthSentCodePaymentRequired(_) => {
                return Err(ClientError::UnexpectedResponse);
            }
        };
        Ok(Self {
            client,
            api_id,
            api_hash,
            phone_number,
            phone_code_hash,
        })
    }

    pub fn phone_code_hash(&self) -> &str {
        &self.phone_code_hash
    }

    /// The underlying unauthorized client the login is running on — needed to
    /// invoke RPCs mid-flow (password state fetch, resend) and for retrying a
    /// wrong code on the same auth session without re-sending it.
    pub fn client(&self) -> &Arc<Client> {
        &self.client
    }

    pub async fn sign_in(self, phone_code: &str) -> Result<Arc<Client>, ClientError> {
        let authorization = self.invoke_sign_in(phone_code).await?;
        self.finish_authorization(authorization).await
    }

    /// Complete phone-code login and, when Telegram asks for it, SRP 2FA.
    pub async fn sign_in_with_password(
        self,
        phone_code: &str,
        password: &str,
    ) -> Result<Arc<Client>, ClientError> {
        match self.invoke_sign_in(phone_code).await {
            Ok(authorization) => self.finish_authorization(authorization).await,
            Err(ClientError::Session(SessionError::Rpc {
                code: 400,
                ref message,
            })) if message == "SESSION_PASSWORD_NEEDED" => {
                let password_state: types::AccountPassword = self
                    .client
                    .primary
                    .invoke(&functions::AccountGetPassword {}, Duration::from_secs(20))
                    .await?;
                let types::AccountPassword::AccountPassword(password_state) = password_state;
                let check = crate::password::compute_password_check(&password_state, password)
                    .map_err(|_| ClientError::UnexpectedResponse)?;
                let authorization: types::AuthAuthorization = self
                    .client
                    .primary
                    .invoke(
                        &functions::AuthCheckPassword {
                            password: Box::new(check),
                        },
                        Duration::from_secs(20),
                    )
                    .await?;
                self.finish_authorization(authorization).await
            }
            Err(err) => Err(err),
        }
    }

    pub async fn resend_code(&mut self) -> Result<(), ClientError> {
        let sent: types::AuthSentCode = self
            .client
            .primary
            .invoke(
                &functions::AuthResendCode {
                    phone_number: self.phone_number.clone(),
                    phone_code_hash: self.phone_code_hash.clone(),
                    reason: None,
                },
                Duration::from_secs(20),
            )
            .await?;
        match sent {
            types::AuthSentCode::AuthSentCode(value) => {
                self.phone_code_hash = value.phone_code_hash;
                Ok(())
            }
            types::AuthSentCode::AuthSentCodeSuccess(_) => Ok(()),
            types::AuthSentCode::AuthSentCodePaymentRequired(_) => {
                Err(ClientError::UnexpectedResponse)
            }
        }
    }

    pub async fn cancel_code(&self) -> Result<bool, ClientError> {
        Ok(self
            .client
            .primary
            .invoke(
                &functions::AuthCancelCode {
                    phone_number: self.phone_number.clone(),
                    phone_code_hash: self.phone_code_hash.clone(),
                },
                Duration::from_secs(20),
            )
            .await?)
    }

    pub async fn sign_up(
        self,
        first_name: String,
        last_name: String,
    ) -> Result<Arc<Client>, ClientError> {
        let authorization: types::AuthAuthorization = self
            .client
            .primary
            .invoke(
                &functions::AuthSignUp {
                    no_joined_notifications: false,
                    phone_number: self.phone_number.clone(),
                    phone_code_hash: self.phone_code_hash.clone(),
                    first_name,
                    last_name,
                },
                Duration::from_secs(20),
            )
            .await?;
        self.finish_authorization(authorization).await
    }

    pub async fn invoke_sign_in(
        &self,
        phone_code: &str,
    ) -> Result<types::AuthAuthorization, ClientError> {
        Ok(self
            .client
            .primary
            .invoke(
                &functions::AuthSignIn {
                    phone_number: self.phone_number.clone(),
                    phone_code_hash: self.phone_code_hash.clone(),
                    phone_code: Some(phone_code.to_string()),
                    email_verification: None,
                },
                Duration::from_secs(20),
            )
            .await?)
    }

    pub async fn finish_authorization(
        self,
        authorization: types::AuthAuthorization,
    ) -> Result<Arc<Client>, ClientError> {
        let user_id = match authorization {
            types::AuthAuthorization::AuthAuthorization(value) => match *value.user {
                types::User::User(user) => user.id as u64,
                types::User::UserEmpty(_) => return Err(ClientError::UnexpectedResponse),
            },
            types::AuthAuthorization::AuthAuthorizationSignUpRequired(_) => {
                return Err(ClientError::UnexpectedResponse);
            }
        };
        let stored = StoredSession {
            user_id,
            ..self.client.stored.clone()
        };
        let client = Arc::new(Client::with_primary(
            self.client.storage.clone(),
            stored,
            self.client.params.clone(),
            self.client.primary.clone(),
        ));
        client.initialize_session(&client.primary).await?;
        client.storage.save_session(client.stored())?;
        Ok(client)
    }

    pub fn api_id(&self) -> i32 {
        self.api_id
    }

    pub fn api_hash(&self) -> &str {
        &self.api_hash
    }
}

impl PhoneLogin {
    /// Connect to a DC with a fresh auth key, no login performed — the base
    /// for passkey assertions, QR login and other alternate auth flows.
    pub async fn connect_unauthorized(
        storage: Arc<Storage>,
        api_id: i32,
        dc_id: u8,
        params: ClientParams,
    ) -> Result<Arc<Client>, ClientError> {
        unauthorized_client(storage, api_id, dc_id, params).await
    }

    /// Finish ANY authorization (passkey, QR, sign-in) on a client produced
    /// by connect_unauthorized — binds the user id into the stored session.
    pub async fn finalize_authorization(
        client: &Arc<Client>,
        authorization: types::AuthAuthorization,
    ) -> Result<Arc<Client>, ClientError> {
        let user_id = match authorization {
            types::AuthAuthorization::AuthAuthorization(value) => match *value.user {
                types::User::User(user) => user.id as u64,
                types::User::UserEmpty(_) => return Err(ClientError::UnexpectedResponse),
            },
            types::AuthAuthorization::AuthAuthorizationSignUpRequired(_) => {
                return Err(ClientError::UnexpectedResponse);
            }
        };
        let stored = StoredSession {
            user_id,
            ..client.stored().clone()
        };
        let finalized = Arc::new(Client::with_primary(
            client.storage.clone(),
            stored,
            client.params().clone(),
            client.primary.clone(),
        ));
        finalized.initialize_session(&finalized.primary).await?;
        finalized.storage.save_session(finalized.stored())?;
        Ok(finalized)
    }
}

async fn unauthorized_client(
    storage: Arc<Storage>,
    api_id: i32,
    dc_id: u8,
    params: ClientParams,
) -> Result<Arc<Client>, ClientError> {
    let endpoint = production_dc(dc_id, false).ok_or(ClientError::UnknownDc(dc_id))?;
    let key = new_auth_key(endpoint.0, endpoint.1, params.proxy.as_ref()).await?;
    let stored_key = key.key;
    let session = reliable_connect(endpoint.0, endpoint.1, key, params.proxy.as_ref()).await?;
    let stored = StoredSession {
        dc_id,
        api_id: Some(api_id as u32),
        test_mode: false,
        auth_key: stored_key,
        user_id: 0,
        is_bot: false,
    };
    let client = Arc::new(Client::with_primary(storage, stored, params, session));
    // without invokeWithLayer+initConnection every RPC on the fresh connection
    // is rejected with CONNECTION_NOT_INITED — passkey/QR login flows invoke
    // auth methods before any authorization exists, so init must happen here
    client.initialize_session(&client.primary).await?;
    Ok(client)
}

fn authorized_client_from_session(
    client: &Arc<Client>,
    authorization: types::AuthAuthorization,
) -> Result<Arc<Client>, ClientError> {
    let user_id = match authorization {
        types::AuthAuthorization::AuthAuthorization(value) => match *value.user {
            types::User::User(user) => user.id as u64,
            types::User::UserEmpty(_) => return Err(ClientError::UnexpectedResponse),
        },
        types::AuthAuthorization::AuthAuthorizationSignUpRequired(_) => {
            return Err(ClientError::UnexpectedResponse);
        }
    };
    let stored = StoredSession {
        user_id,
        ..client.stored.clone()
    };
    Ok(Arc::new(Client::with_primary(
        client.storage.clone(),
        stored,
        client.params.clone(),
        client.primary.clone(),
    )))
}

pub enum QrLoginStart {
    Pending(QrLogin),
    Authorized(Arc<Client>),
}

pub enum QrLoginPoll {
    Pending,
    Authorized(Arc<Client>),
}

pub struct QrLogin {
    client: Arc<Client>,
    api_id: i32,
    api_hash: String,
    pub expires: i32,
    token: Vec<u8>,
}

impl QrLogin {
    pub fn token(&self) -> &[u8] {
        &self.token
    }

    pub fn login_url(&self) -> String {
        use base64::Engine;
        format!(
            "tg://login?token={}",
            base64::engine::general_purpose::STANDARD.encode(&self.token)
        )
    }

    pub async fn start(
        storage: Arc<Storage>,
        api_id: i32,
        api_hash: String,
        dc_id: u8,
        params: ClientParams,
    ) -> Result<QrLoginStart, ClientError> {
        let client = unauthorized_client(storage, api_id, dc_id, params.clone()).await?;
        client.initialize_session(&client.primary).await?;
        let response: types::AuthLoginToken = client
            .primary
            .invoke(
                &functions::AuthExportLoginToken {
                    api_id,
                    api_hash: api_hash.clone(),
                    except_ids: Vec::new(),
                },
                Duration::from_secs(20),
            )
            .await?;
        Self::handle_login_token(client, api_id, api_hash, params, response).await
    }

    async fn handle_login_token(
        client: Arc<Client>,
        api_id: i32,
        api_hash: String,
        params: ClientParams,
        response: types::AuthLoginToken,
    ) -> Result<QrLoginStart, ClientError> {
        match response {
            types::AuthLoginToken::AuthLoginToken(value) => Ok(QrLoginStart::Pending(Self {
                client,
                api_id,
                api_hash,
                expires: value.expires,
                token: value.token.0,
            })),
            types::AuthLoginToken::AuthLoginTokenSuccess(value) => {
                let authorized = authorized_client_from_session(&client, *value.authorization)?;
                authorized.initialize_session(&authorized.primary).await?;
                authorized.storage.save_session(authorized.stored())?;
                Ok(QrLoginStart::Authorized(authorized))
            }
            types::AuthLoginToken::AuthLoginTokenMigrateTo(value) => {
                let storage = client.storage.clone();
                client.close().await;
                let migrated =
                    unauthorized_client(storage, api_id, value.dc_id as u8, params).await?;
                migrated.initialize_session(&migrated.primary).await?;
                let response: types::AuthLoginToken = migrated
                    .primary
                    .invoke(
                        &functions::AuthImportLoginToken {
                            token: TlBytes(value.token.0),
                        },
                        Duration::from_secs(20),
                    )
                    .await?;
                match response {
                    types::AuthLoginToken::AuthLoginTokenSuccess(success) => {
                        let authorized =
                            authorized_client_from_session(&migrated, *success.authorization)?;
                        authorized.initialize_session(&authorized.primary).await?;
                        authorized.storage.save_session(authorized.stored())?;
                        Ok(QrLoginStart::Authorized(authorized))
                    }
                    types::AuthLoginToken::AuthLoginToken(pending) => {
                        Ok(QrLoginStart::Pending(Self {
                            client: migrated,
                            api_id,
                            api_hash,
                            expires: pending.expires,
                            token: pending.token.0,
                        }))
                    }
                    types::AuthLoginToken::AuthLoginTokenMigrateTo(_) => {
                        Err(ClientError::UnexpectedResponse)
                    }
                }
            }
        }
    }

    /// Poll Telegram once. Telegram only turns this into an authorization after
    /// the user scans and confirms the QR login on another logged-in device.
    pub async fn poll(&self) -> Result<QrLoginPoll, ClientError> {
        let response: types::AuthLoginToken = self
            .client
            .primary
            .invoke(
                &functions::AuthExportLoginToken {
                    api_id: self.api_id,
                    api_hash: self.api_hash.clone(),
                    except_ids: Vec::new(),
                },
                Duration::from_secs(20),
            )
            .await?;
        match response {
            types::AuthLoginToken::AuthLoginToken(_) => Ok(QrLoginPoll::Pending),
            types::AuthLoginToken::AuthLoginTokenSuccess(value) => {
                let authorized =
                    authorized_client_from_session(&self.client, *value.authorization)?;
                authorized.initialize_session(&authorized.primary).await?;
                authorized.storage.save_session(authorized.stored())?;
                Ok(QrLoginPoll::Authorized(authorized))
            }
            types::AuthLoginToken::AuthLoginTokenMigrateTo(_) => {
                Err(ClientError::UnexpectedResponse)
            }
        }
    }
}
