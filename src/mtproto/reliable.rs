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

use super::auth::AuthKey;
use super::session::{Session, SessionError, SessionHandle};
use super::transport::{ProxyConfig, TransportMode};
use crate::tl::{TlObject, TlRead};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;

/// Reconnecting session facade. Individual TCP sessions are immutable; when
/// the transport dies this type replaces the whole connection and retries the
/// caller-owned operation instead of invoking a dead socket.
pub struct ReliableSession {
    host: String,
    port: u16,
    auth_key: AuthKey,
    mode: TransportMode,
    proxy: Option<ProxyConfig>,
    current: Mutex<Option<SessionHandle>>,
    reconnect_lock: Mutex<()>,
    generation: AtomicU64,
}

impl ReliableSession {
    pub async fn connect(
        host: impl Into<String>,
        port: u16,
        auth_key: AuthKey,
        mode: TransportMode,
    ) -> Result<Arc<Self>, SessionError> {
        Self::connect_optional_proxy(host, port, auth_key, mode, None).await
    }

    pub async fn connect_with_proxy(
        host: impl Into<String>,
        port: u16,
        auth_key: AuthKey,
        mode: TransportMode,
        proxy: ProxyConfig,
    ) -> Result<Arc<Self>, SessionError> {
        Self::connect_optional_proxy(host, port, auth_key, mode, Some(proxy)).await
    }

    async fn connect_optional_proxy(
        host: impl Into<String>,
        port: u16,
        auth_key: AuthKey,
        mode: TransportMode,
        proxy: Option<ProxyConfig>,
    ) -> Result<Arc<Self>, SessionError> {
        let host = host.into();
        let handle = if let Some(proxy) = proxy.as_ref() {
            Session::connect_with_proxy(&host, port, auth_key.clone(), mode, proxy).await?
        } else {
            Session::connect(&host, port, auth_key.clone(), mode).await?
        };
        Ok(Arc::new(Self {
            host,
            port,
            auth_key,
            mode,
            proxy,
            current: Mutex::new(Some(handle)),
            reconnect_lock: Mutex::new(()),
            generation: AtomicU64::new(0),
        }))
    }

    pub async fn session(&self) -> Result<Session, SessionError> {
        if let Some(handle) = self.current.lock().await.as_ref() {
            return Ok(handle.session());
        }
        self.reconnect(0).await?;
        Ok(self
            .current
            .lock()
            .await
            .as_ref()
            .ok_or(SessionError::ConnectionLost)?
            .session())
    }

    pub async fn invoke<Q, R>(&self, query: &Q, timeout: Duration) -> Result<R, SessionError>
    where
        Q: TlObject + Sync,
        R: TlRead,
    {
        let mut attempts = 0u8;
        loop {
            let generation = self.generation.load(Ordering::Relaxed);
            let session = match self.current_session().await {
                Some(session) if !session.is_closed() => session,
                _ => {
                    self.reconnect(generation).await?;
                    continue;
                }
            };
            match session.invoke::<Q, R>(query, timeout).await {
                Ok(result) => return Ok(result),
                Err(err) if retryable_transport(&err) && attempts < 5 => {
                    attempts += 1;
                    self.reconnect(generation).await?;
                }
                Err(SessionError::Timeout) if attempts < 2 => {
                    attempts += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }

    pub async fn invoke_serialized(
        &self,
        body: &[u8],
        content_related: bool,
        timeout: Duration,
    ) -> Result<Vec<u8>, SessionError> {
        self.invoke_serialized_arc(Arc::from(body), content_related, timeout)
            .await
    }

    pub async fn invoke_serialized_arc(
        &self,
        body: Arc<[u8]>,
        content_related: bool,
        timeout: Duration,
    ) -> Result<Vec<u8>, SessionError> {
        let mut attempts = 0u8;
        loop {
            let generation = self.generation.load(Ordering::Relaxed);
            let session = match self.current_session().await {
                Some(session) if !session.is_closed() => session,
                _ => {
                    self.reconnect(generation).await?;
                    continue;
                }
            };
            match session
                .invoke_serialized_arc(body.clone(), content_related, timeout)
                .await
            {
                Ok(result) => return Ok(result),
                Err(err) if retryable_transport(&err) && attempts < 5 => {
                    attempts += 1;
                    self.reconnect(generation).await?;
                }
                Err(SessionError::Timeout) if attempts < 2 => {
                    attempts += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }

    pub async fn salt(&self) -> i64 {
        match self.current_session().await {
            Some(session) => session.salt(),
            None => 0,
        }
    }

    async fn current_session(&self) -> Option<Session> {
        self.current
            .lock()
            .await
            .as_ref()
            .map(|handle| handle.session())
    }

    async fn reconnect(&self, generation: u64) -> Result<(), SessionError> {
        let _serialize = self.reconnect_lock.lock().await;
        if self.generation.load(Ordering::Relaxed) != generation {
            return Ok(());
        }

        let mut slot = self.current.lock().await;
        if let Some(old) = slot.take() {
            old.stop().await;
        }

        let mut last_error = None;
        for attempt in 0..5 {
            let connect = if let Some(proxy) = self.proxy.as_ref() {
                Session::connect_with_proxy(
                    &self.host,
                    self.port,
                    self.auth_key.clone(),
                    self.mode,
                    proxy,
                )
                .await
            } else {
                Session::connect(&self.host, self.port, self.auth_key.clone(), self.mode).await
            };
            match connect {
                Ok(handle) => {
                    *slot = Some(handle);
                    self.generation.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                Err(err) => {
                    last_error = Some(err);
                    tokio::time::sleep(Duration::from_millis(250 * (1 << attempt))).await;
                }
            }
        }
        Err(last_error.unwrap_or(SessionError::ConnectionLost))
    }

    pub async fn close(&self) {
        if let Some(handle) = self.current.lock().await.take() {
            handle.stop().await;
        }
    }
}

fn retryable_transport(err: &SessionError) -> bool {
    matches!(
        err,
        SessionError::ConnectionLost
            | SessionError::Closed
            | SessionError::Transport(_)
            | SessionError::Mtproto(_)
    )
}
