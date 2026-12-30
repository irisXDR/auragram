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
use super::service::parse_rpc_error;
use super::session::{Session, SessionError, SessionHandle};
use super::transport::{ProxyConfig, TransportError, TransportMode};
use crate::tl::generated::functions;
use crate::tl::{TlObject, TlRead};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;

/// Caller-attested retry behavior for an RPC whose network outcome is ambiguous.
///
/// `Never` never resends bytes after they may have reached the server. The
/// client may still connect before the initial send, and `Session` may resend
/// protocol-level explicit rejections such as bad salts or message IDs.
/// `RetrySafe` attests that the operation is read-only or idempotent when the
/// same bytes are repeated, for example because the server deduplicates a random
/// ID or file part.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryPolicy {
    Never,
    RetrySafe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryAction {
    Return,
    OutcomeUnknown,
    Reconnect,
    Wait,
}

impl RetryAction {
    fn decide(policy: RetryPolicy, error: &SessionError, attempts: u8) -> Self {
        match retry_action(policy, error) {
            Self::Wait if attempts < 2 => Self::Wait,
            Self::Reconnect if attempts < 5 => Self::Reconnect,
            Self::Wait | Self::Reconnect => Self::OutcomeUnknown,
            action => action,
        }
    }
}

fn retry_action(policy: RetryPolicy, error: &SessionError) -> RetryAction {
    // bad_msg_notification 20: the server cannot say whether the query was
    // received. The outcome is genuinely ambiguous — never retried, never a
    // plain failure either.
    if matches!(error, SessionError::BadMsgNotification(20)) {
        return RetryAction::OutcomeUnknown;
    }
    if matches!(error, SessionError::Timeout) {
        return match policy {
            RetryPolicy::RetrySafe => RetryAction::Wait,
            RetryPolicy::Never => RetryAction::OutcomeUnknown,
        };
    }
    if retryable_transport(error) {
        return match policy {
            RetryPolicy::RetrySafe => RetryAction::Reconnect,
            RetryPolicy::Never => RetryAction::OutcomeUnknown,
        };
    }
    RetryAction::Return
}

pub(crate) fn known_retry_policy(constructor: u32) -> RetryPolicy {
    if matches!(
        constructor,
        functions::HelpGetConfig::CONSTRUCTOR_ID
            | functions::UpdatesGetState::CONSTRUCTOR_ID
            | functions::UpdatesGetDifference::CONSTRUCTOR_ID
            | functions::UpdatesGetChannelDifference::CONSTRUCTOR_ID
            | functions::UsersGetUsers::CONSTRUCTOR_ID
            | functions::UsersGetFullUser::CONSTRUCTOR_ID
            | functions::ChannelsGetChannels::CONSTRUCTOR_ID
            | functions::ChannelsGetFullChannel::CONSTRUCTOR_ID
            | functions::ChannelsGetMessages::CONSTRUCTOR_ID
            | functions::MessagesGetHistory::CONSTRUCTOR_ID
            | functions::MessagesGetMessages::CONSTRUCTOR_ID
            | functions::MessagesGetDialogs::CONSTRUCTOR_ID
            | functions::MessagesGetChats::CONSTRUCTOR_ID
            | functions::MessagesGetReplies::CONSTRUCTOR_ID
            | functions::ContactsResolveUsername::CONSTRUCTOR_ID
            | functions::PhotosGetUserPhotos::CONSTRUCTOR_ID
            | functions::UploadGetFile::CONSTRUCTOR_ID
            | functions::UploadGetCdnFile::CONSTRUCTOR_ID
            | functions::UploadGetCdnFileHashes::CONSTRUCTOR_ID
            | functions::MessagesSendMessage::CONSTRUCTOR_ID
            | functions::MessagesSendMedia::CONSTRUCTOR_ID
            | functions::MessagesSendMultiMedia::CONSTRUCTOR_ID
            | functions::MessagesForwardMessages::CONSTRUCTOR_ID
            | functions::UploadSaveFilePart::CONSTRUCTOR_ID
            | functions::UploadSaveBigFilePart::CONSTRUCTOR_ID
    ) {
        RetryPolicy::RetrySafe
    } else {
        RetryPolicy::Never
    }
}

/// Reconnecting session facade. Individual TCP sessions are immutable; when
/// the transport dies this type replaces the whole connection. Caller-owned
/// operations are resent only where their retry policy permits it.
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
        let generation = self.generation.load(Ordering::Relaxed);
        if let Some(session) = self.current_session().await {
            if !session.is_closed() {
                return Ok(session);
            }
        }
        self.reconnect(generation).await?;
        self.current_session()
            .await
            .ok_or(SessionError::ConnectionLost)
    }

    pub async fn invoke<Q, R>(&self, query: &Q, timeout: Duration) -> Result<R, SessionError>
    where
        Q: TlObject + Sync,
        R: TlRead,
    {
        self.invoke_with_retry(query, timeout, known_retry_policy(Q::CONSTRUCTOR_ID))
            .await
    }

    pub async fn invoke_with_retry<Q, R>(
        &self,
        query: &Q,
        timeout: Duration,
        retry: RetryPolicy,
    ) -> Result<R, SessionError>
    where
        Q: TlObject + Sync,
        R: TlRead,
    {
        let body: Arc<[u8]> = Arc::from(query.object_vec());
        let result = self
            .invoke_bytes_with_retry(body, true, timeout, retry)
            .await?;
        if let Some((code, message)) = parse_rpc_error(&result)? {
            return Err(SessionError::Rpc { code, message });
        }
        let mut cursor: &[u8] = result.as_ref();
        Ok(R::read_body(&mut cursor)?)
    }

    pub async fn invoke_serialized(
        &self,
        body: &[u8],
        content_related: bool,
        timeout: Duration,
    ) -> Result<Vec<u8>, SessionError> {
        self.invoke_serialized_with_retry(body, content_related, timeout, RetryPolicy::Never)
            .await
    }

    pub async fn invoke_serialized_with_retry(
        &self,
        body: &[u8],
        content_related: bool,
        timeout: Duration,
        retry: RetryPolicy,
    ) -> Result<Vec<u8>, SessionError> {
        self.invoke_serialized_arc_with_retry(Arc::from(body), content_related, timeout, retry)
            .await
    }

    pub async fn invoke_serialized_arc(
        &self,
        body: Arc<[u8]>,
        content_related: bool,
        timeout: Duration,
    ) -> Result<Vec<u8>, SessionError> {
        self.invoke_serialized_arc_with_retry(body, content_related, timeout, RetryPolicy::Never)
            .await
    }

    pub async fn invoke_serialized_arc_with_retry(
        &self,
        body: Arc<[u8]>,
        content_related: bool,
        timeout: Duration,
        retry: RetryPolicy,
    ) -> Result<Vec<u8>, SessionError> {
        self.invoke_bytes_with_retry(body, content_related, timeout, retry)
            .await
            .map(|body| body.to_vec())
    }

    /// Retry behavior of [`Self::invoke_bytes_with_retry`] for requests
    /// written straight into the frame: see
    /// [`crate::mtproto::Session::invoke_writer_bytes`]. The writer runs once
    /// per attempt and must always produce identical bytes.
    pub async fn invoke_writer_with_retry<F>(
        &self,
        body_len_hint: usize,
        write_body: F,
        content_related: bool,
        timeout: Duration,
        retry: RetryPolicy,
    ) -> Result<bytes::Bytes, SessionError>
    where
        F: Fn(&mut Vec<u8>) + Send + Sync,
    {
        let mut attempts = 0u8;
        let mut ambiguous = None;
        loop {
            let generation = self.generation.load(Ordering::Relaxed);
            let session = match self.current_session().await {
                Some(session) if !session.is_closed() => session,
                _ => {
                    if let Err(error) = self.reconnect(generation).await {
                        return Err(terminal_error(error, ambiguous));
                    }
                    match self.current_session().await {
                        Some(session) => session,
                        None => {
                            return Err(terminal_error(SessionError::Closed, ambiguous));
                        }
                    }
                }
            };
            match session
                .invoke_writer_bytes(body_len_hint, &write_body, content_related, timeout)
                .await
            {
                Ok(result) => return Ok(result),
                Err(error) => match RetryAction::decide(retry, &error, attempts) {
                    RetryAction::Return => return Err(terminal_error(error, ambiguous)),
                    RetryAction::OutcomeUnknown => {
                        return Err(SessionError::OutcomeUnknown {
                            source: Box::new(error),
                        });
                    }
                    action => {
                        if ambiguous.is_none() {
                            ambiguous = Some(error);
                        }
                        let backoff = Duration::from_millis(100u64 << attempts.min(4));
                        attempts += 1;
                        tokio::time::sleep(backoff).await;
                        if action == RetryAction::Reconnect {
                            if let Err(error) = self.reconnect(generation).await {
                                return Err(terminal_error(error, ambiguous));
                            }
                        }
                    }
                },
            }
        }
    }

    /// Same retry behavior as [`Self::invoke_serialized_arc_with_retry`], with
    /// the response returned as a view into the receive buffer rather than
    /// copied out of it.
    pub async fn invoke_bytes_with_retry(
        &self,
        body: Arc<[u8]>,
        content_related: bool,
        timeout: Duration,
        retry: RetryPolicy,
    ) -> Result<bytes::Bytes, SessionError> {
        let mut attempts = 0u8;
        let mut ambiguous = None;
        loop {
            let generation = self.generation.load(Ordering::Relaxed);
            let session = match self.current_session().await {
                Some(session) if !session.is_closed() => session,
                _ => {
                    if let Err(error) = self.reconnect(generation).await {
                        return Err(terminal_error(error, ambiguous));
                    }
                    match self.current_session().await {
                        Some(session) => session,
                        None => {
                            return Err(terminal_error(SessionError::Closed, ambiguous));
                        }
                    }
                }
            };
            match session
                .invoke_serialized_bytes(body.clone(), content_related, timeout)
                .await
            {
                Ok(result) => return Ok(result),
                Err(error) => match RetryAction::decide(retry, &error, attempts) {
                    RetryAction::Return => return Err(terminal_error(error, ambiguous)),
                    RetryAction::OutcomeUnknown => {
                        return Err(SessionError::OutcomeUnknown {
                            source: Box::new(error),
                        });
                    }
                    action => {
                        if ambiguous.is_none() {
                            ambiguous = Some(error);
                        }
                        let backoff = Duration::from_millis(100u64 << attempts.min(4));
                        attempts += 1;
                        tokio::time::sleep(backoff).await;
                        if action == RetryAction::Reconnect {
                            if let Err(error) = self.reconnect(generation).await {
                                return Err(terminal_error(error, ambiguous));
                            }
                        }
                    }
                },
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

fn terminal_error(error: SessionError, ambiguous: Option<SessionError>) -> SessionError {
    match ambiguous {
        Some(source) => SessionError::OutcomeUnknown {
            source: Box::new(source),
        },
        None => error,
    }
}

fn retryable_transport(err: &SessionError) -> bool {
    matches!(
        err,
        SessionError::ConnectionLost
            | SessionError::Closed
            | SessionError::Transport(TransportError::Io(_) | TransportError::Closed)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_retry_policy_allowlists_only_attested_requests() {
        assert_eq!(
            known_retry_policy(functions::HelpGetConfig::CONSTRUCTOR_ID),
            RetryPolicy::RetrySafe
        );
        assert_eq!(
            known_retry_policy(functions::UpdatesGetChannelDifference::CONSTRUCTOR_ID),
            RetryPolicy::RetrySafe
        );
        assert_eq!(
            known_retry_policy(functions::MessagesSendMessage::CONSTRUCTOR_ID),
            RetryPolicy::RetrySafe
        );
        assert_eq!(
            known_retry_policy(functions::UploadSaveBigFilePart::CONSTRUCTOR_ID),
            RetryPolicy::RetrySafe
        );
        assert_eq!(known_retry_policy(u32::MAX), RetryPolicy::Never);
        assert_eq!(
            known_retry_policy(functions::MessagesGetMessagesViews::CONSTRUCTOR_ID),
            RetryPolicy::Never
        );
        assert_eq!(
            known_retry_policy(functions::PaymentsGetPaymentForm::CONSTRUCTOR_ID),
            RetryPolicy::Never
        );
    }

    #[test]
    fn retry_action_distinguishes_retry_exhaustion_and_deterministic_errors() {
        assert_eq!(
            RetryAction::decide(RetryPolicy::Never, &SessionError::Timeout, 0),
            RetryAction::OutcomeUnknown
        );
        assert_eq!(
            RetryAction::decide(RetryPolicy::RetrySafe, &SessionError::Timeout, 0),
            RetryAction::Wait
        );
        assert_eq!(
            RetryAction::decide(RetryPolicy::RetrySafe, &SessionError::Timeout, 2),
            RetryAction::OutcomeUnknown
        );
        assert_eq!(
            RetryAction::decide(RetryPolicy::RetrySafe, &SessionError::ConnectionLost, 0),
            RetryAction::Reconnect
        );
        assert_eq!(
            RetryAction::decide(RetryPolicy::RetrySafe, &SessionError::Closed, 5),
            RetryAction::OutcomeUnknown
        );
        assert_eq!(
            RetryAction::decide(
                RetryPolicy::RetrySafe,
                &SessionError::Transport(TransportError::InvalidFrameSize(5)),
                0,
            ),
            RetryAction::Return
        );
        let rpc = SessionError::Rpc {
            code: 400,
            message: "fixture".into(),
        };
        assert_eq!(
            RetryAction::decide(RetryPolicy::RetrySafe, &rpc, 0),
            RetryAction::Return
        );
    }

    #[test]
    fn terminal_error_preserves_initial_ambiguity_after_later_failure() {
        let rpc = SessionError::Rpc {
            code: 400,
            message: "fixture".into(),
        };
        assert!(matches!(
            terminal_error(rpc, None),
            SessionError::Rpc { code: 400, .. }
        ));

        let rpc = SessionError::Rpc {
            code: 400,
            message: "fixture".into(),
        };
        let result = terminal_error(rpc, Some(SessionError::Timeout));
        let SessionError::OutcomeUnknown { source } = result else {
            panic!("later failure must preserve ambiguous first outcome");
        };
        assert!(matches!(*source, SessionError::Timeout));
    }

    #[test]
    fn deterministic_local_transport_errors_are_not_retryable() {
        let invalid = SessionError::Transport(TransportError::InvalidFrameSize(5));
        assert!(!retryable_transport(&invalid));
        assert!(retryable_transport(&SessionError::ConnectionLost));
        let io = SessionError::Transport(TransportError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "fixture reset",
        )));
        assert!(retryable_transport(&io));
    }
}
