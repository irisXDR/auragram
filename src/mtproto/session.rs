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
use super::crypto::random_bytes;
use super::msg_id::{next_msg_id, sync_msg_id};
use super::mtproto2::{MtprotoError, pack_serialized, unpack};
use super::service::{
    FutureSalt, ServiceBody, ServiceParseError, parse_future_salts_object, parse_incoming,
    parse_rpc_error,
};
use super::transport::{
    ProxyConfig, TcpTransport, TcpTransportWriter, TransportError, TransportMode,
};
use crate::tl::{TlObject, TlRead};
use dashmap::DashMap;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{Mutex, broadcast, oneshot};
use tokio::task::JoinHandle;

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15);
pub const MEDIA_TIMEOUT: Duration = Duration::from_secs(60);
pub const LAYER: i32 = 234;

#[derive(Debug, Error)]
pub enum SessionError {
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Mtproto(#[from] MtprotoError),
    #[error(transparent)]
    ServiceParse(#[from] ServiceParseError),
    #[error(transparent)]
    Tl(#[from] crate::tl::TlError),
    #[error("request timed out")]
    Timeout,
    #[error("connection lost")]
    ConnectionLost,
    #[error("session is closed")]
    Closed,
    #[error("RPC error {code}: {message}")]
    Rpc { code: i32, message: String },
    #[error("bad msg notification {0}")]
    BadMsgNotification(i32),
    #[error("bad server salt")]
    BadServerSalt,
    #[error("auth key unregistered")]
    AuthKeyUnregistered,
    #[error("crypto task failed")]
    CryptoTaskFailed,
}

type PendingResult = Result<Vec<u8>, SessionError>;

struct SessionInner {
    auth_key: [u8; 256],
    auth_key_id: [u8; 8],
    session_id: [u8; 8],
    salt: AtomicI64,
    content_related_sent: AtomicI32,
    closed: AtomicBool,
    writer: Mutex<TcpTransportWriter>,
    pending: DashMap<i64, oneshot::Sender<PendingResult>>,
    updates: StdMutex<Option<broadcast::Sender<Vec<u8>>>>,
    pending_acks: Mutex<Vec<i64>>,
    future_salts: StdMutex<Vec<FutureSalt>>,
    salt_valid_until: AtomicI64,
    future_salts_requested_at: AtomicI64,
    received_msg_ids: StdMutex<BTreeSet<i64>>,
}

#[derive(Clone)]
pub struct Session {
    inner: Arc<SessionInner>,
}

pub struct SessionHandle {
    session: Session,
    tasks: Vec<JoinHandle<()>>,
}

impl SessionHandle {
    pub fn session(&self) -> Session {
        self.session.clone()
    }

    pub async fn stop(mut self) {
        self.session.close();
        let tasks = std::mem::take(&mut self.tasks);
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }
}

impl Drop for SessionHandle {
    fn drop(&mut self) {
        // JoinHandle::drop detaches tasks. Abort the reader/ping tasks here so
        // dropped short-lived sessions (notably CDN lanes) cannot keep sockets
        // and task memory alive after their owner disappears.
        self.session.close();
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Session {
    pub async fn connect(
        host: &str,
        port: u16,
        auth_key: AuthKey,
        mode: TransportMode,
    ) -> Result<SessionHandle, SessionError> {
        Self::connect_optional_proxy(host, port, auth_key, mode, None).await
    }

    pub async fn connect_with_proxy(
        host: &str,
        port: u16,
        auth_key: AuthKey,
        mode: TransportMode,
        proxy: &ProxyConfig,
    ) -> Result<SessionHandle, SessionError> {
        Self::connect_optional_proxy(host, port, auth_key, mode, Some(proxy)).await
    }

    async fn connect_optional_proxy(
        host: &str,
        port: u16,
        auth_key: AuthKey,
        mode: TransportMode,
        proxy: Option<&ProxyConfig>,
    ) -> Result<SessionHandle, SessionError> {
        let transport = if let Some(proxy) = proxy {
            TcpTransport::connect_with_proxy(host, port, mode, proxy).await?
        } else {
            TcpTransport::connect(host, port, mode).await?
        };
        let (mut reader, writer) = transport.into_split();
        let (updates, _) = broadcast::channel(1024);
        let inner = Arc::new(SessionInner {
            auth_key: auth_key.key,
            auth_key_id: auth_key.key_id,
            session_id: random_bytes::<8>(),
            salt: AtomicI64::new(auth_key.server_salt),
            content_related_sent: AtomicI32::new(0),
            closed: AtomicBool::new(false),
            writer: Mutex::new(writer),
            pending: DashMap::new(),
            updates: StdMutex::new(Some(updates)),
            pending_acks: Mutex::new(Vec::new()),
            future_salts: StdMutex::new(Vec::new()),
            salt_valid_until: AtomicI64::new(0),
            future_salts_requested_at: AtomicI64::new(0),
            received_msg_ids: StdMutex::new(BTreeSet::new()),
        });
        let session = Self {
            inner: inner.clone(),
        };
        let reader_inner = inner.clone();
        let reader_task = tokio::spawn(async move {
            loop {
                if reader_inner.closed.load(Ordering::Relaxed) {
                    break;
                }
                let packet = match reader.recv().await {
                    Ok(packet) => packet,
                    Err(err) => {
                        mark_closed(&reader_inner, transport_failure(err));
                        break;
                    }
                };
                if packet.len() == 4 {
                    let code = -i32::from_le_bytes(packet[..4].try_into().unwrap());
                    let err = if code == 404 {
                        SessionError::AuthKeyUnregistered
                    } else {
                        SessionError::ConnectionLost
                    };
                    mark_closed(&reader_inner, err);
                    break;
                }
                let plain = match unpack(
                    packet,
                    &reader_inner.session_id,
                    &reader_inner.auth_key,
                    &reader_inner.auth_key_id,
                ) {
                    Ok(plain) => plain,
                    Err(_) => continue,
                };
                let messages = match parse_incoming(&plain) {
                    Ok(messages) => messages,
                    Err(_) => continue,
                };
                let mut acks = Vec::new();
                for message in messages {
                    if is_replay(&reader_inner, message.msg_id) {
                        continue;
                    }
                    if message.seq_no % 2 != 0 {
                        acks.push(message.msg_id);
                    }
                    match message.service {
                        ServiceBody::RpcResult { req_msg_id, result } => {
                            let outcome = match parse_rpc_error(&result) {
                                Ok(Some((code, message))) => {
                                    Err(SessionError::Rpc { code, message })
                                }
                                Ok(None) => Ok(result),
                                Err(err) => Err(err.into()),
                            };
                            complete(&reader_inner, req_msg_id, outcome);
                        }
                        ServiceBody::Pong { msg_id, .. } => {
                            complete(&reader_inner, msg_id, Ok(message.body));
                        }
                        ServiceBody::BadMsgNotification {
                            bad_msg_id,
                            error_code,
                        } => {
                            if (16..=17).contains(&error_code) {
                                sync_msg_id(message.msg_id, error_code == 16);
                            }
                            complete(
                                &reader_inner,
                                bad_msg_id,
                                Err(SessionError::BadMsgNotification(error_code)),
                            );
                        }
                        ServiceBody::BadServerSalt {
                            bad_msg_id,
                            new_server_salt,
                            ..
                        } => {
                            reader_inner.salt.store(new_server_salt, Ordering::Relaxed);
                            reader_inner
                                .salt_valid_until
                                .store(unix_time() + 1800, Ordering::Relaxed);
                            complete(&reader_inner, bad_msg_id, Err(SessionError::BadServerSalt));
                        }
                        ServiceBody::NewSessionCreated { server_salt } => {
                            reader_inner.salt.store(server_salt, Ordering::Relaxed);
                            reader_inner
                                .salt_valid_until
                                .store(unix_time() + 1800, Ordering::Relaxed);
                        }
                        ServiceBody::Other => {
                            if let Ok(updates) = reader_inner.updates.lock() {
                                if let Some(sender) = updates.as_ref() {
                                    let _ = sender.send(message.body);
                                }
                            }
                        }
                        ServiceBody::FutureSalts { salts } => {
                            store_future_salts(&reader_inner, salts);
                        }
                        ServiceBody::MsgsAck => {}
                    }
                }
                if !acks.is_empty() {
                    let flush = {
                        let mut pending = reader_inner.pending_acks.lock().await;
                        pending.extend(acks);
                        pending.len() >= 10
                    };
                    if flush {
                        flush_acks(&reader_inner).await;
                    }
                }
            }
        });
        let ping_session = session.clone();
        let ping_task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                if ping_session.is_closed() {
                    break;
                }
                let ping = crate::tl::generated::functions::PingDelayDisconnect {
                    ping_id: 0,
                    disconnect_delay: 25,
                };
                let _ = ping_session
                    .invoke::<_, crate::tl::generated::types::Pong>(&ping, Duration::from_secs(5))
                    .await;
                flush_acks(&ping_session.inner).await;
                let _ = ping_session.refresh_future_salts().await;
            }
        });
        Ok(SessionHandle {
            session,
            tasks: vec![reader_task, ping_task],
        })
    }

    async fn refresh_future_salts(&self) -> Result<(), SessionError> {
        let now = unix_time();
        if now - self.inner.future_salts_requested_at.load(Ordering::Relaxed) < 60 {
            return Ok(());
        }
        promote_future_salt(&self.inner);
        if self.inner.salt_valid_until.load(Ordering::Relaxed) - now > 60 {
            return Ok(());
        }
        self.inner
            .future_salts_requested_at
            .store(now, Ordering::Relaxed);
        let query = crate::tl::generated::functions::GetFutureSalts { num: 64 }.object_vec();
        let result = self
            .invoke_serialized(&query, true, Duration::from_secs(10))
            .await?;
        if let Ok(mut salts) = parse_future_salts_object(&result) {
            salts.sort_by_key(|salt| salt.valid_since);
            if let Ok(mut stored) = self.inner.future_salts.lock() {
                *stored = salts;
            }
        }
        Ok(())
    }

    pub fn subscribe_updates(&self) -> broadcast::Receiver<Vec<u8>> {
        if let Ok(updates) = self.inner.updates.lock() {
            if let Some(sender) = updates.as_ref() {
                return sender.subscribe();
            }
        }
        let (sender, receiver) = broadcast::channel(1);
        drop(sender);
        receiver
    }

    pub fn salt(&self) -> i64 {
        self.inner.salt.load(Ordering::Relaxed)
    }

    pub fn close(&self) {
        mark_closed(&self.inner, SessionError::Closed);
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Relaxed)
    }

    pub async fn invoke<Q, R>(&self, query: &Q, timeout: Duration) -> Result<R, SessionError>
    where
        Q: TlObject + Sync,
        R: TlRead,
    {
        let body = query.object_vec();
        let mut bad_salt_retries = 0u8;
        let mut bad_msg_retries = 0u8;
        loop {
            match self.invoke_serialized(&body, true, timeout).await {
                Ok(result) => {
                    if let Some((code, message)) = parse_rpc_error(&result)? {
                        return Err(SessionError::Rpc { code, message });
                    }
                    let mut cur = result.as_slice();
                    return Ok(R::read_body(&mut cur)?);
                }
                Err(SessionError::BadServerSalt) if bad_salt_retries < 4 => {
                    bad_salt_retries += 1;
                }
                Err(SessionError::BadMsgNotification(code))
                    if (16..=17).contains(&code) && bad_msg_retries < 2 =>
                {
                    bad_msg_retries += 1;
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
        if self.inner.closed.load(Ordering::Relaxed) {
            return Err(SessionError::Closed);
        }
        let mut bad_salt_retries = 0u8;
        let mut bad_msg_retries = 0u8;
        loop {
            match send_body(&self.inner, body.clone(), content_related, true, timeout).await? {
                Some(Err(SessionError::BadServerSalt)) if bad_salt_retries < 4 => {
                    bad_salt_retries += 1;
                }
                Some(Err(SessionError::BadMsgNotification(code)))
                    if (16..=17).contains(&code) && bad_msg_retries < 2 =>
                {
                    bad_msg_retries += 1;
                }
                Some(result) => return result,
                None => return Err(SessionError::ConnectionLost),
            }
        }
    }

    pub async fn send_unawaited<Q: TlObject + Sync>(&self, query: &Q) -> Result<(), SessionError> {
        let body = query.object_vec();
        send_body(
            &self.inner,
            Arc::from(body),
            false,
            false,
            Duration::from_secs(2),
        )
        .await?;
        Ok(())
    }
}

fn is_replay(inner: &SessionInner, msg_id: i64) -> bool {
    let Ok(mut stored) = inner.received_msg_ids.lock() else {
        return false;
    };
    if !stored.insert(msg_id) {
        return true;
    }
    if stored.len() > 2000 {
        let cutoff = stored.iter().nth(1000).copied();
        if let Some(cutoff) = cutoff {
            stored.retain(|value| *value >= cutoff);
        }
    }
    false
}

fn unix_time() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn store_future_salts(inner: &SessionInner, mut salts: Vec<FutureSalt>) {
    salts.sort_by_key(|salt| salt.valid_since);
    if let Ok(mut stored) = inner.future_salts.lock() {
        *stored = salts;
    }
}

fn promote_future_salt(inner: &SessionInner) {
    let now = unix_time();
    if let Ok(mut salts) = inner.future_salts.lock() {
        while salts
            .first()
            .is_some_and(|salt| salt.valid_since as i64 <= now)
        {
            let salt = salts.remove(0);
            inner.salt.store(salt.salt, Ordering::Relaxed);
            inner
                .salt_valid_until
                .store(salt.valid_until as i64, Ordering::Relaxed);
        }
    }
}

fn current_salt(inner: &SessionInner) -> i64 {
    promote_future_salt(inner);
    inner.salt.load(Ordering::Relaxed)
}

async fn flush_acks(inner: &Arc<SessionInner>) {
    let msg_ids = {
        let mut pending = inner.pending_acks.lock().await;
        if pending.is_empty() {
            return;
        }
        std::mem::take(&mut *pending)
    };
    let ack = crate::tl::generated::types::ctor::MsgsAck { msg_ids }.object_vec();
    let _ = send_body(inner, Arc::from(ack), false, false, Duration::from_secs(2)).await;
}

fn transport_failure(err: TransportError) -> SessionError {
    match err {
        TransportError::Closed => SessionError::ConnectionLost,
        other => other.into(),
    }
}

fn mark_closed(inner: &SessionInner, err: SessionError) {
    inner.closed.store(true, Ordering::Relaxed);
    if let Ok(mut updates) = inner.updates.lock() {
        *updates = None;
    }
    fail_all(inner, err);
}

fn complete(inner: &SessionInner, msg_id: i64, outcome: PendingResult) {
    if let Some((_, sender)) = inner.pending.remove(&msg_id) {
        let _ = sender.send(outcome);
    }
}

fn fail_all(inner: &SessionInner, err: SessionError) {
    let entries = inner
        .pending
        .iter()
        .map(|entry| *entry.key())
        .collect::<Vec<_>>();
    if entries.is_empty() {
        return;
    }
    let message = err.to_string();
    for msg_id in entries {
        if let Some((_, sender)) = inner.pending.remove(&msg_id) {
            let err = if message == SessionError::AuthKeyUnregistered.to_string() {
                SessionError::AuthKeyUnregistered
            } else if message == SessionError::Closed.to_string() {
                SessionError::Closed
            } else {
                SessionError::ConnectionLost
            };
            let _ = sender.send(Err(err));
        }
    }
}

fn next_seq_no(inner: &SessionInner, content_related: bool) -> i32 {
    loop {
        let current = inner.content_related_sent.load(Ordering::Relaxed);
        let seq = current.saturating_mul(2) + i32::from(content_related);
        let next = if content_related {
            current + 1
        } else {
            current
        };
        if inner
            .content_related_sent
            .compare_exchange(current, next, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
        {
            return seq;
        }
    }
}

async fn send_body(
    inner: &Arc<SessionInner>,
    body: Arc<[u8]>,
    content_related: bool,
    wait_response: bool,
    timeout: Duration,
) -> Result<Option<PendingResult>, SessionError> {
    if inner.closed.load(Ordering::Relaxed) {
        return Err(SessionError::Closed);
    }
    // MTProto requires outgoing message ids to reach the server in
    // monotonically increasing order. Generating the id before competing for
    // the writer can invert that order when two workers pipeline requests on
    // one lane; Telegram then silently drops the older message (or answers
    // MSG_REPEAT). Keep id allocation and the socket write in one critical
    // section. Encryption remains per-lane, so independent lanes still run in
    // parallel.
    let mut writer = inner.writer.lock().await;
    let msg_id = next_msg_id();
    let seq_no = next_seq_no(inner, content_related);
    let salt = current_salt(inner);

    let (sender, receiver) = oneshot::channel();
    if wait_response {
        inner.pending.insert(msg_id, sender);
    }

    let body_len = body.len();
    let body_owned = body;
    let session_id = inner.session_id;
    let auth_key = inner.auth_key;
    let auth_key_id = inner.auth_key_id;
    let packet = if body_len > 32 * 1024 {
        tokio::task::spawn_blocking(move || {
            pack_serialized(
                msg_id,
                seq_no,
                &body_owned,
                salt,
                &session_id,
                &auth_key,
                &auth_key_id,
            )
        })
        .await
        .map_err(|_| SessionError::CryptoTaskFailed)??
    } else {
        pack_serialized(
            msg_id,
            seq_no,
            &body_owned,
            salt,
            &session_id,
            &auth_key,
            &auth_key_id,
        )?
    };

    let send_result = tokio::time::timeout(timeout, writer.send(&packet)).await;
    drop(writer);
    match send_result {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            if wait_response {
                inner.pending.remove(&msg_id);
            }
            return Err(err.into());
        }
        Err(_) => {
            if wait_response {
                inner.pending.remove(&msg_id);
            }
            return Err(SessionError::Timeout);
        }
    }

    if !wait_response {
        return Ok(None);
    }
    match tokio::time::timeout(timeout, receiver).await {
        Ok(Ok(outcome)) => Ok(Some(outcome)),
        Ok(Err(_)) => {
            inner.pending.remove(&msg_id);
            Err(SessionError::ConnectionLost)
        }
        Err(_) => {
            inner.pending.remove(&msg_id);
            Err(SessionError::Timeout)
        }
    }
}
