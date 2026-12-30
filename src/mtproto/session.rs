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
use super::msg_id::{msg_id_replayed, next_msg_id, sync_msg_id};
use super::mtproto2::{MtprotoError, frame_plaintext, seal_frame, unpack};
use super::service::{
    ACK_CONTAINER_OVERHEAD, FutureSalt, ServiceBody, ServiceParseError, parse_future_salts_object,
    parse_rpc_error, parse_session_incoming, write_container_with_acks,
};
use super::transport::{
    ProxyConfig, TcpTransport, TcpTransportWriter, TransportError, TransportMode,
};
use crate::tl::{TlObject, TlRead};
use dashmap::DashMap;
use std::collections::BTreeSet;
use std::sync::atomic::{
    AtomicBool, AtomicI32, AtomicI64, AtomicUsize, Ordering};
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
    #[error("RPC outcome unknown; the server may have applied the request: {source}")]
    OutcomeUnknown {
        #[source]
        source: Box<SessionError>,
    },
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

impl SessionError {
    pub fn flood_wait(&self) -> Option<Duration> {
        let Self::Rpc { code: 420, message } = self else {
            return None;
        };
        let seconds = message
            .strip_prefix("FLOOD_WAIT_")
            .or_else(|| message.strip_prefix("FLOOD_PREMIUM_WAIT_"))?;
        if seconds.is_empty() || !seconds.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        Some(Duration::from_secs(seconds.parse().ok()?))
    }
}

type PendingResult = Result<bytes::Bytes, SessionError>;

/// Wire-order pipeline for outgoing frames. MTProto requires message ids to
/// reach the server in monotonically increasing order, so frames must be
/// written in ascending id sequence even when several lanes encrypt in
/// parallel. `next_msg_id` is strictly monotonic across threads, so the id
/// ordering itself is the required write order: lanes register a pending
/// slot, encrypt *outside* any lock, and whichever lane holds the head of the
/// queue drains every contiguous ready frame. Encryption of independent
/// requests therefore overlaps fully while the socket writes stay ordered.
struct WritePipe {
    writer: TcpTransportWriter,
    slots: std::collections::BTreeMap<i64, WriteSlot>,
    /// Intermediate mode frames carry their length prefix in the same
    /// buffer, enabling single-write sends. Other modes reuse the frame
    /// after the prefix.
    intermediate: bool,
}

enum WriteSlot {
    /// Id allocated; the owning lane is still serializing/encrypting.
    Pending,
    /// Fully sealed frame, ready to write.
    Ready { frame: Vec<u8> },
}

struct SessionInner {
    auth_key: [u8; 256],
    auth_key_id: [u8; 8],
    session_id: [u8; 8],
    salt: AtomicI64,
    content_related_sent: AtomicI32,
    closed: AtomicBool,
    // In-flight frame sends, used to decide whether parallel sealing can
    // overlap with other lanes at all.
    active_sends: AtomicUsize,
    write_pipe: Mutex<WritePipe>,
    pending: DashMap<i64, oneshot::Sender<PendingResult>>,
    /// Frames sent as a container, keyed by the container's own message id
    /// and pointing at the request inside. The server names the container
    /// when it rejects one, so this is how that reaches the waiting request.
    containers: DashMap<i64, i64>,
    /// Set when the server rejected a container on this session. From then
    /// on acknowledgements only travel in their own frames, as before.
    ack_containers_off: AtomicBool,
    updates: StdMutex<Option<broadcast::Sender<Vec<u8>>>>,
    pending_acks: StdMutex<Vec<i64>>,
    future_salts: StdMutex<Vec<FutureSalt>>,
    salt_valid_until: AtomicI64,
    future_salts_requested_at: AtomicI64,
    received_msg_ids: StdMutex<BTreeSet<i64>>,
    newest_server_time: AtomicI64,
}

struct OutgoingRequest<'a> {
    inner: &'a SessionInner,
    pending: Option<i64>,
    container: Option<i64>,
    writing: bool,
}

impl Drop for OutgoingRequest<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.pending {
            self.inner.pending.remove(&id);
        }
        if let Some(id) = self.container {
            self.inner.containers.remove(&id);
        }
        if self.writing {
            mark_closed(self.inner, SessionError::ConnectionLost);
        }
    }
}

/// Acknowledgements taken out of the queue to travel in the same frame as a
/// request. They go back into the queue when this is dropped, unless the
/// frame was written and the server did not reject it. That covers a failed
/// seal, a cancelled send and a rejected container with one rule.
struct CarriedAcks<'a> {
    inner: &'a SessionInner,
    msg_ids: Vec<i64>,
    ack_msg_id: i64,
    ack_seq_no: i32,
    delivered: bool,
}

impl Drop for CarriedAcks<'_> {
    fn drop(&mut self) {
        if self.delivered || self.msg_ids.is_empty() {
            return;
        }
        if let Ok(mut pending) = self.inner.pending_acks.lock() {
            pending.append(&mut self.msg_ids);
        }
    }
}

/// Requests with a body hint above this are sent on their own, so the frame
/// of an upload part is built exactly as it was before.
const ACK_CONTAINER_MAX_BODY_HINT: usize = 64 * 1024;

/// `msgs_ack` may list at most this many ids.
const MAX_ACKS_PER_MESSAGE: usize = 8192;

fn take_acks_to_carry(inner: &SessionInner) -> Vec<i64> {
    let Ok(mut pending) = inner.pending_acks.lock() else {
        return Vec::new();
    };
    if pending.len() <= MAX_ACKS_PER_MESSAGE {
        std::mem::take(&mut *pending)
    } else {
        pending.drain(..MAX_ACKS_PER_MESSAGE).collect()
    }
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
        let intermediate = mode == TransportMode::Intermediate;
        let (reader, writer) = transport.into_split();
        let (updates, _) = broadcast::channel(1024);
        let inner = Arc::new(SessionInner {
            auth_key: auth_key.key,
            auth_key_id: auth_key.key_id,
            session_id: random_bytes::<8>(),
            salt: AtomicI64::new(auth_key.server_salt),
            content_related_sent: AtomicI32::new(0),
            closed: AtomicBool::new(false),
            active_sends: AtomicUsize::new(0),
        write_pipe: Mutex::new(WritePipe {
                writer,
                slots: std::collections::BTreeMap::new(),
                intermediate,
            }),
            pending: DashMap::new(),
            containers: DashMap::new(),
            ack_containers_off: AtomicBool::new(false),
            updates: StdMutex::new(Some(updates)),
            pending_acks: StdMutex::new(Vec::new()),
            future_salts: StdMutex::new(Vec::new()),
            salt_valid_until: AtomicI64::new(0),
            future_salts_requested_at: AtomicI64::new(0),
            received_msg_ids: StdMutex::new(BTreeSet::new()),
            newest_server_time: AtomicI64::new(0),
        });
        let session = Self {
            inner: inner.clone(),
        };
        let reader_inner = inner.clone();
        // One task reads, decrypts and dispatches. Socket bytes arrive
        // through single cancellation-safe reads, so filling the buffer can
        // race decryption completions inside `select!` without ever dropping
        // half a frame, and small frames never pay an extra task hop.
        let frames = reader.into_frame_reader();
        let reader_task = tokio::spawn(async move {
            use futures::stream::StreamExt as _;
            type UnpackOutcome = Option<super::mtproto2::PlainMessage>;
            type UnpackFuture =
                std::pin::Pin<Box<dyn std::future::Future<Output = UnpackOutcome> + Send>>;
            let mut inflight: futures::stream::FuturesOrdered<UnpackFuture> =
                futures::stream::FuturesOrdered::new();
            let mut frames = frames;
            // Decryption of large frames runs on the blocking pool so lanes
            // pipeline across cores; `FuturesOrdered` keeps dispatch in exact
            // wire order regardless of completion order. Small frames decrypt
            // inline when polled, avoiding pool round-trip latency.
            const MAX_INFLIGHT: usize = 8;
            'outer: loop {
                if reader_inner.closed.load(Ordering::Relaxed) {
                    break;
                }
                // Dispatch whatever the buffer already holds before waiting
                // on the socket again; several frames often share one read.
                // Drain the buffer first so the offload decision can see the
                // whole batch: a frame that arrived alone decrypts inline,
                // while one in a batch overlaps its decryption with the
                // others through the blocking pool.
                let mut extracted_batch = Vec::new();
                while inflight.len() + extracted_batch.len() < MAX_INFLIGHT {
                    let Some(extracted) = frames.try_extract() else {
                        break;
                    };
                    extracted_batch.push(extracted);
                }
                for extracted in extracted_batch {
                    let packet = match extracted {
                        Ok(packet) => packet,
                        Err(err) => {
                            mark_closed(&reader_inner, transport_failure(err));
                            break 'outer;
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
                        break 'outer;
                    }
                    let session_id = reader_inner.session_id;
                    let auth_key = reader_inner.auth_key;
                    let auth_key_id = reader_inner.auth_key_id;
                    // Parallel decryption only pays when there is other
                    // work to overlap with. The decisive signal is how many
                    // invokes the application itself has outstanding: reader
                    // state cannot see it, since a pipelined lane's frame
                    // typically arrives only after the previous lane's frame
                    // completed. With several invokes awaiting responses the
                    // frame offloads to the blocking pool even when it arrives
                    // alone; a truly serial workload decrypts inline and skips
                    // the pool round trip.
                    let outstanding = reader_inner.pending.len();
                    let solo = outstanding <= 1 && inflight.is_empty();
                    if packet.len() >= 32 * 1024 && !solo {
                        let job: UnpackFuture = Box::pin(async move {
                            tokio::task::spawn_blocking(move || {
                                unpack(packet, &session_id, &auth_key, &auth_key_id).ok()
                            })
                            .await
                            .ok()
                            .flatten()
                        });
                        inflight.push_back(job);
                    } else {
                        let job: UnpackFuture = Box::pin(async move {
                            unpack(packet, &session_id, &auth_key, &auth_key_id).ok()
                        });
                        inflight.push_back(job);
                    }
                }
                tokio::select! {
                    filled = frames.fill(), if inflight.len() < MAX_INFLIGHT => {
                        if let Err(err) = filled {
                            if !reader_inner.closed.load(Ordering::Relaxed) {
                                mark_closed(&reader_inner, transport_failure(err));
                            }
                            break;
                        }
                    }
                    outcome = inflight.next(), if !inflight.is_empty() => {
                        let Some(unpacked) = outcome else {
                            continue;
                        };
                        let Some(plain) = unpacked else {
                            continue;
                        };
                        dispatch_plain(&reader_inner, plain).await;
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
        let mut bad_salt_retries = 0u8;
        let mut bad_msg_retries = 0u8;
        loop {
            // The query is serialized straight into the frame buffer, so the
            // payload is copied exactly once even for large media parts.
            let attempt = send_frame_request(
                &self.inner,
                |out| query.write_object(out),
                256,
                true,
                true,
                timeout,
            )
            .await;
            match attempt? {
                Some(Err(SessionError::BadServerSalt)) if bad_salt_retries < 4 => {
                    bad_salt_retries += 1;
                }
                Some(Err(SessionError::BadMsgNotification(code)))
                    if (16..=17).contains(&code) && bad_msg_retries < 2 =>
                {
                    bad_msg_retries += 1;
                }
                Some(result) => {
                    let result = result?;
                    if let Some((code, message)) = parse_rpc_error(&result)? {
                        return Err(SessionError::Rpc { code, message });
                    }
                    let mut cur = result.as_ref();
                    return Ok(R::read_body(&mut cur)?);
                }
                None => return Err(SessionError::ConnectionLost),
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
        self.invoke_serialized_bytes(body, content_related, timeout)
            .await
            .map(|body| body.to_vec())
    }

    /// Like [`Self::invoke_serialized_arc`], but returns the response as a
    /// view into the decrypted receive buffer instead of a fresh copy. Typed
    /// invokes parse straight out of it, which matters for file chunks where
    /// the response is up to a megabyte.
    pub async fn invoke_serialized_bytes(
        &self,
        body: Arc<[u8]>,
        content_related: bool,
        timeout: Duration,
    ) -> Result<bytes::Bytes, SessionError> {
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

    /// Invoke a request whose body is written straight into the frame
    /// plaintext instead of being serialized first and copied in. The writer
    /// must be reproducible: it can run once per retry attempt, always
    /// producing identical bytes. This is the zero-copy path for large
    /// request bodies such as upload parts — the only remaining copy of the
    /// payload is the unavoidable one into the frame itself.
    pub async fn invoke_writer_bytes<F>(
        &self,
        body_len_hint: usize,
        write_body: F,
        content_related: bool,
        timeout: Duration,
    ) -> Result<bytes::Bytes, SessionError>
    where
        F: Fn(&mut Vec<u8>) + Send + Sync,
    {
        if self.inner.closed.load(Ordering::Relaxed) {
            return Err(SessionError::Closed);
        }
        let mut bad_salt_retries = 0u8;
        let mut bad_msg_retries = 0u8;
        loop {
            match send_frame_request(
                &self.inner,
                &write_body,
                body_len_hint,
                content_related,
                true,
                timeout,
            )
            .await?
            {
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
        let Ok(mut pending) = inner.pending_acks.lock() else {
            return;
        };
        if pending.is_empty() {
            return;
        }
        std::mem::take(&mut *pending)
    };
    let ack = crate::tl::generated::types::ctor::MsgsAck { msg_ids }.object_vec();
    let _ = send_body(inner, Arc::from(ack), false, false, Duration::from_secs(2)).await;
}

async fn dispatch_plain(inner: &Arc<SessionInner>, plain: super::mtproto2::PlainMessage) {
    let messages = match parse_session_incoming(&plain) {
        Ok(messages) => messages,
        Err(_) => return,
    };
    let mut acks = Vec::new();
    for message in messages {
        let reference = inner.newest_server_time.load(Ordering::Relaxed);
        if msg_id_replayed(message.msg_id, reference) {
            tracing::warn!(msg_id = message.msg_id, "dropping replayed message outside the time window");
            continue;
        }
        inner
            .newest_server_time
            .fetch_max(message.msg_id >> 32, Ordering::Relaxed);
        if is_replay(inner, message.msg_id) {
            continue;
        }
        if message.seq_no % 2 != 0 {
            acks.push(message.msg_id);
        }
        match message.service {
            ServiceBody::RpcResult { req_msg_id, result } => {
                let outcome = match parse_rpc_error(&result) {
                    Ok(Some((code, message))) => Err(SessionError::Rpc { code, message }),
                    Ok(None) => Ok(result),
                    Err(err) => Err(err.into()),
                };
                complete(inner, req_msg_id, outcome);
            }
            ServiceBody::Pong { msg_id, .. } => {
                complete(inner, msg_id, Ok(message.body));
            }
            ServiceBody::BadMsgNotification {
                bad_msg_id,
                error_code,
            } => {
                if (16..=17).contains(&error_code) {
                    sync_msg_id(message.msg_id, error_code == 16);
                }
                complete(
                    inner,
                    rejected_request(inner, bad_msg_id),
                    Err(SessionError::BadMsgNotification(error_code)),
                );
            }
            ServiceBody::BadServerSalt {
                bad_msg_id,
                new_server_salt,
                ..
            } => {
                inner.salt.store(new_server_salt, Ordering::Relaxed);
                inner
                    .salt_valid_until
                    .store(unix_time() + 1800, Ordering::Relaxed);
                complete(
                    inner,
                    rejected_request(inner, bad_msg_id),
                    Err(SessionError::BadServerSalt),
                );
            }
            ServiceBody::NewSessionCreated { server_salt } => {
                inner.salt.store(server_salt, Ordering::Relaxed);
                inner
                    .salt_valid_until
                    .store(unix_time() + 1800, Ordering::Relaxed);
            }
            ServiceBody::Other => {
                if let Ok(updates) = inner.updates.lock() {
                    if let Some(sender) = updates.as_ref() {
                        let _ = sender.send(message.body.to_vec());
                    }
                }
            }
            ServiceBody::FutureSalts { salts } => {
                store_future_salts(inner, salts);
            }
            ServiceBody::MsgsAck => {}
        }
    }
    if !acks.is_empty() {
        let flush = match inner.pending_acks.lock() {
            Ok(mut pending) => {
                pending.extend(acks);
                pending.len() >= 10
            }
            Err(_) => false,
        };
        if flush {
            // The flush walks the whole ordered write pipeline; awaiting it
            // here would stall dispatch of whatever arrives behind it, so it
            // runs detached. Ack frames need no ordering against anything.
            let flush_inner = inner.clone();
            tokio::spawn(async move {
                flush_acks(&flush_inner).await;
            });
        }
    }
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

/// The request a rejection is about. A rejected container is named by its
/// own message id, which no caller waits on, so it is mapped to the request
/// it carried. Any other id is returned unchanged.
fn rejected_request(inner: &SessionInner, bad_msg_id: i64) -> i64 {
    inner
        .containers
        .get(&bad_msg_id)
        .map(|request| *request)
        .unwrap_or(bad_msg_id)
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
    // MTProto numbers messages as twice the count of content-related frames
    // plus one for content frames themselves. The count must advance at
    // allocation time: advancing it when the frame reaches the wire would
    // hand the same number to every lane that allocates before the first
    // write completes. Allocation happens under the pipe lock, so the wire
    // sequence is monotonic even though parity numbers may repeat across
    // consecutive non-content frames, which the protocol explicitly allows.
    if content_related {
        let allocated = inner.content_related_sent.fetch_add(1, Ordering::Relaxed);
        allocated.saturating_mul(2) + 1
    } else {
        inner
            .content_related_sent
            .load(Ordering::Relaxed)
            .saturating_mul(2)
    }
}

async fn drain_write_pipe(
    inner: &Arc<SessionInner>,
    pipe: &mut WritePipe,
    timeout: Duration,
) -> Result<(), SessionError> {
    loop {
        let ready = matches!(
            pipe.slots.first_key_value(),
            Some((_, WriteSlot::Ready { .. }))
        );
        if !ready {
            return Ok(());
        }
        let (_, slot) = pipe.slots.pop_first().expect("head slot exists");
        let WriteSlot::Ready { mut frame, .. } = slot else {
            unreachable!("head slot checked as ready");
        };
        // TCP does not expose how much of an interrupted frame reached the
        // peer, so a lane with a possibly partial frame can never be reused:
        // any write failure closes the session.
        // A stalled peer must not jam the lane forever: bound each frame
        // write. Timing out means an unknown byte count may have reached the
        // kernel, so the session is closed exactly as for a write error.
        let send = if pipe.intermediate {
            tokio::time::timeout(timeout, pipe.writer.send_preframed(&frame)).await
        } else {
            tokio::time::timeout(timeout, pipe.writer.send_abridged_preframed(&mut frame)).await
        };
        match send {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                let session_err = transport_failure(err);
                mark_closed(inner, session_err);
                return Err(SessionError::ConnectionLost);
            }
            Err(_) => {
                mark_closed(inner, SessionError::Timeout);
                return Err(SessionError::ConnectionLost);
            }
        }
    }
}

/// Remove a never-filled slot (sealing failed) and give the lanes behind it a
/// chance to drain.
async fn abort_write_slot(inner: &Arc<SessionInner>, msg_id: i64, timeout: Duration) {
    let mut pipe = inner.write_pipe.lock().await;
    pipe.slots.remove(&msg_id);
    let _ = drain_write_pipe(inner, &mut pipe, timeout).await;
}

/// Decrements the in-flight send counter when the send future resolves or is
/// dropped, whichever happens first.
struct SendCountGuard<'a> {
    inner: &'a SessionInner,
}

impl Drop for SendCountGuard<'_> {
    fn drop(&mut self) {
        self.inner.active_sends.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Send one frame and, when asked, wait for its response.
///
/// Acknowledgements that are waiting to go out ride along with a request in
/// the same frame instead of costing a frame of their own later. Nothing is
/// held back to make that happen: a request is sent the moment it is made,
/// with whatever acknowledgements exist at that instant, and with none it is
/// sent exactly as before. If the server ever rejects such a frame for a
/// reason other than the clock or the salt, the session stops building them
/// and the request is sent again on its own.
async fn send_frame_request<F>(
    inner: &Arc<SessionInner>,
    write_body: F,
    body_len_hint: usize,
    content_related: bool,
    wait_response: bool,
    timeout: Duration,
) -> Result<Option<PendingResult>, SessionError>
where
    F: Fn(&mut Vec<u8>),
{
    let carry_acks = content_related
        && wait_response
        && body_len_hint <= ACK_CONTAINER_MAX_BODY_HINT
        && !inner.ack_containers_off.load(Ordering::Relaxed);
    let (outcome, carried) = send_frame_attempt(
        inner,
        &write_body,
        body_len_hint,
        content_related,
        wait_response,
        carry_acks,
        timeout,
    )
    .await?;
    match outcome {
        Some(Err(SessionError::BadMsgNotification(code)))
            if carried && !(16..=17).contains(&code) =>
        {
            // The container experiment is over for this session either way.
            inner.ack_containers_off.store(true, Ordering::Relaxed);
            // Resending is only safe when the server could not have applied
            // the request: the 0x4x group is container decomposition, where
            // an invalid container is discarded whole. Code 20 in particular
            // means the server cannot say whether it was received, so a
            // fresh-id retry could apply a non-idempotent query twice —
            // surface it instead and let the caller decide.
            if !(64..=79).contains(&code) {
                tracing::warn!(
                    code,
                    "server rejected a request sent with acknowledgements; sending them separately from now on"
                );
                return Ok(outcome);
            }
            tracing::warn!(
                code,
                "server could not decompose a request sent with acknowledgements; sending them separately from now on"
            );
            let (outcome, _) = send_frame_attempt(
                inner,
                &write_body,
                body_len_hint,
                content_related,
                wait_response,
                false,
                timeout,
            )
            .await?;
            Ok(outcome)
        }
        outcome => Ok(outcome),
    }
}

/// One attempt at sending a frame. The flag in the result says whether the
/// frame carried acknowledgements.
#[allow(clippy::too_many_arguments)]
async fn send_frame_attempt<F>(
    inner: &Arc<SessionInner>,
    write_body: F,
    body_len_hint: usize,
    content_related: bool,
    wait_response: bool,
    carry_acks: bool,
    timeout: Duration,
) -> Result<(Option<PendingResult>, bool), SessionError>
where
    F: FnOnce(&mut Vec<u8>),
{
    if inner.closed.load(Ordering::Relaxed) {
        return Err(SessionError::Closed);
    }
    // The id is allocated while holding the pipe lock: allocation order and
    // insertion order then coincide exactly, so no lane can ever observe a
    // later id as the head of the queue while an earlier id is still
    // unregistered. Without this a descheduled lane could register its older
    // id only after a newer frame had already drained, violating the wire
    // order MTProto requires. Lanes encrypt in parallel outside the lock and
    // whoever holds the head of the queue drains every contiguous ready
    // frame, which keeps both ordering and pipelining.
    inner.active_sends.fetch_add(1, Ordering::Relaxed);
    let _send_guard = SendCountGuard { inner };
    let salt = current_salt(inner);
    let session_id = inner.session_id;
    let auth_key = inner.auth_key;
    let auth_key_id = inner.auth_key_id;
    // `msg_id` is the id of the frame and the key of its write slot.
    // `request_id` is the id a response will name; the two differ only when
    // the request travels inside a container.
    let (msg_id, seq_no, request_id, request_seq_no, mut carried, solo) = {
        let mut pipe = inner.write_pipe.lock().await;
        if inner.closed.load(Ordering::Relaxed) {
            return Err(SessionError::Closed);
        }
        let acks = if carry_acks {
            take_acks_to_carry(inner)
        } else {
            Vec::new()
        };
        // Both counters are taken under the lock so their wire order can
        // never invert between lanes, whatever the scheduler does.
        let (msg_id, seq_no, request_id, request_seq_no, carried) = if acks.is_empty() {
            let msg_id = next_msg_id();
            let seq_no = next_seq_no(inner, content_related);
            (msg_id, seq_no, msg_id, seq_no, None)
        } else {
            // A container must have a higher id than everything inside it,
            // so the three ids are taken in the order the server expects:
            // the acknowledgement, the request, then the container. They are
            // consecutive allocations under the lock, so no other lane can
            // slot a frame between them and the container's id orders this
            // frame against its neighbours just as a plain id would.
            let ack_msg_id = next_msg_id();
            let ack_seq_no = next_seq_no(inner, false);
            let request_id = next_msg_id();
            let request_seq_no = next_seq_no(inner, content_related);
            let msg_id = next_msg_id();
            let seq_no = next_seq_no(inner, false);
            let carried = CarriedAcks {
                inner: inner.as_ref(),
                msg_ids: acks,
                ack_msg_id,
                ack_seq_no,
                delivered: false,
            };
            (msg_id, seq_no, request_id, request_seq_no, Some(carried))
        };
        pipe.slots.insert(msg_id, WriteSlot::Pending);
        // Parallel sealing only pays when other lanes exist to overlap with;
        // a solo lane would pay the blocking pool round trip for nothing.
        // Slot occupancy cannot measure that (lanes mid-seal have already
        // registered and would look absent), so use the live send counter.
        let solo = inner.active_sends.load(Ordering::Relaxed) <= 1;
        (msg_id, seq_no, request_id, request_seq_no, carried, solo)
    };
    let with_acks = carried.is_some();

    let frame = match &carried {
        None => frame_plaintext(msg_id, seq_no, salt, &session_id, body_len_hint, write_body),
        Some(acks) => frame_plaintext(
            msg_id,
            seq_no,
            salt,
            &session_id,
            body_len_hint + ACK_CONTAINER_OVERHEAD + 8 * acks.msg_ids.len(),
            |out| {
                write_container_with_acks(
                    out,
                    acks.ack_msg_id,
                    acks.ack_seq_no,
                    &acks.msg_ids,
                    request_id,
                    request_seq_no,
                    write_body,
                )
            },
        ),
    };
    let sealed = if frame.len() > 32 * 1024 && !solo {
        let job = tokio::task::spawn_blocking(move || seal_frame(frame, &auth_key, &auth_key_id));
        match job.await {
            Ok(Ok(frame)) => frame,
            Ok(Err(err)) => {
                abort_write_slot(inner, msg_id, timeout).await;
                return Err(err.into());
            }
            Err(_) => {
                abort_write_slot(inner, msg_id, timeout).await;
                return Err(SessionError::CryptoTaskFailed);
            }
        }
    } else {
        match seal_frame(frame, &auth_key, &auth_key_id) {
            Ok(frame) => frame,
            Err(err) => {
                abort_write_slot(inner, msg_id, timeout).await;
                return Err(err.into());
            }
        }
    };

    let mut request = OutgoingRequest {
        inner,
        pending: None,
        container: None,
        writing: false,
    };
    if inner.closed.load(Ordering::Relaxed) {
        abort_write_slot(inner, msg_id, timeout).await;
        return Err(SessionError::Closed);
    }
    let receiver = if wait_response {
        let (sender, receiver) = oneshot::channel();
        inner.pending.insert(request_id, sender);
        request.pending = Some(request_id);
        if with_acks {
            inner.containers.insert(msg_id, request_id);
            request.container = Some(msg_id);
        }
        Some(receiver)
    } else {
        None
    };

    request.writing = true;
    let write_result = {
        let mut pipe = inner.write_pipe.lock().await;
        pipe.slots
            .insert(msg_id, WriteSlot::Ready { frame: sealed });
        drain_write_pipe(inner, &mut pipe, timeout).await
    };
    request.writing = false;
    write_result?;
    // The frame is on the wire. From here the acknowledgements only go back
    // into the queue if the server says it threw the frame away.
    if let Some(acks) = carried.as_mut() {
        acks.delivered = true;
    }

    let Some(receiver) = receiver else {
        return Ok((None, with_acks));
    };
    match tokio::time::timeout(timeout, receiver).await {
        Ok(Ok(outcome)) => {
            if matches!(
                outcome,
                Err(SessionError::BadServerSalt | SessionError::BadMsgNotification(_))
            ) {
                if let Some(acks) = carried.as_mut() {
                    acks.delivered = false;
                }
            }
            Ok((Some(outcome), with_acks))
        }
        Ok(Err(_)) => Err(SessionError::ConnectionLost),
        Err(_) => Err(SessionError::Timeout),
    }
}

async fn send_body(
    inner: &Arc<SessionInner>,
    body: Arc<[u8]>,
    content_related: bool,
    wait_response: bool,
    timeout: Duration,
) -> Result<Option<PendingResult>, SessionError> {
    let body_len = body.len();
    send_frame_request(
        inner,
        |out| out.extend_from_slice(&body),
        body_len,
        content_related,
        wait_response,
        timeout,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mtproto::transport::TcpTransportReader;
    use tokio::net::TcpStream;

    struct LoopbackFixture {
        inner: Arc<SessionInner>,
        _reader: TcpTransportReader,
        socket: TcpStream,
        marker_read: bool,
    }

    async fn loopback_fixture() -> LoopbackFixture {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let port = listener.local_addr().expect("listener address").port();
        let connect = tokio::spawn(async move {
            TcpTransport::connect("127.0.0.1", port, TransportMode::Abridged).await
        });
        let (socket, _) = listener.accept().await.expect("accept loopback connection");
        let transport = connect
            .await
            .expect("join loopback connect")
            .expect("connect loopback transport");
        let (reader, writer) = transport.into_split();
        let (updates, _) = broadcast::channel(1);
        let inner = Arc::new(SessionInner {
            active_sends: AtomicUsize::new(0),
            auth_key: [7; 256],
            auth_key_id: [9; 8],
            session_id: [3; 8],
            salt: AtomicI64::new(1),
            content_related_sent: AtomicI32::new(0),
            closed: AtomicBool::new(false),
            write_pipe: Mutex::new(WritePipe {
                writer,
                slots: std::collections::BTreeMap::new(),
                intermediate: false,
            }),
            pending: DashMap::new(),
            containers: DashMap::new(),
            ack_containers_off: AtomicBool::new(false),
            updates: StdMutex::new(Some(updates)),
            pending_acks: StdMutex::new(Vec::new()),
            future_salts: StdMutex::new(Vec::new()),
            salt_valid_until: AtomicI64::new(0),
            future_salts_requested_at: AtomicI64::new(0),
            received_msg_ids: StdMutex::new(BTreeSet::new()),
            newest_server_time: AtomicI64::new(0),
        });
        LoopbackFixture {
            inner,
            _reader: reader,
            socket,
            marker_read: false,
        }
    }

    #[test]
    fn flood_wait_parses_only_strict_known_420_names() {
        let wait = SessionError::Rpc {
            code: 420,
            message: "FLOOD_WAIT_12".into(),
        };
        assert_eq!(wait.flood_wait(), Some(Duration::from_secs(12)));
        let premium = SessionError::Rpc {
            code: 420,
            message: "FLOOD_PREMIUM_WAIT_7".into(),
        };
        assert_eq!(premium.flood_wait(), Some(Duration::from_secs(7)));

        for message in [
            "FLOOD_WAIT_",
            "FLOOD_WAIT_1x",
            "FLOOD_WAIT_-1",
            "FLOOD_WAIT_ABC",
        ] {
            let error = SessionError::Rpc {
                code: 420,
                message: message.into(),
            };
            assert_eq!(error.flood_wait(), None, "{message}");
        }
        let wrong_code = SessionError::Rpc {
            code: 400,
            message: "FLOOD_WAIT_12".into(),
        };
        assert_eq!(wrong_code.flood_wait(), None);
    }

    #[tokio::test]
    async fn outgoing_guard_drop_handles_write_and_response_phases() {
        let fixture = loopback_fixture().await;
        let (sender, _receiver) = oneshot::channel();
        fixture.inner.pending.insert(41, sender);
        let request = OutgoingRequest {
            inner: fixture.inner.as_ref(),
            pending: Some(41),
            container: None,
            writing: true,
        };
        drop(request);
        assert!(fixture.inner.pending.is_empty());
        assert!(fixture.inner.closed.load(Ordering::Relaxed));

        let fixture = loopback_fixture().await;
        let (sender, _receiver) = oneshot::channel();
        fixture.inner.pending.insert(42, sender);
        let request = OutgoingRequest {
            inner: fixture.inner.as_ref(),
            pending: Some(42),
            container: None,
            writing: false,
        };
        drop(request);
        assert!(fixture.inner.pending.is_empty());
        assert!(!fixture.inner.closed.load(Ordering::Relaxed));
    }

    use crate::mtproto::mtproto2::PlainMessage;

    // ping#7abe77ec ping_id:long
    const REQUEST: [u8; 12] = [0xec, 0x77, 0xbe, 0x7a, 5, 0, 0, 0, 0, 0, 0, 0];

    /// Read the next frame the session wrote and decrypt it the way the
    /// server would.
    async fn read_sent(fixture: &mut LoopbackFixture) -> PlainMessage {
        use tokio::io::AsyncReadExt as _;
        let socket = &mut fixture.socket;
        if !fixture.marker_read {
            let mut marker = [0u8; 1];
            socket.read_exact(&mut marker).await.expect("transport marker");
            assert_eq!(marker[0], 0xef);
            fixture.marker_read = true;
        }
        let mut first = [0u8; 1];
        socket.read_exact(&mut first).await.expect("frame length");
        let words = if first[0] < 0x7f {
            first[0] as usize
        } else {
            let mut rest = [0u8; 3];
            socket.read_exact(&mut rest).await.expect("long frame length");
            u32::from_le_bytes([rest[0], rest[1], rest[2], 0]) as usize
        };
        let mut packet = vec![0u8; words * 4];
        socket.read_exact(&mut packet).await.expect("frame");
        assert_eq!(packet[..8], fixture.inner.auth_key_id);
        let msg_key: [u8; 16] = packet[8..24].try_into().unwrap();
        let (key, iv) = crate::mtproto::mtproto2::kdf(&fixture.inner.auth_key, &msg_key, true);
        crate::mtproto::crypto::ige256_decrypt_inplace(&mut packet[24..], &key, &iv)
            .expect("decrypt frame");
        let plain = &packet[24..];
        assert_eq!(plain[8..16], fixture.inner.session_id);
        let msg_id = i64::from_le_bytes(plain[16..24].try_into().unwrap());
        let seq_no = i32::from_le_bytes(plain[24..28].try_into().unwrap());
        let len = i32::from_le_bytes(plain[28..32].try_into().unwrap()) as usize;
        PlainMessage {
            msg_id,
            seq_no,
            body: bytes::Bytes::copy_from_slice(&plain[32..32 + len]),
        }
    }

    type Sent = JoinHandle<Result<Option<PendingResult>, SessionError>>;

    fn send_request(fixture: &LoopbackFixture, body_len_hint: usize) -> Sent {
        let inner = fixture.inner.clone();
        tokio::spawn(async move {
            send_frame_request(
                &inner,
                |out: &mut Vec<u8>| out.extend_from_slice(&REQUEST),
                body_len_hint,
                true,
                true,
                Duration::from_secs(5),
            )
            .await
        })
    }

    fn queue_acks(fixture: &LoopbackFixture, msg_ids: &[i64]) {
        fixture
            .inner
            .pending_acks
            .lock()
            .unwrap()
            .extend_from_slice(msg_ids);
    }

    fn queued_acks(fixture: &LoopbackFixture) -> Vec<i64> {
        fixture.inner.pending_acks.lock().unwrap().clone()
    }

    fn server_message(body: Vec<u8>) -> PlainMessage {
        PlainMessage {
            msg_id: (unix_time() << 32) | 1,
            seq_no: 0,
            body: bytes::Bytes::from(body),
        }
    }

    #[tokio::test]
    async fn waiting_acks_travel_in_the_same_frame_as_a_request() {
        let mut fixture = loopback_fixture().await;
        queue_acks(&fixture, &[1001, 1002]);
        let sent = send_request(&fixture, REQUEST.len());

        let frame = read_sent(&mut fixture).await;
        let messages = parse_session_incoming(&frame).expect("container parses");
        assert_eq!(messages.len(), 2);
        let (ack, request) = (&messages[0], &messages[1]);
        assert!(matches!(ack.service, ServiceBody::MsgsAck));
        let expected_ack = crate::tl::generated::types::ctor::MsgsAck {
            msg_ids: vec![1001, 1002],
        }
        .object_vec();
        assert_eq!(ack.body[..], expected_ack[..]);
        assert_eq!(request.body[..], REQUEST[..]);

        // Inner ids rise and the container has the highest one. Only the
        // request counts as content.
        assert!(ack.msg_id < request.msg_id);
        assert!(request.msg_id < frame.msg_id);
        assert_eq!((ack.seq_no, request.seq_no, frame.seq_no), (0, 1, 2));

        // The caller waits on the request, and the container points at it.
        assert!(fixture.inner.pending.contains_key(&request.msg_id));
        assert!(!fixture.inner.pending.contains_key(&frame.msg_id));
        assert_eq!(rejected_request(&fixture.inner, frame.msg_id), request.msg_id);
        assert!(queued_acks(&fixture).is_empty());

        complete(
            &fixture.inner,
            request.msg_id,
            Ok(bytes::Bytes::from_static(b"done")),
        );
        let outcome = sent.await.unwrap().unwrap().unwrap().unwrap();
        assert_eq!(&outcome[..], b"done");
        assert!(queued_acks(&fixture).is_empty());
        assert!(fixture.inner.containers.is_empty());
        assert!(fixture.inner.pending.is_empty());
    }

    #[tokio::test]
    async fn requests_are_sent_plain_when_acks_do_not_apply() {
        let mut fixture = loopback_fixture().await;

        // Nothing to acknowledge.
        let sent = send_request(&fixture, REQUEST.len());
        let frame = read_sent(&mut fixture).await;
        assert_eq!(frame.body[..], REQUEST[..]);
        assert_eq!(frame.seq_no, 1);
        assert!(fixture.inner.containers.is_empty());
        complete(&fixture.inner, frame.msg_id, Ok(bytes::Bytes::new()));
        sent.await.unwrap().unwrap();

        // A body declared as large keeps its own frame.
        queue_acks(&fixture, &[2001]);
        let sent = send_request(&fixture, ACK_CONTAINER_MAX_BODY_HINT + 1);
        let frame = read_sent(&mut fixture).await;
        assert_eq!(frame.body[..], REQUEST[..]);
        assert_eq!(queued_acks(&fixture), vec![2001]);
        complete(&fixture.inner, frame.msg_id, Ok(bytes::Bytes::new()));
        sent.await.unwrap().unwrap();

        // A frame nobody waits on is not used to carry them either.
        send_body(
            &fixture.inner,
            Arc::from(&REQUEST[..]),
            false,
            false,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let frame = read_sent(&mut fixture).await;
        assert_eq!(frame.body[..], REQUEST[..]);
        assert_eq!(queued_acks(&fixture), vec![2001]);
    }

    #[tokio::test]
    async fn bad_salt_for_the_container_reaches_the_request_and_requeues_acks() {
        let mut fixture = loopback_fixture().await;
        queue_acks(&fixture, &[3001, 3002]);
        let sent = send_request(&fixture, REQUEST.len());
        let frame = read_sent(&mut fixture).await;

        // The server names the container, not the request inside it.
        let mut body = crate::mtproto::service::BAD_SERVER_SALT.to_le_bytes().to_vec();
        body.extend_from_slice(&frame.msg_id.to_le_bytes());
        body.extend_from_slice(&frame.seq_no.to_le_bytes());
        body.extend_from_slice(&48i32.to_le_bytes());
        body.extend_from_slice(&77i64.to_le_bytes());
        dispatch_plain(&fixture.inner, server_message(body)).await;

        let outcome = sent.await.unwrap().unwrap().unwrap();
        assert!(matches!(outcome, Err(SessionError::BadServerSalt)));
        assert_eq!(fixture.inner.salt.load(Ordering::Relaxed), 77);
        // The frame was thrown away, so the acknowledgements are owed again.
        assert_eq!(queued_acks(&fixture), vec![3001, 3002]);
        assert!(fixture.inner.containers.is_empty());
        assert!(!fixture.inner.ack_containers_off.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn rejected_container_is_resent_plain_and_not_tried_again() {
        let mut fixture = loopback_fixture().await;
        queue_acks(&fixture, &[4001]);
        let sent = send_request(&fixture, REQUEST.len());
        let frame = read_sent(&mut fixture).await;
        assert_eq!(parse_session_incoming(&frame).unwrap().len(), 2);

        // bad_msg_notification 64: invalid container.
        let mut body = crate::mtproto::service::BAD_MSG_NOTIFICATION
            .to_le_bytes()
            .to_vec();
        body.extend_from_slice(&frame.msg_id.to_le_bytes());
        body.extend_from_slice(&frame.seq_no.to_le_bytes());
        body.extend_from_slice(&64i32.to_le_bytes());
        dispatch_plain(&fixture.inner, server_message(body)).await;

        // The same request goes out again on its own.
        let retry = read_sent(&mut fixture).await;
        assert_eq!(retry.body[..], REQUEST[..]);
        assert!(retry.msg_id > frame.msg_id);
        assert!(fixture.inner.ack_containers_off.load(Ordering::Relaxed));
        assert_eq!(queued_acks(&fixture), vec![4001]);
        complete(
            &fixture.inner,
            retry.msg_id,
            Ok(bytes::Bytes::from_static(b"ok")),
        );
        let outcome = sent.await.unwrap().unwrap().unwrap().unwrap();
        assert_eq!(&outcome[..], b"ok");

        // Later requests on this session leave the acknowledgements alone.
        let sent = send_request(&fixture, REQUEST.len());
        let frame = read_sent(&mut fixture).await;
        assert_eq!(frame.body[..], REQUEST[..]);
        assert_eq!(queued_acks(&fixture), vec![4001]);
        complete(&fixture.inner, frame.msg_id, Ok(bytes::Bytes::new()));
        sent.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn uncertain_container_rejection_surfaces_without_resending() {
        // bad_msg_notification 20: the server cannot say whether the message
        // was received. Resending with a fresh id could apply a
        // non-idempotent query twice, so the error must reach the caller
        // and nothing may go back on the wire.
        let mut fixture = loopback_fixture().await;
        queue_acks(&fixture, &[6001]);
        let sent = send_request(&fixture, REQUEST.len());
        let frame = read_sent(&mut fixture).await;
        assert_eq!(parse_session_incoming(&frame).unwrap().len(), 2);

        let mut body = crate::mtproto::service::BAD_MSG_NOTIFICATION
            .to_le_bytes()
            .to_vec();
        body.extend_from_slice(&frame.msg_id.to_le_bytes());
        body.extend_from_slice(&frame.seq_no.to_le_bytes());
        body.extend_from_slice(&20i32.to_le_bytes());
        dispatch_plain(&fixture.inner, server_message(body)).await;

        let outcome = sent.await.unwrap().unwrap().unwrap();
        assert!(matches!(outcome, Err(SessionError::BadMsgNotification(20))));
        // The session still stops building containers, and the acks of a
        // frame the server threw away are owed again — but no retry frame
        // was written: the read above was the only send.
        assert!(fixture.inner.ack_containers_off.load(Ordering::Relaxed));
        assert_eq!(queued_acks(&fixture), vec![6001]);
    }

    #[tokio::test]
    async fn carried_acks_return_to_the_queue_unless_delivered() {
        let fixture = loopback_fixture().await;
        let dropped = CarriedAcks {
            inner: fixture.inner.as_ref(),
            msg_ids: vec![5001, 5002],
            ack_msg_id: 4,
            ack_seq_no: 0,
            delivered: false,
        };
        drop(dropped);
        assert_eq!(queued_acks(&fixture), vec![5001, 5002]);

        let delivered = CarriedAcks {
            inner: fixture.inner.as_ref(),
            msg_ids: vec![5003],
            ack_msg_id: 8,
            ack_seq_no: 0,
            delivered: true,
        };
        drop(delivered);
        assert_eq!(queued_acks(&fixture), vec![5001, 5002]);
    }
}
