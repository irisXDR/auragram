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

use crate::methods::messages::{TextReply, send_as_input, text_reply_input};
use crate::{Client, ClientError};
use crate::mtproto::RetryPolicy;
use crate::mtproto::session::SessionError;
use crate::tl::TlObject;
use crate::tl::generated::{functions, types};
use crate::tl::primitives::TlBytes;
use bytes::Bytes;
use md5::{Digest, Md5};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinSet;

pub(crate) mod upload_pacer;

pub const UPLOAD_PART_SIZE: usize = 512 * 1024;
const SMALL_UPLOAD_LIMIT: u64 = 10 * 1024 * 1024;
pub const DOWNLOAD_CHUNK_SIZE: usize = 1024 * 1024;
pub const DEFAULT_WORKERS: usize = 16;

#[derive(Debug, Error)]
pub enum TransferError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Tl(#[from] crate::tl::TlError),
    #[error("upload part was rejected")]
    UploadRejected,
    #[error("download returned an unexpected CDN redirect")]
    CdnRedirect,
    #[error("CDN chunk hash validation failed")]
    CdnHashMismatch,
    #[error("download chunk was short: offset={offset} expected={expected} actual={actual}")]
    ShortChunk {
        offset: u64,
        expected: usize,
        actual: usize,
    },
    #[error("download stream ended with {remaining} bytes missing")]
    IncompleteDownload { remaining: u64 },
    #[error("join error")]
    Join,
    #[error("file reference expired")]
    FileReferenceExpired,
    #[error("unexpected Telegram response")]
    UnexpectedResponse,
}

#[derive(Debug, Clone)]
pub struct TransferOptions {
    pub workers: usize,
    pub pool_size: Option<usize>,
    /// Upload part size. It must be a nonzero multiple of 1 KiB and evenly
    /// divide Telegram's 512 KiB upload part size.
    pub part_size: usize,
    /// Download chunk size. It must be a nonzero multiple of 4 KiB that divides
    /// 1 MiB. Smaller sizes request direct downloads without CDN redirects.
    pub chunk_size: usize,
    pub timeout: Duration,
    pub memory_gate: Option<MemoryGate>,
    pub priority: bool,
}

impl Default for TransferOptions {
    fn default() -> Self {
        Self {
            workers: DEFAULT_WORKERS,
            pool_size: None,
            part_size: UPLOAD_PART_SIZE,
            chunk_size: DOWNLOAD_CHUNK_SIZE,
            timeout: Duration::from_secs(60),
            memory_gate: None,
            priority: false,
        }
    }
}

/// Process-wide chunk-level memory gate. Instead of admitting or rejecting
/// whole downloads, every chunk fetch across every stream competes for a
/// bounded pool of chunk slots: under load all streams interleave and stall
/// evenly rather than some downloads waiting idle for capacity. A reserved
/// premium pool gives priority traffic headroom that free traffic can never
/// consume, so premium chunk fetches practically never wait.
#[derive(Clone, Debug)]
pub struct MemoryGate {
    shared: Arc<Semaphore>,
    premium: Arc<Semaphore>,
}

#[derive(Debug)]
pub enum GatePermit {
    Shared(tokio::sync::OwnedSemaphorePermit),
    Premium(tokio::sync::OwnedSemaphorePermit),
}

impl MemoryGate {
    /// `shared_chunks` slots are available to all traffic; `premium_chunks`
    /// additional slots are reserved for priority streams.
    /// The gate bounds pending chunk payloads up to the stream's ordered
    /// output queue. For mixed sizes, use the largest configured chunk size
    /// when estimating plaintext bytes; output queues are separate.
    pub fn new(shared_chunks: usize, premium_chunks: usize) -> Self {
        Self {
            shared: Arc::new(Semaphore::new(shared_chunks.max(1))),
            premium: Arc::new(Semaphore::new(premium_chunks.max(1))),
        }
    }

    async fn acquire(&self, priority: bool) -> GatePermit {
        if priority {
            // Race the reserved pool against the shared one: a premium lane
            // must wake for whichever slot frees first instead of queueing
            // behind free traffic when its reserve is momentarily full.
            // Both acquires are cancel-safe, so the loser future can simply
            // be dropped.
            let premium = self.premium.clone();
            let shared = self.shared.clone();
            tokio::select! {
                permit = premium.acquire_owned() => {
                    if let Ok(permit) = permit {
                        return GatePermit::Premium(permit);
                    }
                }
                permit = shared.acquire_owned() => {
                    if let Ok(permit) = permit {
                        return GatePermit::Shared(permit);
                    }
                }
            }
        }
        match self.shared.clone().acquire_owned().await {
            Ok(permit) => GatePermit::Shared(permit),
            // The semaphore lives for the process lifetime; a closed gate is
            // unrecoverable and treated as no contention rather than panic.
            Err(_) => GatePermit::Shared(
                Arc::new(Semaphore::new(1))
                    .try_acquire_owned()
                    .expect("fresh semaphore has permits"),
            ),
        }
    }
}

fn upload_part_count(size: u64, part_size: usize) -> Result<i32, ClientError> {
    if size == 0 {
        return Err(ClientError::InvalidArgument("cannot upload an empty file"));
    }
    if part_size == 0 || part_size % 1024 != 0 || UPLOAD_PART_SIZE % part_size != 0 {
        return Err(ClientError::InvalidArgument(
            "upload part size must be a multiple of 1 KiB and divide 512 KiB",
        ));
    }
    i32::try_from(size.div_ceil(part_size as u64))
        .map_err(|_| ClientError::InvalidArgument("upload requires too many parts"))
}

#[derive(Debug, Clone)]
pub struct UploadedFile {
    pub input_file: types::InputFile,
    pub size: u64,
    pub parts: i32,
}

/// A snapshot of an upload's acknowledged payload bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UploadProgress {
    /// Bytes in parts that Telegram has acknowledged.
    pub uploaded_bytes: u64,
    /// The total file size in bytes.
    pub total_bytes: u64,
}

type TransferProgressCallback<'a> = &'a mut (dyn FnMut(u64, u64) + Send);

struct TransferProgressReporter<'a> {
    callback: TransferProgressCallback<'a>,
    bytes: watch::Sender<u64>,
    updates: watch::Receiver<u64>,
}

impl<'a> TransferProgressReporter<'a> {
    fn new(callback: TransferProgressCallback<'a>) -> Self {
        let (bytes, updates) = watch::channel(0);
        Self {
            callback,
            bytes,
            updates,
        }
    }
}

#[derive(Clone)]
enum UploadSource {
    File(PathBuf),
    Bytes(Bytes),
}

enum UploadReader {
    File(tokio::fs::File),
    Bytes(Bytes),
}

impl UploadSource {
    async fn open(self) -> std::io::Result<UploadReader> {
        match self {
            Self::File(path) => Ok(UploadReader::File(tokio::fs::File::open(path).await?)),
            Self::Bytes(bytes) => Ok(UploadReader::Bytes(bytes)),
        }
    }
}

impl UploadReader {
    async fn read_part(&mut self, offset: u64, len: usize) -> std::io::Result<TlBytes> {
        match self {
            Self::File(file) => {
                let mut bytes = vec![0; len];
                file.seek(std::io::SeekFrom::Start(offset)).await?;
                file.read_exact(&mut bytes).await?;
                Ok(TlBytes(bytes))
            }
            Self::Bytes(bytes) => {
                let start = usize::try_from(offset).ok();
                let part = start.and_then(|start| {
                    let end = start.checked_add(len)?;
                    bytes.get(start..end)
                });
                part.map(TlBytes::from).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "upload part is outside the source",
                    )
                })
            }
        }
    }
}

struct UploadPlan {
    source: UploadSource,
    size: u64,
    parts: i32,
    checksum: Option<String>,
}

impl UploadPlan {
    async fn from_file(path: &Path, part_size: usize) -> Result<Self, TransferError> {
        let mut file = tokio::fs::File::open(path).await?;
        let size = file.metadata().await?.len();
        let parts = upload_part_count(size, part_size)?;
        let checksum = if size <= SMALL_UPLOAD_LIMIT {
            let mut hasher = Md5::new();
            let mut remaining = size;
            let mut buffer = vec![0; remaining.min(1024 * 1024) as usize];
            while remaining > 0 {
                let len = remaining.min(buffer.len() as u64) as usize;
                file.read_exact(&mut buffer[..len]).await?;
                hasher.update(&buffer[..len]);
                remaining -= len as u64;
            }
            Some(hex::encode(hasher.finalize()))
        } else {
            None
        };
        Ok(Self {
            source: UploadSource::File(path.to_path_buf()),
            size,
            parts,
            checksum,
        })
    }

    fn from_bytes(bytes: Bytes, part_size: usize) -> Result<Self, ClientError> {
        let size = bytes.len() as u64;
        let parts = upload_part_count(size, part_size)?;
        let checksum = (size <= SMALL_UPLOAD_LIMIT).then(|| hex::encode(Md5::digest(&bytes)));
        Ok(Self {
            source: UploadSource::Bytes(bytes),
            size,
            parts,
            checksum,
        })
    }
}

/// Upload a local file without sending a message.
///
/// Pass the result to a helper such as [`send_uploaded_document_to_with_caption`].
/// The file must not be modified while the upload is in progress.
pub async fn upload_file(
    client: Arc<Client>,
    path: impl AsRef<Path>,
    file_name: String,
    options: TransferOptions,
) -> Result<UploadedFile, TransferError> {
    let plan = UploadPlan::from_file(path.as_ref(), options.part_size).await?;
    upload_prepared(client, plan, file_name, options, None).await
}

/// Upload in-memory bytes without writing a temporary file or sending a message.
///
/// Workers share the source buffer. Pass a `Vec<u8>` to transfer ownership
/// or a [`Bytes`] value to share a buffer you already hold. The result works
/// with the same send helpers as [`upload_file`].
pub async fn upload_bytes(
    client: Arc<Client>,
    bytes: impl Into<Bytes>,
    file_name: String,
    options: TransferOptions,
) -> Result<UploadedFile, TransferError> {
    let plan = UploadPlan::from_bytes(bytes.into(), options.part_size)?;
    upload_prepared(client, plan, file_name, options, None).await
}

/// Upload a local file and report acknowledged bytes.
///
/// The callback runs serially as part of the upload future. Updates can be
/// coalesced; a successful upload reports the full size exactly once. Keep
/// the callback brief, and drop the upload future to cancel. As with
/// [`upload_file`], the file must not change during upload.
pub async fn upload_file_with_progress(
    client: Arc<Client>,
    path: impl AsRef<Path>,
    file_name: String,
    options: TransferOptions,
    mut progress: impl FnMut(UploadProgress) + Send,
) -> Result<UploadedFile, TransferError> {
    let plan = UploadPlan::from_file(path.as_ref(), options.part_size).await?;
    let mut callback = |uploaded_bytes, total_bytes| {
        progress(UploadProgress {
            uploaded_bytes,
            total_bytes,
        })
    };
    upload_prepared(client, plan, file_name, options, Some(&mut callback)).await
}

/// Upload an in-memory buffer with the progress behavior of
/// [`upload_file_with_progress`].
pub async fn upload_bytes_with_progress(
    client: Arc<Client>,
    bytes: impl Into<Bytes>,
    file_name: String,
    options: TransferOptions,
    mut progress: impl FnMut(UploadProgress) + Send,
) -> Result<UploadedFile, TransferError> {
    let plan = UploadPlan::from_bytes(bytes.into(), options.part_size)?;
    let mut callback = |uploaded_bytes, total_bytes| {
        progress(UploadProgress {
            uploaded_bytes,
            total_bytes,
        })
    };
    upload_prepared(client, plan, file_name, options, Some(&mut callback)).await
}

async fn upload_prepared(
    client: Arc<Client>,
    plan: UploadPlan,
    file_name: String,
    options: TransferOptions,
    progress: Option<TransferProgressCallback<'_>>,
) -> Result<UploadedFile, TransferError> {
    let UploadPlan {
        source,
        size,
        parts,
        checksum,
    } = plan;
    // Telegram hard-limits bot uploads to 4000 big-file parts, and parts
    // larger than 512 KiB get the connection dropped, so there is no part
    // geometry that pushes a bot past 4000 x 512 KiB. Fail fast with a clear
    // error instead of dying with FILE_PARTS_INVALID mid-transfer.
    if client.stored().is_bot && checksum.is_none() && parts > 4000 {
        return Err(TransferError::Client(ClientError::InvalidArgument(
            "file exceeds the bot upload ceiling: Telegram limits bots to 4000 parts of at most 512 KiB (2 GiB total)",
        )));
    }
    let is_big = checksum.is_none();
    let part_size = options.part_size;
    let file_id = rand::random::<i64>();
    let default_pool_size = if client.stored().is_bot { 12 } else { 28 };
    let pool_size = options
        .pool_size
        .unwrap_or(default_pool_size)
        .min(parts.max(1) as usize);
    let pool = client
        .media_session_pool(client.stored().dc_id as i32, pool_size)
        .await?;
    let workers = options.workers.max(pool.len() * 2);
    let work = Arc::new(std::sync::Mutex::new(
        (0..parts).collect::<std::collections::VecDeque<_>>(),
    ));
    let mut tasks = JoinSet::new();
    let progress = progress.map(TransferProgressReporter::new);

    for worker_index in 0..workers.min(parts.max(1) as usize) {
        let session = pool[worker_index % pool.len()].clone();
        let work = work.clone();
        let source = source.clone();
        let timeout = options.timeout;
        let client = client.clone();
        let acknowledged = progress.as_ref().map(|reporter| reporter.bytes.clone());
        tasks.spawn(async move {
            let mut reader = source.open().await?;
            loop {
                let part = {
                    let mut guard = work.lock().expect("upload work queue poisoned");
                    guard.pop_front()
                };
                let Some(part) = part else {
                    return Ok::<(), TransferError>(());
                };
                let offset = part as u64 * part_size as u64;
                let remaining = size - offset;
                let len = remaining.min(part_size as u64) as usize;
                let bytes = reader.read_part(offset, len).await?;
                // Serialize straight into the frame plaintext: the payload is
                // copied exactly once, instead of object_vec + Arc + frame.
                let wire_len = upload_part_wire_len(is_big, bytes.0.len());
                let write_part = move |out: &mut Vec<u8>| {
                    if is_big {
                        out.extend_from_slice(&0xde7b673du32.to_le_bytes());
                        out.extend_from_slice(&file_id.to_le_bytes());
                        out.extend_from_slice(&part.to_le_bytes());
                        out.extend_from_slice(&parts.to_le_bytes());
                    } else {
                        out.extend_from_slice(&0xb304a621u32.to_le_bytes());
                        out.extend_from_slice(&file_id.to_le_bytes());
                        out.extend_from_slice(&part.to_le_bytes());
                    }
                    crate::tl::primitives::write_bytes_payload(&bytes.0, out);
                };
                if !invoke_bool_writer_with_retries(&client, &session, wire_len, write_part, len, timeout)
                    .await?
                {
                    return Err(TransferError::UploadRejected);
                }
                if let Some(acknowledged) = &acknowledged {
                    acknowledged.send_modify(|bytes| *bytes += len as u64);
                }
            }
        });
    }

    finish_transfer_tasks(tasks, size, progress).await?;

    let input_file = if let Some(md5_checksum) = checksum {
        types::InputFile::InputFile(types::ctor::InputFile {
            id: file_id,
            parts,
            name: file_name,
            md5_checksum,
        })
    } else {
        types::InputFile::InputFileBig(types::ctor::InputFileBig {
            id: file_id,
            parts,
            name: file_name,
        })
    };
    Ok(UploadedFile {
        input_file,
        size,
        parts,
    })
}

async fn finish_transfer_tasks(
    mut tasks: JoinSet<Result<(), TransferError>>,
    total_bytes: u64,
    progress: Option<TransferProgressReporter<'_>>,
) -> Result<(), TransferError> {
    if let Some(TransferProgressReporter {
        callback,
        bytes,
        updates,
    }) = progress
    {
        drop(bytes);
        report_transfer_progress(tasks, updates, total_bytes, callback).await
    } else {
        while let Some(result) = tasks.join_next().await {
            result.map_err(|_| TransferError::Join)??;
        }
        Ok(())
    }
}

async fn report_transfer_progress(
    mut tasks: JoinSet<Result<(), TransferError>>,
    mut acknowledged: watch::Receiver<u64>,
    total_bytes: u64,
    callback: TransferProgressCallback<'_>,
) -> Result<(), TransferError> {
    while !tasks.is_empty() {
        tokio::select! {
            Some(result) = tasks.join_next() => result.map_err(|_| TransferError::Join)??,
            Ok(()) = acknowledged.changed() => {
                let uploaded_bytes = *acknowledged.borrow_and_update();
                // Reserve completion for successful exits from all workers.
                if uploaded_bytes < total_bytes {
                    callback(uploaded_bytes, total_bytes);
                }
            }
        }
    }
    callback(total_bytes, total_bytes);
    Ok(())
}

/// Exact wire length of an upload-part request body, constructor included.
fn upload_part_wire_len(is_big: bool, payload_len: usize) -> usize {
    let fixed = 4 + 8 + 4 + if is_big { 4 } else { 0 };
    let len_len = if payload_len <= 253 { 1 } else { 4 };
    let payload_total = len_len + payload_len;
    let padding = (4 - payload_total % 4) % 4;
    fixed + payload_total + padding
}

/// Invoke one boolean RPC through the upload worker retry policy. The request body is
/// written straight into each attempt's frame, so a 512 KiB part is copied
/// exactly once per attempt rather than three times.
async fn invoke_bool_writer_with_retries<F>(
    client: &Arc<Client>,
    session: &crate::mtproto::ReliableSession,
    wire_len: usize,
    write_body: F,
    payload_len: usize,
    timeout: Duration,
) -> Result<bool, TransferError>
where
    F: Fn(&mut Vec<u8>) + Send + Sync,
{
    let pacer = client.bot_upload_pacer.as_ref();
    let mut flood_retries = 0u32;
    loop {
        client.wait_flood_backoff("upload.saveFilePart").await;
        if let Some(pacer) = pacer {
            pacer.acquire(payload_len).await;
        }
        match session
            .invoke_writer_with_retry(wire_len, &write_body, true, timeout, RetryPolicy::RetrySafe)
            .await
        {
            Ok(result) => {
                let mut cur: &[u8] = result.as_ref();
                return Ok(<bool as crate::tl::TlRead>::read_body(&mut cur)?);
            }
            Err(err) => {
                if let Some(wait) = flood_wait_seconds(&err) {
                    flood_retries += 1;
                    if flood_retries > 16 {
                        return Err(err.into());
                    }
                    if let Some(pacer) = pacer {
                        // The pacer cuts its rate for everyone; the hit
                        // worker absorbs its own wait. Parallel lanes keep
                        // flowing at the reduced rate instead of the whole
                        // pipeline stalling behind one shared deadline —
                        // which is how unpaced clients degrade gracefully.
                        pacer.on_flood().await;
                        tokio::time::sleep(Duration::from_secs(wait.min(60).max(1))).await;
                    } else {
                        client.note_flood_wait("upload.saveFilePart", wait.max(1));
                        tokio::time::sleep(Duration::from_secs(wait.min(60).max(1))).await;
                    }
                    continue;
                }
                return Err(err.into());
            }
        }
    }
}

/// A document or downloadable photo extracted from a Telegram message.
///
/// `id` identifies the media. Use `message_id` for message operations such as edits.
#[derive(Debug, Clone)]
pub struct SentDocument {
    pub id: i64,
    pub access_hash: i64,
    pub file_reference: Vec<u8>,
    pub dc_id: i32,
    pub size: u64,
    pub message_id: Option<i32>,
    pub mime_type: String,
    pub file_name: Option<String>,
    pub supports_streaming: bool,
    /// Photo downloads use the selected largest thumbnail size type instead
    /// of the document-location form. `None` means a document location.
    pub photo_thumb_size: Option<String>,
}

impl SentDocument {
    pub fn location(&self) -> types::InputFileLocation {
        if let Some(thumb_size) = &self.photo_thumb_size {
            types::InputFileLocation::InputPhotoFileLocation(types::ctor::InputPhotoFileLocation {
                id: self.id,
                access_hash: self.access_hash,
                file_reference: TlBytes(self.file_reference.clone()),
                thumb_size: thumb_size.clone(),
            })
        } else {
            types::InputFileLocation::InputDocumentFileLocation(
                types::ctor::InputDocumentFileLocation {
                    id: self.id,
                    access_hash: self.access_hash,
                    file_reference: TlBytes(self.file_reference.clone()),
                    thumb_size: String::new(),
                },
            )
        }
    }

    /// Return the reusable document identity for media/copy/sticker APIs.
    /// Photos do not have a document identity unless Telegram also supplied
    /// them as a document; this returns `None` for photo locations.
    pub fn input_document(&self) -> Option<types::InputDocument> {
        if self.photo_thumb_size.is_some() {
            return None;
        }
        Some(types::InputDocument::InputDocument(
            types::ctor::InputDocument {
                id: self.id,
                access_hash: self.access_hash,
                file_reference: TlBytes(self.file_reference.clone()),
            },
        ))
    }
}

#[derive(Clone)]
pub struct DocumentRefresh {
    pub channel: types::InputChannel,
    pub message_id: i32,
}

/// One account-specific download source. Telegram file references are scoped
/// to the authorizing account, so multi-account streaming needs a resolved
/// location for every source rather than reusing one file reference.
#[derive(Clone)]
pub struct DownloadSource {
    pub client: Arc<Client>,
    pub dc_id: i32,
    pub location: types::InputFileLocation,
    pub refresh: Option<DocumentRefresh>,
}

/// Upload a file to a user's Saved Messages with an explicit filename and no caption.
/// Use [`send_document_to`] to specify a destination.
pub async fn send_document(
    client: Arc<Client>,
    path: impl AsRef<Path>,
    file_name: String,
    mime_type: String,
    options: TransferOptions,
) -> Result<SentDocument, TransferError> {
    let uploaded = upload_file(client.clone(), &path, file_name.clone(), options).await?;
    send_uploaded_document(client, uploaded, file_name, mime_type).await
}

fn path_file_name(path: &Path) -> String {
    path.file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("file")
        .to_string()
}

/// Upload a local file and send it to a chat as a document.
///
/// The displayed filename comes from `path`. Pass the MIME type and a plain-text
/// caption explicitly; use an empty caption for none. For a custom filename,
/// call [`upload_file`] then [`send_uploaded_document_to_with_caption`].
pub async fn send_document_to(
    client: Arc<Client>,
    path: impl AsRef<Path>,
    peer: types::InputPeer,
    mime_type: String,
    caption: String,
    options: TransferOptions,
) -> Result<SentDocument, TransferError> {
    let path = path.as_ref();
    let file_name = path_file_name(path);
    let uploaded = upload_file(client.clone(), path, file_name.clone(), options).await?;
    send_uploaded_document_to_with_caption(client, uploaded, peer, file_name, mime_type, caption)
        .await
}

pub async fn send_photo_to(
    client: Arc<Client>,
    path: impl AsRef<Path>,
    peer: types::InputPeer,
    caption: String,
    options: TransferOptions,
) -> Result<SentDocument, TransferError> {
    let path = path.as_ref();
    let file_name = path_file_name(path);
    let uploaded = upload_file(client.clone(), path, file_name, options).await?;
    send_uploaded_photo_with_caption(client, uploaded, peer, caption).await
}

pub async fn send_video_to(
    client: Arc<Client>,
    path: impl AsRef<Path>,
    peer: types::InputPeer,
    mime_type: String,
    duration: f64,
    width: i32,
    height: i32,
    supports_streaming: bool,
    caption: String,
    options: TransferOptions,
) -> Result<SentDocument, TransferError> {
    let path = path.as_ref();
    let file_name = path_file_name(path);
    let uploaded = upload_file(client.clone(), path, file_name.clone(), options).await?;
    send_uploaded_video_to_with_caption(
        client,
        uploaded,
        peer,
        file_name,
        mime_type,
        duration,
        width,
        height,
        supports_streaming,
        caption,
    )
    .await
}

pub async fn send_audio_to(
    client: Arc<Client>,
    path: impl AsRef<Path>,
    peer: types::InputPeer,
    mime_type: String,
    duration: i32,
    title: Option<String>,
    performer: Option<String>,
    caption: String,
    options: TransferOptions,
) -> Result<SentDocument, TransferError> {
    let path = path.as_ref();
    let file_name = path_file_name(path);
    let uploaded = upload_file(client.clone(), path, file_name.clone(), options).await?;
    send_uploaded_audio_to_with_caption(
        client, uploaded, peer, file_name, mime_type, duration, title, performer, caption,
    )
    .await
}

pub async fn send_voice_to(
    client: Arc<Client>,
    path: impl AsRef<Path>,
    peer: types::InputPeer,
    duration: i32,
    waveform: Option<Vec<u8>>,
    caption: String,
    options: TransferOptions,
) -> Result<SentDocument, TransferError> {
    let path = path.as_ref();
    let file_name = path_file_name(path);
    let uploaded = upload_file(client.clone(), path, file_name.clone(), options).await?;
    send_uploaded_voice_to_with_caption(
        client, uploaded, peer, file_name, duration, waveform, caption,
    )
    .await
}

pub async fn send_uploaded_document(
    client: Arc<Client>,
    uploaded: UploadedFile,
    file_name: String,
    mime_type: String,
) -> Result<SentDocument, TransferError> {
    send_uploaded_document_to(
        client,
        uploaded,
        types::InputPeer::InputPeerSelf(types::ctor::InputPeerSelf {}),
        file_name,
        mime_type,
    )
    .await
}

pub async fn send_uploaded_document_to(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    file_name: String,
    mime_type: String,
) -> Result<SentDocument, TransferError> {
    send_uploaded_document_to_with_caption(
        client,
        uploaded,
        peer,
        file_name,
        mime_type,
        String::new(),
    )
    .await
}

/// Send a previously uploaded file as a document with a filename and caption.
pub async fn send_uploaded_document_to_with_caption(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    file_name: String,
    mime_type: String,
    caption: String,
) -> Result<SentDocument, TransferError> {
    let media =
        types::InputMedia::InputMediaUploadedDocument(types::ctor::InputMediaUploadedDocument {
            nosound_video: false,
            force_file: true,
            spoiler: false,
            file: Box::new(uploaded.input_file),
            thumb: None,
            mime_type,
            attributes: vec![types::DocumentAttribute::DocumentAttributeFilename(
                types::ctor::DocumentAttributeFilename { file_name },
            )],
            stickers: None,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        });
    send_media_document(client, peer, media, caption).await
}

pub async fn send_uploaded_photo(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
) -> Result<SentDocument, TransferError> {
    send_uploaded_photo_with_caption(client, uploaded, peer, String::new()).await
}

pub async fn send_uploaded_photo_with_caption(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    caption: String,
) -> Result<SentDocument, TransferError> {
    let media = types::InputMedia::InputMediaUploadedPhoto(types::ctor::InputMediaUploadedPhoto {
        spoiler: false,
        live_photo: false,
        file: Box::new(uploaded.input_file),
        stickers: None,
        ttl_seconds: None,
        video: None,
    });
    send_media_document(client, peer, media, caption).await
}

pub async fn send_uploaded_video_to(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    file_name: String,
    mime_type: String,
    duration: f64,
    width: i32,
    height: i32,
    supports_streaming: bool,
) -> Result<SentDocument, TransferError> {
    send_uploaded_video_to_with_caption(
        client,
        uploaded,
        peer,
        file_name,
        mime_type,
        duration,
        width,
        height,
        supports_streaming,
        String::new(),
    )
    .await
}

pub async fn send_uploaded_video_to_with_caption(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    file_name: String,
    mime_type: String,
    duration: f64,
    width: i32,
    height: i32,
    supports_streaming: bool,
    caption: String,
) -> Result<SentDocument, TransferError> {
    let attributes = vec![
        types::DocumentAttribute::DocumentAttributeFilename(
            types::ctor::DocumentAttributeFilename { file_name },
        ),
        types::DocumentAttribute::DocumentAttributeVideo(types::ctor::DocumentAttributeVideo {
            round_message: false,
            supports_streaming,
            nosound: false,
            duration,
            w: width,
            h: height,
            preload_prefix_size: None,
            video_start_ts: None,
            video_codec: None,
        }),
    ];
    let media =
        types::InputMedia::InputMediaUploadedDocument(types::ctor::InputMediaUploadedDocument {
            nosound_video: false,
            force_file: false,
            spoiler: false,
            file: Box::new(uploaded.input_file),
            thumb: None,
            mime_type,
            attributes,
            stickers: None,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        });
    send_media_document(client, peer, media, caption).await
}

pub async fn send_uploaded_animation_to_with_caption(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    file_name: String,
    mime_type: String,
    duration: f64,
    width: i32,
    height: i32,
    caption: String,
) -> Result<SentDocument, TransferError> {
    let attributes = vec![
        types::DocumentAttribute::DocumentAttributeFilename(
            types::ctor::DocumentAttributeFilename { file_name },
        ),
        types::DocumentAttribute::DocumentAttributeAnimated(
            types::ctor::DocumentAttributeAnimated {},
        ),
        types::DocumentAttribute::DocumentAttributeVideo(types::ctor::DocumentAttributeVideo {
            round_message: false,
            supports_streaming: false,
            nosound: true,
            duration,
            w: width,
            h: height,
            preload_prefix_size: None,
            video_start_ts: None,
            video_codec: None,
        }),
    ];
    let media =
        types::InputMedia::InputMediaUploadedDocument(types::ctor::InputMediaUploadedDocument {
            nosound_video: true,
            force_file: false,
            spoiler: false,
            file: Box::new(uploaded.input_file),
            thumb: None,
            mime_type,
            attributes,
            stickers: None,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        });
    send_media_document(client, peer, media, caption).await
}

pub async fn send_uploaded_video_note_to(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    file_name: String,
    duration: f64,
    size: i32,
) -> Result<SentDocument, TransferError> {
    let attributes = vec![
        types::DocumentAttribute::DocumentAttributeFilename(
            types::ctor::DocumentAttributeFilename { file_name },
        ),
        types::DocumentAttribute::DocumentAttributeVideo(types::ctor::DocumentAttributeVideo {
            round_message: true,
            supports_streaming: false,
            nosound: false,
            duration,
            w: size,
            h: size,
            preload_prefix_size: None,
            video_start_ts: None,
            video_codec: None,
        }),
    ];
    let media =
        types::InputMedia::InputMediaUploadedDocument(types::ctor::InputMediaUploadedDocument {
            nosound_video: false,
            force_file: false,
            spoiler: false,
            file: Box::new(uploaded.input_file),
            thumb: None,
            mime_type: "video/mp4".into(),
            attributes,
            stickers: None,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        });
    send_media_document(client, peer, media, String::new()).await
}

pub async fn send_uploaded_audio_to(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    file_name: String,
    mime_type: String,
    duration: i32,
    title: Option<String>,
    performer: Option<String>,
) -> Result<SentDocument, TransferError> {
    send_uploaded_audio_to_with_caption(
        client,
        uploaded,
        peer,
        file_name,
        mime_type,
        duration,
        title,
        performer,
        String::new(),
    )
    .await
}

pub async fn send_uploaded_audio_to_with_caption(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    file_name: String,
    mime_type: String,
    duration: i32,
    title: Option<String>,
    performer: Option<String>,
    caption: String,
) -> Result<SentDocument, TransferError> {
    send_uploaded_audio_kind_to(
        client, uploaded, peer, file_name, mime_type, duration, title, performer, false, None,
        caption,
    )
    .await
}

pub async fn send_uploaded_voice_to(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    file_name: String,
    duration: i32,
    waveform: Option<Vec<u8>>,
) -> Result<SentDocument, TransferError> {
    send_uploaded_voice_to_with_caption(
        client,
        uploaded,
        peer,
        file_name,
        duration,
        waveform,
        String::new(),
    )
    .await
}

pub async fn send_uploaded_voice_to_with_caption(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    file_name: String,
    duration: i32,
    waveform: Option<Vec<u8>>,
    caption: String,
) -> Result<SentDocument, TransferError> {
    send_uploaded_audio_kind_to(
        client,
        uploaded,
        peer,
        file_name,
        "audio/ogg".into(),
        duration,
        None,
        None,
        true,
        waveform,
        caption,
    )
    .await
}

async fn send_uploaded_audio_kind_to(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    file_name: String,
    mime_type: String,
    duration: i32,
    title: Option<String>,
    performer: Option<String>,
    voice: bool,
    waveform: Option<Vec<u8>>,
    caption: String,
) -> Result<SentDocument, TransferError> {
    let attributes = vec![
        types::DocumentAttribute::DocumentAttributeFilename(
            types::ctor::DocumentAttributeFilename { file_name },
        ),
        types::DocumentAttribute::DocumentAttributeAudio(types::ctor::DocumentAttributeAudio {
            voice,
            duration,
            title,
            performer,
            waveform: waveform.map(TlBytes),
        }),
    ];
    let media =
        types::InputMedia::InputMediaUploadedDocument(types::ctor::InputMediaUploadedDocument {
            nosound_video: false,
            force_file: false,
            spoiler: false,
            file: Box::new(uploaded.input_file),
            thumb: None,
            mime_type,
            attributes,
            stickers: None,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        });
    send_media_document(client, peer, media, caption).await
}

/// Metadata and an optional uploaded thumbnail for profile audio.
#[derive(Clone, Debug)]
pub struct ProfileAudioUploadOptions {
    pub file_name: String,
    pub mime_type: String,
    /// Duration in seconds; use 0 if not known.
    pub duration: i32,
    pub title: Option<String>,
    pub performer: Option<String>,
    pub thumbnail: Option<UploadedFile>,
}

/// Register uploaded audio and add it to the start of your profile's music
/// list in a user session, without posting a message. Use [`upload_file`] or
/// [`upload_bytes`] first. Both uploads must belong to the same account.
/// Registration and saving are separate requests and neither is retried on
/// ambiguous failure. Returns Telegram's result from the save request.
pub async fn add_uploaded_profile_audio(
    client: Arc<Client>,
    uploaded: UploadedFile,
    options: ProfileAudioUploadOptions,
) -> Result<bool, TransferError> {
    let request =
        profile_audio_upload_request(client.stored().is_bot, uploaded.input_file, options)?;
    let response = client
        .invoke_with_retry(&request, Duration::from_secs(30), RetryPolicy::Never)
        .await?;
    let document = registered_profile_audio(response)?;
    Ok(crate::account::update_profile_audio(
        client,
        document,
        crate::account::ProfileAudioChange::Place { after: None },
    )
    .await?)
}

fn profile_audio_upload_request(
    is_bot: bool,
    file: types::InputFile,
    options: ProfileAudioUploadOptions,
) -> Result<functions::MessagesUploadMedia, ClientError> {
    if is_bot {
        return Err(ClientError::InvalidArgument(
            "adding uploaded profile audio requires a user session",
        ));
    }
    if options.file_name.trim().is_empty()
        || options.mime_type.trim().is_empty()
        || options.duration < 0
    {
        return Err(ClientError::InvalidArgument(
            "profile audio requires a filename, MIME type, and nonnegative duration",
        ));
    }
    let attributes = vec![
        types::ctor::DocumentAttributeFilename {
            file_name: options.file_name,
        }
        .into(),
        types::ctor::DocumentAttributeAudio {
            voice: false,
            duration: options.duration,
            title: options.title,
            performer: options.performer,
            waveform: None,
        }
        .into(),
    ];
    let media = types::ctor::InputMediaUploadedDocument {
        nosound_video: false,
        force_file: false,
        spoiler: false,
        file: Box::new(file),
        thumb: options.thumbnail.map(|thumb| Box::new(thumb.input_file)),
        mime_type: options.mime_type,
        attributes,
        stickers: None,
        video_cover: None,
        video_timestamp: None,
        ttl_seconds: None,
    };
    Ok(functions::MessagesUploadMedia {
        business_connection_id: None,
        peer: Box::new(types::ctor::InputPeerSelf {}.into()),
        media: Box::new(media.into()),
    })
}

fn registered_profile_audio(
    response: types::MessageMedia,
) -> Result<types::InputDocument, TransferError> {
    let types::MessageMedia::MessageMediaDocument(media) = response else {
        return Err(TransferError::UnexpectedResponse);
    };
    Ok(*media
        .document
        .and_then(|document| registered_document_id(*document))
        .ok_or(TransferError::UnexpectedResponse)?)
}

/// Send an existing Telegram document without uploading it again.
///
/// Use a document reference from the same account; file references can expire.
pub async fn send_existing_document(
    client: Arc<Client>,
    peer: types::InputPeer,
    document: &SentDocument,
) -> Result<SentDocument, TransferError> {
    let media = types::InputMedia::InputMediaDocument(types::ctor::InputMediaDocument {
        spoiler: false,
        id: Box::new(types::InputDocument::InputDocument(
            types::ctor::InputDocument {
                id: document.id,
                access_hash: document.access_hash,
                file_reference: TlBytes(document.file_reference.clone()),
            },
        )),
        video_cover: None,
        video_timestamp: None,
        ttl_seconds: None,
        query: None,
    });
    send_media_document(client, peer, media, String::new()).await
}

async fn send_media_document(
    client: Arc<Client>,
    peer: types::InputPeer,
    media: types::InputMedia,
    caption: String,
) -> Result<SentDocument, TransferError> {
    let query = functions::MessagesSendMedia {
        silent: false,
        background: false,
        clear_draft: false,
        noforwards: false,
        update_stickersets_order: false,
        invert_media: false,
        allow_paid_floodskip: false,
        peer: Box::new(peer),
        reply_to: None,
        media: Box::new(media),
        message: caption,
        random_id: rand::random(),
        reply_markup: None,
        entities: None,
        schedule_date: None,
        schedule_repeat_period: None,
        send_as: None,
        quick_reply_shortcut: None,
        effect: None,
        allow_paid_stars: None,
        suggested_post: None,
    };
    let updates: types::Updates = client.invoke(&query, Duration::from_secs(60)).await?;
    match &updates {
        types::Updates::Updates(value) => {
            client.cache_chats(&value.chats);
            client.cache_users(&value.users);
        }
        types::Updates::UpdatesCombined(value) => {
            client.cache_chats(&value.chats);
            client.cache_users(&value.users);
        }
        _ => {}
    }
    extract_sent_document(&updates).ok_or(TransferError::UnexpectedResponse)
}

fn extract_sent_document(updates: &types::Updates) -> Option<SentDocument> {
    match updates {
        types::Updates::Updates(value) => extract_from_updates(&value.updates),
        types::Updates::UpdatesCombined(value) => extract_from_updates(&value.updates),
        types::Updates::UpdateShortSentMessage(value) => {
            let media = value.media.as_ref()?;
            extract_from_media(media, Some(value.id))
        }
        _ => None,
    }
}

fn extract_from_updates(updates: &[types::Update]) -> Option<SentDocument> {
    for update in updates {
        let message = match update {
            types::Update::UpdateNewMessage(value) => Some(&value.message),
            types::Update::UpdateNewChannelMessage(value) => Some(&value.message),
            _ => None,
        };
        if let Some(message) = message {
            if let types::Message::Message(message) = message.as_ref() {
                if let Some(media) = &message.media {
                    if let Some(document) = extract_from_media(media, Some(message.id)) {
                        return Some(document);
                    }
                }
            }
        }
    }
    None
}

pub fn document_from_media(
    media: &types::MessageMedia,
    message_id: Option<i32>,
) -> Option<SentDocument> {
    extract_from_media(media, message_id)
}

pub fn document_from_message(message: &types::Message) -> Option<SentDocument> {
    let types::Message::Message(message) = message else {
        return None;
    };
    extract_from_media(message.media.as_ref()?, Some(message.id))
}

fn extract_from_media(
    media: &types::MessageMedia,
    message_id: Option<i32>,
) -> Option<SentDocument> {
    if let types::MessageMedia::MessageMediaPhoto(value) = media {
        let photo = value.photo.as_ref()?;
        let types::Photo::Photo(photo) = photo.as_ref() else {
            return None;
        };
        let source = photo_download_source(photo, None)?;
        return Some(SentDocument {
            id: photo.id,
            access_hash: photo.access_hash,
            file_reference: photo.file_reference.0.clone(),
            dc_id: source.dc_id,
            size: source.size,
            message_id,
            mime_type: "image/jpeg".into(),
            file_name: Some(format!("photo_{}.jpg", photo.id)),
            supports_streaming: false,
            photo_thumb_size: Some(source.size_type),
        });
    }
    let types::MessageMedia::MessageMediaDocument(value) = media else {
        return None;
    };
    let document = value.document.as_ref()?;
    let types::Document::Document(document) = document.as_ref() else {
        return None;
    };
    let file_name = document.attributes.iter().find_map(|attribute| {
        if let types::DocumentAttribute::DocumentAttributeFilename(value) = attribute {
            Some(value.file_name.clone())
        } else {
            None
        }
    });
    let supports_streaming = document.attributes.iter().any(|attribute| {
        matches!(
            attribute,
            types::DocumentAttribute::DocumentAttributeVideo(value) if value.supports_streaming
        )
    });
    Some(SentDocument {
        id: document.id,
        access_hash: document.access_hash,
        file_reference: document.file_reference.0.clone(),
        dc_id: document.dc_id,
        size: u64::try_from(document.size).ok()?,
        message_id,
        mime_type: document.mime_type.clone(),
        file_name,
        supports_streaming,
        photo_thumb_size: None,
    })
}

pub async fn find_saved_document(
    client: Arc<Client>,
    size: Option<u64>,
    limit: i32,
) -> Result<Option<SentDocument>, TransferError> {
    let response: types::MessagesMessages = client
        .invoke(
            &functions::MessagesGetHistory {
                peer: Box::new(types::InputPeer::InputPeerSelf(
                    types::ctor::InputPeerSelf {},
                )),
                offset_id: 0,
                offset_date: 0,
                add_offset: 0,
                limit,
                max_id: 0,
                min_id: 0,
                hash: 0,
            },
            Duration::from_secs(20),
        )
        .await?;
    let messages = match response {
        types::MessagesMessages::MessagesMessages(value) => value.messages,
        types::MessagesMessages::MessagesMessagesSlice(value) => value.messages,
        types::MessagesMessages::MessagesChannelMessages(value) => value.messages,
        types::MessagesMessages::MessagesMessagesNotModified(_) => Vec::new(),
    };
    for message in messages {
        let types::Message::Message(message) = message else {
            continue;
        };
        let Some(media) = message.media else { continue };
        if let Some(document) = extract_from_media(&media, Some(message.id)) {
            if size.is_none_or(|expected| document.size == expected) {
                return Ok(Some(document));
            }
        }
    }
    Ok(None)
}

pub async fn get_channel_document(
    client: Arc<Client>,
    channel: types::InputChannel,
    message_id: i32,
) -> Result<Option<SentDocument>, TransferError> {
    let response: types::MessagesMessages = client
        .invoke(
            &functions::ChannelsGetMessages {
                channel: Box::new(channel),
                id: vec![types::InputMessage::InputMessageID(
                    types::ctor::InputMessageID { id: message_id },
                )],
            },
            Duration::from_secs(20),
        )
        .await?;
    let (messages, chats, users) = match response {
        types::MessagesMessages::MessagesMessages(value) => {
            (value.messages, value.chats, value.users)
        }
        types::MessagesMessages::MessagesMessagesSlice(value) => {
            (value.messages, value.chats, value.users)
        }
        types::MessagesMessages::MessagesChannelMessages(value) => {
            (value.messages, value.chats, value.users)
        }
        types::MessagesMessages::MessagesMessagesNotModified(_) => {
            (Vec::new(), Vec::new(), Vec::new())
        }
    };
    client.cache_chats(&chats);
    client.cache_users(&users);
    for message in messages {
        let types::Message::Message(message) = message else {
            continue;
        };
        let Some(media) = message.media else { continue };
        if let Some(document) = extract_from_media(&media, Some(message.id)) {
            return Ok(Some(document));
        }
    }
    Ok(None)
}

#[derive(Debug, Clone)]
pub struct DownloadedFile {
    pub size: u64,
    pub chunks: u64,
}

#[derive(Clone, Copy)]
struct DownloadPlan {
    size: u64,
    chunk_size: u64,
    first_chunk: u64,
    end_chunk: u64,
}

impl DownloadPlan {
    fn new(size: u64, start: u64, end: u64, chunk_size: usize) -> Result<Self, ClientError> {
        if chunk_size == 0 || chunk_size % 4096 != 0 || DOWNLOAD_CHUNK_SIZE % chunk_size != 0 {
            return Err(ClientError::InvalidArgument(
                "download chunk size must be a multiple of 4 KiB and divide 1 MiB",
            ));
        }
        if size > i64::MAX as u64 || start > end || end > size {
            return Err(ClientError::InvalidArgument("invalid download size or range"));
        }
        let chunk_size = chunk_size as u64;
        let first_chunk = start / chunk_size;
        let end_chunk = if start == end {
            first_chunk
        } else {
            end.div_ceil(chunk_size)
        };
        Ok(Self {
            size,
            chunk_size,
            first_chunk,
            end_chunk,
        })
    }

    fn jobs(self) -> std::ops::Range<u64> {
        self.first_chunk..self.end_chunk
    }

    fn offset(self, chunk: u64) -> u64 {
        chunk * self.chunk_size
    }

    fn chunk_count(self) -> u64 {
        self.end_chunk - self.first_chunk
    }

    fn max_parallelism(self) -> usize {
        usize::try_from(self.chunk_count().max(1)).unwrap_or(usize::MAX)
    }

    fn expected(self, offset: u64) -> usize {
        (self.size - offset).min(self.chunk_size) as usize
    }

    fn remaining_from(self, chunk: u64) -> u64 {
        self.offset(self.end_chunk)
            .min(self.size)
            .saturating_sub(self.offset(chunk))
    }

    fn request(self, location: types::InputFileLocation, offset: u64) -> functions::UploadGetFile {
        functions::UploadGetFile {
            precise: false,
            // The CDN verifier expects full hash segments within each request.
            cdn_supported: self.chunk_size == DOWNLOAD_CHUNK_SIZE as u64,
            location: Box::new(location),
            offset: offset as i64,
            limit: self.chunk_size as i32,
        }
    }
}

/// A snapshot of the bytes written to the download output.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DownloadProgress {
    /// Bytes accepted by the file writers, not necessarily on durable storage.
    pub written_bytes: u64,
    /// The expected file size in bytes.
    pub total_bytes: u64,
}

pub async fn download_file(
    client: Arc<Client>,
    dc_id: i32,
    location: types::InputFileLocation,
    size: u64,
    output: impl AsRef<Path>,
    options: TransferOptions,
) -> Result<DownloadedFile, TransferError> {
    download_file_with_refresh(client, dc_id, location, size, output, options, None).await
}

pub async fn download_file_with_refresh(
    client: Arc<Client>,
    dc_id: i32,
    location: types::InputFileLocation,
    size: u64,
    output: impl AsRef<Path>,
    options: TransferOptions,
    refresh: Option<DocumentRefresh>,
) -> Result<DownloadedFile, TransferError> {
    download_file_inner(
        DownloadSource {
            client,
            dc_id,
            location,
            refresh,
        },
        size,
        output.as_ref(),
        options,
        None,
    )
    .await
}

/// Download a file to disk and report progress as validated chunks are written.
///
/// The source can include an expired-reference refresh route. Callbacks run
/// serially, may skip intermediate values, and report the full size only
/// after all workers finish and flush. This does not sync the file to durable
/// storage. On failure or cancellation the output may contain a partial file.
pub async fn download_file_with_progress(
    source: DownloadSource,
    size: u64,
    output: impl AsRef<Path>,
    options: TransferOptions,
    mut progress: impl FnMut(DownloadProgress) + Send,
) -> Result<DownloadedFile, TransferError> {
    let mut callback = |written_bytes, total_bytes| {
        progress(DownloadProgress {
            written_bytes,
            total_bytes,
        })
    };
    download_file_inner(source, size, output.as_ref(), options, Some(&mut callback)).await
}

async fn download_file_inner(
    source: DownloadSource,
    size: u64,
    output: &Path,
    options: TransferOptions,
    progress: Option<TransferProgressCallback<'_>>,
) -> Result<DownloadedFile, TransferError> {
    let DownloadSource {
        client,
        dc_id,
        location,
        refresh,
    } = source;
    let plan = DownloadPlan::new(size, 0, size, options.chunk_size)?;
    // Telegram can throttle or drop pipelined requests, so default to one TCP lane per worker.
    let workers = options.workers.max(1).min(plan.max_parallelism());
    let pool_size = options
        .pool_size
        .unwrap_or(workers)
        .max(1)
        .min(plan.max_parallelism());
    let pool = client.media_session_pool(dc_id, pool_size).await?;
    let output = output.to_path_buf();
    let out = tokio::fs::File::create(&output).await?;
    out.set_len(size).await?;
    drop(out);

    let chunks = plan.chunk_count();
    let work = Arc::new(std::sync::Mutex::new(plan.jobs()));
    let location = Arc::new(std::sync::RwLock::new(location));
    let mut tasks = JoinSet::new();
    let progress = progress.map(TransferProgressReporter::new);

    for worker_index in 0..workers {
        let session = pool[worker_index % pool.len()].clone();
        let work = work.clone();
        let location = location.clone();
        let output = output.clone();
        let timeout = options.timeout;
        let client = client.clone();
        let refresh = refresh.clone();
        let written = progress.as_ref().map(|reporter| reporter.bytes.clone());
        tasks.spawn(async move {
            let mut cdn_state = CdnWorkerState::default();
            let mut writer = tokio::fs::OpenOptions::new()
                .write(true)
                .open(&output)
                .await?;
            loop {
                let chunk = {
                    let mut guard = work.lock().expect("download work queue poisoned");
                    guard.next()
                };
                let Some(chunk) = chunk else {
                    writer.flush().await?;
                    return Ok::<(), TransferError>(());
                };
                let offset = plan.offset(chunk);
                let expected = plan.expected(offset);
                let bytes = download_chunk_with_retries(
                    client.clone(),
                    dc_id,
                    pool_size,
                    session.clone(),
                    location.clone(),
                    refresh.clone(),
                    offset,
                    plan,
                    timeout,
                    &mut cdn_state,
                )
                .await?;
                write_download_chunk(&mut writer, offset, expected, &bytes, written.as_ref()).await?;
            }
        });
    }

    finish_transfer_tasks(tasks, size, progress).await?;
    Ok(DownloadedFile { size, chunks })
}

async fn write_download_chunk(
    writer: &mut (impl tokio::io::AsyncWrite + tokio::io::AsyncSeek + Unpin),
    offset: u64,
    expected: usize,
    bytes: &[u8],
    progress: Option<&watch::Sender<u64>>,
) -> Result<(), TransferError> {
    if bytes.len() != expected {
        return Err(TransferError::ShortChunk {
            offset,
            expected,
            actual: bytes.len(),
        });
    }
    writer.seek(std::io::SeekFrom::Start(offset)).await?;
    writer.write_all(bytes).await?;
    if let Some(progress) = progress {
        progress.send_modify(|written| *written += bytes.len() as u64);
    }
    Ok(())
}

#[derive(Default)]
struct CdnWorkerState {
    redirect: Option<types::ctor::UploadFileCdnRedirect>,
    sessions: HashMap<i32, Arc<crate::mtproto::ReliableSession>>,
    hashes: HashMap<i64, types::FileHash>,
}

fn validate_cdn_chunk(
    decrypted: &[u8],
    chunk_offset: u64,
    hashes: &HashMap<i64, types::FileHash>,
) -> Result<(), TransferError> {
    let mut position = chunk_offset;
    let end = chunk_offset + decrypted.len() as u64;
    while position < end {
        let Some(types::FileHash::FileHash(file_hash)) = hashes.get(&(position as i64)) else {
            return Err(TransferError::CdnHashMismatch);
        };
        if file_hash.offset != position as i64 || file_hash.limit <= 0 {
            return Err(TransferError::CdnHashMismatch);
        }
        let start = (position - chunk_offset) as usize;
        let limit = file_hash.limit as usize;
        let Some(segment) = decrypted.get(start..start + limit) else {
            return Err(TransferError::CdnHashMismatch);
        };
        let digest = crate::mtproto::crypto::sha256(&[segment]);
        if digest[..] != file_hash.hash.0[..] {
            return Err(TransferError::CdnHashMismatch);
        }
        position += limit as u64;
    }
    Ok(())
}

async fn download_cdn_chunk(
    client: Arc<Client>,
    redirect: types::ctor::UploadFileCdnRedirect,
    offset: u64,
    limit: i32,
    timeout: Duration,
    state: &mut CdnWorkerState,
) -> Result<Vec<u8>, TransferError> {
    for file_hash in redirect.file_hashes {
        let types::FileHash::FileHash(value) = &file_hash;
        state.hashes.insert(value.offset, file_hash);
    }
    if !state.sessions.contains_key(&redirect.dc_id) {
        let session = client.create_cdn_session(redirect.dc_id).await?;
        state.sessions.insert(redirect.dc_id, session);
    }
    let session = state
        .sessions
        .get(&redirect.dc_id)
        .expect("cdn session inserted")
        .clone();
    let key: &[u8; 32] = redirect
        .encryption_key
        .0
        .as_slice()
        .try_into()
        .map_err(|_| TransferError::UnexpectedResponse)?;
    if redirect.encryption_iv.0.len() != 16 {
        return Err(TransferError::UnexpectedResponse);
    }
    let mut iv = [0u8; 16];
    iv.copy_from_slice(&redirect.encryption_iv.0);
    let counter = u32::try_from(offset / 16).map_err(|_| TransferError::UnexpectedResponse)?;
    // Telegram's CDN counter replaces the final IV word with the absolute
    // sixteen-byte block index in big-endian form.
    iv[12..16].copy_from_slice(&counter.to_be_bytes());

    let mut attempts = 0u32;
    loop {
        let response = session
            .invoke::<_, types::UploadCdnFile>(
                &functions::UploadGetCdnFile {
                    file_token: redirect.file_token.clone(),
                    offset: offset as i64,
                    limit,
                },
                timeout,
            )
            .await;
        match response {
            Ok(types::UploadCdnFile::UploadCdnFile(file)) => {
                let mut decrypted = file.bytes.0;
                crate::mtproto::Ctr256::new(key, iv).apply(&mut decrypted);
                if !state.hashes.contains_key(&(offset as i64)) {
                    let hashes: Vec<types::FileHash> = client
                        .invoke(
                            &functions::UploadGetCdnFileHashes {
                                file_token: redirect.file_token.clone(),
                                offset: offset as i64,
                            },
                            timeout,
                        )
                        .await?;
                    for file_hash in hashes {
                        let types::FileHash::FileHash(value) = &file_hash;
                        state.hashes.insert(value.offset, file_hash);
                    }
                }
                validate_cdn_chunk(&decrypted, offset, &state.hashes)?;
                return Ok(decrypted);
            }
            Ok(types::UploadCdnFile::UploadCdnFileReuploadNeeded(reupload)) => {
                let _: bool = client
                    .invoke(
                        &functions::UploadReuploadCdnFile {
                            file_token: redirect.file_token.clone(),
                            request_token: reupload.request_token,
                        },
                        timeout,
                    )
                    .await?;
                attempts += 1;
                if attempts > 6 {
                    return Err(TransferError::UnexpectedResponse);
                }
            }
            Err(err) if retryable_session_error(&err) && attempts < 4 => {
                attempts += 1;
                tokio::time::sleep(Duration::from_millis(250 * attempts as u64)).await;
            }
            Err(err) => return Err(err.into()),
        }
    }
}

fn same_download_identity(a: &types::InputFileLocation, b: &types::InputFileLocation) -> bool {
    match (a, b) {
        (
            types::InputFileLocation::InputDocumentFileLocation(a),
            types::InputFileLocation::InputDocumentFileLocation(b),
        ) => a.id == b.id && a.thumb_size == b.thumb_size,
        (
            types::InputFileLocation::InputPhotoFileLocation(a),
            types::InputFileLocation::InputPhotoFileLocation(b),
        ) => a.id == b.id && a.thumb_size == b.thumb_size,
        _ => false,
    }
}

async fn download_chunk_with_retries(
    client: Arc<Client>,
    dc_id: i32,
    pool_size: usize,
    session: Arc<crate::mtproto::ReliableSession>,
    location: Arc<std::sync::RwLock<types::InputFileLocation>>,
    refresh: Option<DocumentRefresh>,
    offset: u64,
    plan: DownloadPlan,
    timeout: Duration,
    cdn_state: &mut CdnWorkerState,
) -> Result<Vec<u8>, TransferError> {
    let mut session = session;
    let mut flood_retries = 0u32;
    let mut transport_retries = 0u32;
    let mut reference_retried = false;
    loop {
        client.wait_flood_backoff("upload.getFile").await;
        let current_location = location
            .read()
            .expect("download location lock poisoned")
            .clone();
        // Keep the wire limit aligned even for a short file tail.
        let query = plan.request(current_location, offset);
        let request_limit = query.limit;
        if let Some(redirect) = cdn_state.redirect.clone() {
            return download_cdn_chunk(client, redirect, offset, request_limit, timeout, cdn_state)
                .await;
        }
        let started = std::time::Instant::now();
        match session
            .invoke::<_, types::UploadFile>(&query, timeout)
            .await
        {
            Ok(types::UploadFile::UploadFile(file)) => {
                tracing::debug!(
                    offset,
                    limit = request_limit,
                    elapsed_ms = started.elapsed().as_millis(),
                    "getFile chunk complete"
                );
                return Ok(file.bytes.0);
            }
            Ok(types::UploadFile::UploadFileCdnRedirect(redirect)) => {
                if !query.cdn_supported {
                    return Err(TransferError::CdnRedirect);
                }
                tracing::debug!(dc_id = redirect.dc_id, offset, "getFile redirected to CDN");
                cdn_state.redirect = Some(redirect.clone());
                return download_cdn_chunk(
                    client,
                    redirect,
                    offset,
                    request_limit,
                    timeout,
                    cdn_state,
                )
                .await;
            }
            Err(err) => {
                if let SessionError::Rpc { code: 400, message } = &err {
                    if message == "FILE_REFERENCE_EXPIRED" {
                        if reference_retried {
                            return Err(TransferError::FileReferenceExpired);
                        }
                        reference_retried = true;
                        let observed = query.location.as_ref();
                        let latest = location
                            .read()
                            .expect("download location lock poisoned")
                            .clone();
                        if &latest != observed && same_download_identity(observed, &latest) {
                            cdn_state.redirect = None;
                            continue;
                        }
                        if let Some(refresh) = &refresh {
                            if let Some(document) = get_channel_document(
                                client.clone(),
                                refresh.channel.clone(),
                                refresh.message_id,
                            )
                            .await?
                            {
                                let replacement = document.location();
                                if document.dc_id == dc_id
                                    && &replacement != observed
                                    && same_download_identity(observed, &replacement)
                                {
                                    let mut shared = location
                                        .write()
                                        .expect("download location lock poisoned");
                                    if &*shared == observed {
                                        *shared = replacement;
                                    }
                                    cdn_state.redirect = None;
                                    continue;
                                }
                            }
                        }
                        return Err(TransferError::FileReferenceExpired);
                    }
                }
                if matches!(err, SessionError::AuthKeyUnregistered) {
                    if let Ok(pool) = client.recover_media_pool(dc_id, pool_size).await {
                        if let Some(replacement) = pool.first() {
                            session = replacement.clone();
                            tracing::warn!(dc_id, "replaced invalidated media authorization key");
                            continue;
                        }
                    }
                    return Err(err.into());
                }
                if let Some(wait) = flood_wait_seconds(&err) {
                    flood_retries += 1;
                    if flood_retries > 16 {
                        return Err(err.into());
                    }
                    client.note_flood_wait("upload.getFile", wait.max(1));
                    tokio::time::sleep(Duration::from_secs(wait.min(60).max(1))).await;
                    continue;
                }
                if retryable_session_error(&err) {
                    transport_retries += 1;
                    if transport_retries > 6 {
                        return Err(err.into());
                    }
                    let backoff =
                        Duration::from_millis((250u64 << transport_retries.min(7)).min(10_000));
                    tracing::debug!(
                        error = %err,
                        offset,
                        retry = transport_retries,
                        backoff_ms = backoff.as_millis(),
                        "retrying getFile after transport failure"
                    );
                    tokio::time::sleep(backoff).await;
                    continue;
                }
                return Err(err.into());
            }
        }
    }
}

fn retryable_session_error(err: &SessionError) -> bool {
    if let SessionError::OutcomeUnknown { source } = err {
        return retryable_session_error(source);
    }
    matches!(
        err,
        SessionError::ConnectionLost
            | SessionError::Closed
            | SessionError::Transport(_)
            | SessionError::Mtproto(_)
            | SessionError::Timeout
            | SessionError::BadMsgNotification(_)
            | SessionError::BadServerSalt
    )
}

fn flood_wait_seconds(err: &SessionError) -> Option<u64> {
    let SessionError::Rpc { code, message } = err else {
        return None;
    };
    if *code != 420 {
        return None;
    }
    if message.starts_with("FLOOD_WAIT_") || message.starts_with("FLOOD_PREMIUM_WAIT_") {
        return err.flood_wait().map(|delay| delay.as_secs());
    }
    Some(1)
}

/// Bounded-memory ordered download stream for HTTP serving and other consumers.
/// The fetch and reorder pipeline holds at most one chunk slot per worker in
/// total, plus an ordered output queue of at most two chunks (one for a single
/// worker). Slow consumers backpressure Telegram fetching.
/// A premature end is a stream error, not a successful EOF.
pub struct DownloadStream {
    receiver: tokio::sync::mpsc::Receiver<Result<Vec<u8>, TransferError>>,
    remaining: u64,
    finished: bool,
    sequencer: tokio::task::JoinHandle<()>,
}

impl futures::Stream for DownloadStream {
    type Item = Result<Vec<u8>, TransferError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;

        if self.finished {
            return Poll::Ready(None);
        }
        match self.receiver.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(bytes))) => {
                let Some(remaining) = self.remaining.checked_sub(bytes.len() as u64) else {
                    self.finished = true;
                    self.sequencer.abort();
                    return Poll::Ready(Some(Err(TransferError::UnexpectedResponse)));
                };
                self.remaining = remaining;
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(err))) => {
                self.finished = true;
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                self.finished = true;
                let result = (self.remaining != 0).then_some(Err(
                    TransferError::IncompleteDownload {
                        remaining: self.remaining,
                    },
                ));
                Poll::Ready(result)
            }
        }
    }
}

impl Drop for DownloadStream {
    fn drop(&mut self) {
        self.sequencer.abort();
    }
}

struct StreamChunkPermits {
    _local: OwnedSemaphorePermit,
    _shared: Option<GatePermit>,
}

struct DownloadStreamWork {
    slots: Arc<Semaphore>,
    jobs: std::sync::Mutex<std::ops::Range<u64>>,
}

impl DownloadStreamWork {
    fn new(plan: DownloadPlan, workers: usize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(workers)),
            jobs: std::sync::Mutex::new(plan.jobs()),
        }
    }

    async fn next(
        &self,
        gate: Option<&MemoryGate>,
        priority: bool,
    ) -> Option<(u64, StreamChunkPermits)> {
        // Claim a chunk only once both budgets are available. Otherwise a
        // waiter could hold the head of the stream behind buffered later chunks.
        let local = self
            .slots
            .clone()
            .acquire_owned()
            .await
            .expect("stream semaphore is never closed");
        let shared = match gate {
            Some(gate) => Some(gate.acquire(priority).await),
            None => None,
        };
        let chunk = self
            .jobs
            .lock()
            .expect("download work queue poisoned")
            .next()?;
        Some((
            chunk,
            StreamChunkPermits {
                _local: local,
                _shared: shared,
            },
        ))
    }
}

type CompletedDownloadChunk = (u64, Vec<u8>, StreamChunkPermits);

fn start_download_stream(
    plan: DownloadPlan,
    mut workers: JoinSet<Result<(), TransferError>>,
    mut completed: tokio::sync::mpsc::Receiver<CompletedDownloadChunk>,
) -> DownloadStream {
    let (output, receiver) = tokio::sync::mpsc::channel(workers.len().clamp(1, 2));
    let sequencer = tokio::spawn(async move {
        let result = sequence_download(plan, &mut workers, &mut completed, &output).await;
        // Abort outstanding workers and release queued permits before sending a terminal error.
        drop(workers);
        drop(completed);
        if let Err(err) = result {
            let _ = output.send(Err(err)).await;
        }
    });
    DownloadStream {
        receiver,
        sequencer,
        remaining: plan.remaining_from(plan.first_chunk),
        finished: false,
    }
}

async fn sequence_download(
    plan: DownloadPlan,
    workers: &mut JoinSet<Result<(), TransferError>>,
    completed: &mut tokio::sync::mpsc::Receiver<CompletedDownloadChunk>,
    output: &tokio::sync::mpsc::Sender<Result<Vec<u8>, TransferError>>,
) -> Result<(), TransferError> {
    use std::collections::BTreeMap;

    let mut pending = BTreeMap::new();
    let mut next_chunk = plan.first_chunk;
    while next_chunk < plan.end_chunk {
        tokio::select! {
            biased;
            Some(result) = workers.join_next(), if !workers.is_empty() => {
                result.map_err(|_| TransferError::Join)??;
            }
            entry = completed.recv() => {
                let Some((chunk, bytes, permits)) = entry else {
                    // Worker senders can disappear before their tasks become joinable.
                    // Preserve any worker error before reporting an incomplete stream.
                    while let Some(result) = workers.join_next().await {
                        result.map_err(|_| TransferError::Join)??;
                    }
                    return Err(TransferError::IncompleteDownload {
                        remaining: plan.remaining_from(next_chunk),
                    });
                };
                if chunk < next_chunk
                    || chunk >= plan.end_chunk
                    || pending.insert(chunk, (bytes, permits)).is_some()
                {
                    return Err(TransferError::UnexpectedResponse);
                }
                while let Some((bytes, permits)) = pending.remove(&next_chunk) {
                    if output.send(Ok(bytes)).await.is_err() {
                        return Ok(());
                    }
                    drop(permits);
                    next_chunk += 1;
                }
            }
        }
    }
    Ok(())
}

pub async fn download_stream(
    client: Arc<Client>,
    dc_id: i32,
    location: types::InputFileLocation,
    size: u64,
    options: TransferOptions,
) -> Result<DownloadStream, TransferError> {
    download_stream_with_refresh(client, dc_id, location, size, options, None).await
}

pub async fn download_stream_with_refresh(
    client: Arc<Client>,
    dc_id: i32,
    location: types::InputFileLocation,
    size: u64,
    options: TransferOptions,
    refresh: Option<DocumentRefresh>,
) -> Result<DownloadStream, TransferError> {
    let plan = DownloadPlan::new(size, 0, size, options.chunk_size)?;
    download_stream_inner(
        vec![DownloadSource {
            client,
            dc_id,
            location,
            refresh,
        }],
        plan,
        options,
    )
    .await
}

async fn download_stream_inner(
    sources: Vec<DownloadSource>,
    plan: DownloadPlan,
    options: TransferOptions,
) -> Result<DownloadStream, TransferError> {
    if sources.is_empty() {
        return Err(TransferError::UnexpectedResponse);
    }
    let workers_count = options.workers.max(1).min(plan.max_parallelism());
    let pool_size = options
        .pool_size
        .unwrap_or(workers_count.div_ceil(sources.len()))
        .max(1)
        .min(plan.max_parallelism());
    let prepared_sources =
        futures::future::join_all(sources.into_iter().map(|source| async move {
            let pool = source
                .client
                .media_session_pool(source.dc_id, pool_size)
                .await?;
            Ok::<_, TransferError>((
                source.client,
                source.dc_id,
                Arc::new(std::sync::RwLock::new(source.location)),
                source.refresh,
                pool,
            ))
        }))
        .await;
    let mut prepared = Vec::with_capacity(prepared_sources.len());
    for source in prepared_sources {
        prepared.push(source?);
    }
    let sources = Arc::new(prepared);
    let work = Arc::new(DownloadStreamWork::new(plan, workers_count));
    let (completed_tx, completed_rx) =
        tokio::sync::mpsc::channel::<CompletedDownloadChunk>(workers_count);
    let mut workers = JoinSet::new();

    for worker_index in 0..workers_count {
        let source_index = worker_index % sources.len();
        let (client, dc_id, location, refresh, pool) = &sources[source_index];
        let lane_index = worker_index / sources.len();
        let session = pool[lane_index % pool.len()].clone();
        let work = work.clone();
        let location = location.clone();
        let timeout = options.timeout;
        let completed_tx = completed_tx.clone();
        let client = client.clone();
        let refresh = refresh.clone();
        let dc_id = *dc_id;
        let gate = options.memory_gate.clone();
        let priority = options.priority;
        workers.spawn(async move {
            let mut cdn_state = CdnWorkerState::default();
            loop {
                let Some((chunk, permits)) = work.next(gate.as_ref(), priority).await else {
                    return Ok::<(), TransferError>(());
                };
                let offset = plan.offset(chunk);
                let expected = plan.expected(offset);
                let bytes = download_chunk_with_retries(
                    client.clone(),
                    dc_id,
                    pool_size,
                    session.clone(),
                    location.clone(),
                    refresh.clone(),
                    offset,
                    plan,
                    timeout,
                    &mut cdn_state,
                )
                .await?;
                if bytes.len() != expected {
                    return Err(TransferError::ShortChunk {
                        offset,
                        expected,
                        actual: bytes.len(),
                    });
                }
                if completed_tx.send((chunk, bytes, permits)).await.is_err() {
                    return Ok(());
                }
            }
        });
    }
    drop(completed_tx);

    Ok(start_download_stream(plan, workers, completed_rx))
}

/// Ordered bounded stream trimmed to an arbitrary byte range. Network reads
/// still occur on Telegram chunk boundaries, but callers receive exactly the
/// requested HTTP-style range.
pub struct RangedDownloadStream {
    inner: DownloadStream,
    skip: usize,
    remaining: u64,
}

impl futures::Stream for RangedDownloadStream {
    type Item = Result<Vec<u8>, TransferError>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.remaining == 0 {
            return std::task::Poll::Ready(None);
        }
        loop {
            match std::pin::Pin::new(&mut this.inner).poll_next(cx) {
                std::task::Poll::Pending => return std::task::Poll::Pending,
                std::task::Poll::Ready(None) => {
                    let remaining = std::mem::take(&mut this.remaining);
                    return std::task::Poll::Ready(Some(Err(
                        TransferError::IncompleteDownload { remaining },
                    )));
                }
                std::task::Poll::Ready(Some(Err(err))) => {
                    let remaining = std::mem::take(&mut this.remaining);
                    let err = match err {
                        TransferError::IncompleteDownload { .. } => {
                            TransferError::IncompleteDownload { remaining }
                        }
                        other => other,
                    };
                    return std::task::Poll::Ready(Some(Err(err)));
                }
                std::task::Poll::Ready(Some(Ok(chunk))) => {
                    if this.skip >= chunk.len() {
                        this.skip -= chunk.len();
                        continue;
                    }
                    let start = this.skip;
                    this.skip = 0;
                    let available = chunk.len() - start;
                    let take = available.min(usize::try_from(this.remaining).unwrap_or(usize::MAX));
                    let bytes = if start == 0 && take == chunk.len() {
                        chunk
                    } else {
                        chunk[start..start + take].to_vec()
                    };
                    this.remaining -= take as u64;
                    if bytes.is_empty() {
                        continue;
                    }
                    return std::task::Poll::Ready(Some(Ok(bytes)));
                }
            }
        }
    }
}

pub async fn download_stream_range(
    client: Arc<Client>,
    dc_id: i32,
    location: types::InputFileLocation,
    size: u64,
    start: u64,
    end_inclusive: u64,
    options: TransferOptions,
    refresh: Option<DocumentRefresh>,
) -> Result<RangedDownloadStream, TransferError> {
    download_stream_multi_range(
        vec![DownloadSource {
            client,
            dc_id,
            location,
            refresh,
        }],
        size,
        start,
        end_inclusive,
        options,
    )
    .await
}

/// Ordered bounded range stream striped across multiple account-specific
/// sources. `options.pool_size` is lanes per account; total Telegram lanes are
/// pool_size × sources.len(), so callers must size admission accordingly.
pub async fn download_stream_multi_range(
    sources: Vec<DownloadSource>,
    size: u64,
    start: u64,
    end_inclusive: u64,
    options: TransferOptions,
) -> Result<RangedDownloadStream, TransferError> {
    if start >= size || end_inclusive < start || sources.is_empty() {
        return Err(TransferError::UnexpectedResponse);
    }
    let end_inclusive = end_inclusive.min(size.saturating_sub(1));
    let end_exclusive = end_inclusive.saturating_add(1);
    let plan = DownloadPlan::new(size, start, end_exclusive, options.chunk_size)?;
    let aligned_start = plan.offset(plan.first_chunk);
    let inner = download_stream_inner(sources, plan, options).await?;
    Ok(RangedDownloadStream {
        inner,
        skip: (start - aligned_start) as usize,
        remaining: end_inclusive - start + 1,
    })
}

/// Process-wide transfer admission control. This is the memory invariant used
/// by network-facing applications: accepted streams are bounded both by count
/// and by a conservative in-flight plaintext byte budget. Excess work must be
/// queued or rejected by the caller instead of being allowed to grow memory
/// without bound.
#[derive(Clone)]
pub struct TransferAdmission {
    max_streams: usize,
    streams: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    stream_cost_bytes: u32,
}

pub struct TransferLease {
    _stream_permit: tokio::sync::OwnedSemaphorePermit,
    _byte_permit: tokio::sync::OwnedSemaphorePermit,
}

impl TransferAdmission {
    pub fn new(
        max_streams: usize,
        max_inflight_bytes: usize,
        workers_per_stream: usize,
        chunk_size: usize,
    ) -> Self {
        let stream_cost = workers_per_stream.max(1) * chunk_size.max(1) * 2;
        Self {
            max_streams: max_streams.max(1),
            streams: Arc::new(Semaphore::new(max_streams.max(1))),
            bytes: Arc::new(Semaphore::new(max_inflight_bytes.max(stream_cost))),
            stream_cost_bytes: stream_cost.min(u32::MAX as usize) as u32,
        }
    }

    pub async fn acquire(&self) -> Result<TransferLease, TransferError> {
        let stream_permit = self
            .streams
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| TransferError::UnexpectedResponse)?;
        let byte_permit = self
            .bytes
            .clone()
            .acquire_many_owned(self.stream_cost_bytes)
            .await
            .map_err(|_| TransferError::UnexpectedResponse)?;
        Ok(TransferLease {
            _stream_permit: stream_permit,
            _byte_permit: byte_permit,
        })
    }

    pub fn active_streams(&self) -> usize {
        self.max_streams
            .saturating_sub(self.streams.available_permits())
    }

    pub fn available_stream_permits(&self) -> usize {
        self.streams.available_permits()
    }

    pub fn try_acquire(&self) -> Result<Option<TransferLease>, TransferError> {
        self.try_acquire_cost(self.stream_cost_bytes as usize)
    }

    /// Try admitting a stream with an exact plaintext in-flight budget. The
    /// caller chooses this from the worker count it will actually use, allowing
    /// high parallelism for a few streams and degraded but safe parallelism
    /// under load.
    pub fn try_acquire_cost(
        &self,
        cost_bytes: usize,
    ) -> Result<Option<TransferLease>, TransferError> {
        let Ok(stream_permit) = self.streams.clone().try_acquire_owned() else {
            return Ok(None);
        };
        let cost = cost_bytes.min(u32::MAX as usize) as u32;
        let Ok(byte_permit) = self.bytes.clone().try_acquire_many_owned(cost) else {
            return Ok(None);
        };
        Ok(Some(TransferLease {
            _stream_permit: stream_permit,
            _byte_permit: byte_permit,
        }))
    }
}

pub fn is_auth_key_invalid(err: &TransferError) -> bool {
    match err {
        TransferError::Session(SessionError::AuthKeyUnregistered) => true,
        TransferError::Session(SessionError::Rpc { code: 401, message }) => {
            message == "AUTH_KEY_UNREGISTERED"
        }
        TransferError::Client(ClientError::Session(SessionError::AuthKeyUnregistered)) => true,
        TransferError::Client(ClientError::Session(SessionError::Rpc { code: 401, message })) => {
            message == "AUTH_KEY_UNREGISTERED"
        }
        _ => false,
    }
}

#[derive(Clone)]
pub struct PhotoDownload {
    pub dc_id: i32,
    pub location: types::InputFileLocation,
    pub size: u64,
    pub width: i32,
    pub height: i32,
    pub size_type: String,
}

/// Select a downloadable photo size. When `preferred_type` is absent the
/// largest non-cached size is selected; stripped/cached inline placeholders
/// are intentionally skipped because they are not independently downloadable.
pub fn photo_download_source(
    photo: &types::ctor::Photo,
    preferred_type: Option<&str>,
) -> Option<PhotoDownload> {
    let mut selected: Option<(String, i32, i32, u64)> = None;
    for size in &photo.sizes {
        let (size_type, width, height, bytes) = match size {
            types::PhotoSize::PhotoSize(value) => (
                value.r#type.clone(),
                value.w,
                value.h,
                value.size.max(0) as u64,
            ),
            types::PhotoSize::PhotoSizeProgressive(value) => (
                value.r#type.clone(),
                value.w,
                value.h,
                value.sizes.iter().copied().max().unwrap_or_default().max(0) as u64,
            ),
            _ => continue,
        };
        if bytes == 0 || size_type.is_empty() {
            continue;
        }
        if let Some(preferred) = preferred_type {
            if size_type != preferred {
                continue;
            }
        }
        let replace = selected
            .as_ref()
            .is_none_or(|(_, _, _, selected_bytes)| bytes >= *selected_bytes);
        if replace {
            selected = Some((size_type, width, height, bytes));
        }
    }
    let (size_type, width, height, bytes) = selected?;
    Some(PhotoDownload {
        dc_id: photo.dc_id,
        location: types::InputFileLocation::InputPhotoFileLocation(
            types::ctor::InputPhotoFileLocation {
                id: photo.id,
                access_hash: photo.access_hash,
                file_reference: TlBytes(photo.file_reference.0.clone()),
                thumb_size: size_type.clone(),
            },
        ),
        size: bytes,
        width,
        height,
        size_type,
    })
}

pub async fn download_photo(
    client: Arc<Client>,
    photo: &types::ctor::Photo,
    path: impl AsRef<Path>,
    preferred_type: Option<&str>,
    options: TransferOptions,
) -> Result<DownloadedFile, TransferError> {
    let source =
        photo_download_source(photo, preferred_type).ok_or(TransferError::UnexpectedResponse)?;
    download_file(
        client,
        source.dc_id,
        source.location,
        source.size,
        path,
        options,
    )
    .await
}

pub async fn send_uploaded_document_custom(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    mime_type: String,
    file_name: String,
    mut attributes: Vec<types::DocumentAttribute>,
    caption: String,
    force_file: bool,
) -> Result<SentDocument, TransferError> {
    if !attributes.iter().any(|attribute| {
        matches!(
            attribute,
            types::DocumentAttribute::DocumentAttributeFilename(_)
        )
    }) {
        attributes.push(types::DocumentAttribute::DocumentAttributeFilename(
            types::ctor::DocumentAttributeFilename { file_name },
        ));
    }
    let media =
        types::InputMedia::InputMediaUploadedDocument(types::ctor::InputMediaUploadedDocument {
            nosound_video: false,
            force_file,
            spoiler: false,
            file: Box::new(uploaded.input_file),
            thumb: None,
            mime_type,
            attributes,
            stickers: None,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        });
    send_media_document(client, peer, media, caption).await
}

pub async fn send_uploaded_sticker(
    client: Arc<Client>,
    uploaded: UploadedFile,
    peer: types::InputPeer,
    width: i32,
    height: i32,
    emoji: String,
) -> Result<SentDocument, TransferError> {
    let attributes = vec![
        types::DocumentAttribute::DocumentAttributeImageSize(
            types::ctor::DocumentAttributeImageSize {
                w: width,
                h: height,
            },
        ),
        types::DocumentAttribute::DocumentAttributeSticker(types::ctor::DocumentAttributeSticker {
            mask: false,
            alt: emoji,
            stickerset: Box::new(types::InputStickerSet::InputStickerSetEmpty(
                types::ctor::InputStickerSetEmpty {},
            )),
            mask_coords: None,
        }),
    ];
    send_uploaded_document_custom(
        client,
        uploaded,
        peer,
        "image/webp".to_string(),
        "sticker.webp".to_string(),
        attributes,
        String::new(),
        false,
    )
    .await
}

#[derive(Clone)]
pub struct DocumentThumbnail {
    pub dc_id: i32,
    pub location: types::InputFileLocation,
    pub size: u64,
    pub width: i32,
    pub height: i32,
    pub size_type: String,
}

pub fn document_thumbnail_source(
    document: &types::ctor::Document,
    preferred_type: Option<&str>,
) -> Option<DocumentThumbnail> {
    let mut selected: Option<(String, i32, i32, u64)> = None;
    for size in document.thumbs.as_ref()? {
        let (size_type, width, height, bytes) = match size {
            types::PhotoSize::PhotoSize(value) => (
                value.r#type.clone(),
                value.w,
                value.h,
                value.size.max(0) as u64,
            ),
            types::PhotoSize::PhotoSizeProgressive(value) => (
                value.r#type.clone(),
                value.w,
                value.h,
                value.sizes.iter().copied().max().unwrap_or_default().max(0) as u64,
            ),
            _ => continue,
        };
        if let Some(preferred) = preferred_type {
            if size_type != preferred {
                continue;
            }
        }
        let replace = selected
            .as_ref()
            .is_none_or(|(_, _, _, selected_bytes)| bytes >= *selected_bytes);
        if replace {
            selected = Some((size_type, width, height, bytes));
        }
    }
    let (size_type, width, height, bytes) = selected?;
    Some(DocumentThumbnail {
        dc_id: document.dc_id,
        location: types::InputFileLocation::InputDocumentFileLocation(
            types::ctor::InputDocumentFileLocation {
                id: document.id,
                access_hash: document.access_hash,
                file_reference: TlBytes(document.file_reference.0.clone()),
                thumb_size: size_type.clone(),
            },
        ),
        size: bytes,
        width,
        height,
        size_type,
    })
}

pub async fn download_document_thumbnail(
    client: Arc<Client>,
    document: &types::ctor::Document,
    path: impl AsRef<Path>,
    preferred_type: Option<&str>,
    options: TransferOptions,
) -> Result<DownloadedFile, TransferError> {
    let source = document_thumbnail_source(document, preferred_type)
        .ok_or(TransferError::UnexpectedResponse)?;
    download_file(
        client,
        source.dc_id,
        source.location,
        source.size,
        path,
        options,
    )
    .await
}

/// Prepare an uploaded or external photo or document for an album in `peer`.
/// This registers the media with Telegram without posting a message, and
/// returns a reference for [`send_media_group_with_options`]. For a local file,
/// upload the bytes first and use its `InputFile` in an uploaded-media input.
/// For external inputs Telegram fetches the URL. Use the same destination for
/// preparation and sending, and do not assume the resulting file reference
/// remains valid indefinitely.
pub async fn prepare_album_media(
    client: Arc<Client>,
    peer: types::InputPeer,
    media: types::InputMedia,
) -> Result<types::InputMedia, TransferError> {
    let request = album_upload_request(peer, media)?;
    let response = client
        .invoke_with_retry(&request, Duration::from_secs(30), RetryPolicy::Never)
        .await?;
    prepared_album_media(&request.media, response)
}

fn album_upload_request(
    peer: types::InputPeer,
    media: types::InputMedia,
) -> Result<functions::MessagesUploadMedia, ClientError> {
    if matches!(peer, types::InputPeer::InputPeerEmpty(_)) {
        return Err(ClientError::InvalidArgument(
            "album preparation requires a concrete peer",
        ));
    }
    if matches!(&media, types::InputMedia::InputMediaUploadedPhoto(value) if value.live_photo != value.video.is_some())
    {
        return Err(ClientError::InvalidArgument(
            "an uploaded live photo requires both the live-photo flag and its video reference",
        ));
    }
    if !matches!(
        media,
        types::InputMedia::InputMediaUploadedPhoto(_)
            | types::InputMedia::InputMediaPhotoExternal(_)
            | types::InputMedia::InputMediaUploadedDocument(_)
            | types::InputMedia::InputMediaDocumentExternal(_)
    ) {
        return Err(ClientError::InvalidArgument(
            "album preparation requires an uploaded or external photo or document",
        ));
    }
    Ok(functions::MessagesUploadMedia {
        business_connection_id: None,
        peer: Box::new(peer),
        media: Box::new(media),
    })
}

fn album_photo_id(photo: types::Photo) -> Option<Box<types::InputPhoto>> {
    let types::Photo::Photo(photo) = photo else {
        return None;
    };
    (photo.id != 0).then(|| {
        Box::new(
            types::ctor::InputPhoto {
                id: photo.id,
                access_hash: photo.access_hash,
                file_reference: photo.file_reference,
            }
            .into(),
        )
    })
}

fn registered_document_id(document: types::Document) -> Option<Box<types::InputDocument>> {
    let types::Document::Document(document) = document else {
        return None;
    };
    (document.id != 0).then(|| {
        Box::new(
            types::ctor::InputDocument {
                id: document.id,
                access_hash: document.access_hash,
                file_reference: document.file_reference,
            }
            .into(),
        )
    })
}

fn prepared_album_media(
    input: &types::InputMedia,
    response: types::MessageMedia,
) -> Result<types::InputMedia, TransferError> {
    use types::{InputMedia, MessageMedia};
    match (input, response) {
        (
            InputMedia::InputMediaUploadedPhoto(_) | InputMedia::InputMediaPhotoExternal(_),
            MessageMedia::MessageMediaPhoto(media),
        ) => {
            let (spoiler, ttl_seconds, live_photo, video) = match input {
                InputMedia::InputMediaUploadedPhoto(value) => (
                    value.spoiler,
                    value.ttl_seconds,
                    value.live_photo,
                    value.video.as_ref(),
                ),
                InputMedia::InputMediaPhotoExternal(value) => {
                    (value.spoiler, value.ttl_seconds, false, None)
                }
                _ => unreachable!("matched photo input"),
            };
            let id = media
                .photo
                .and_then(|photo| album_photo_id(*photo))
                .ok_or(TransferError::UnexpectedResponse)?;
            let video = if live_photo {
                Some(
                    media
                        .video
                        .and_then(|document| registered_document_id(*document))
                        .or_else(|| video.cloned())
                        .ok_or(TransferError::UnexpectedResponse)?,
                )
            } else {
                None
            };
            Ok(types::ctor::InputMediaPhoto {
                spoiler,
                live_photo,
                id,
                ttl_seconds,
                video,
            }
            .into())
        }
        (
            InputMedia::InputMediaUploadedDocument(_) | InputMedia::InputMediaDocumentExternal(_),
            MessageMedia::MessageMediaDocument(media),
        ) => {
            let (spoiler, ttl_seconds, cover, video_timestamp) = match input {
                InputMedia::InputMediaUploadedDocument(value) => (
                    value.spoiler,
                    value.ttl_seconds,
                    value.video_cover.as_ref(),
                    value.video_timestamp,
                ),
                InputMedia::InputMediaDocumentExternal(value) => (
                    value.spoiler,
                    value.ttl_seconds,
                    value.video_cover.as_ref(),
                    value.video_timestamp,
                ),
                _ => unreachable!("matched document input"),
            };
            let id = media
                .document
                .and_then(|document| registered_document_id(*document))
                .ok_or(TransferError::UnexpectedResponse)?;
            let video_cover = media
                .video_cover
                .and_then(|photo| album_photo_id(*photo))
                .or_else(|| cover.cloned());
            Ok(types::ctor::InputMediaDocument {
                spoiler,
                id,
                video_cover,
                video_timestamp,
                ttl_seconds,
                query: None,
            }
            .into())
        }
        _ => Err(TransferError::UnexpectedResponse),
    }
}

pub struct MediaGroupItem {
    pub media: types::InputMedia,
    pub caption: String,
    pub entities: Option<Vec<types::MessageEntity>>,
}

impl MediaGroupItem {
    pub fn new(media: types::InputMedia) -> Self {
        Self {
            media,
            caption: String::new(),
            entities: None,
        }
    }
}

/// Routing and delivery options for [`send_media_group_with_options`].
#[derive(Clone, Debug, Default)]
pub struct SendMediaGroupOptions {
    /// Optional reply target or topic routing.
    pub reply: Option<TextReply>,
    /// Scheduled send date as a Unix timestamp in seconds.
    pub schedule_date: Option<i32>,
    /// Send without a notification sound.
    pub silent: bool,
    /// Request Telegram's protection against forwarding and saving.
    pub protect_content: bool,
    /// Place captions above the media where supported.
    pub caption_above_media: bool,
    /// Explicit sender identity for this request. Telegram checks eligibility.
    pub send_as: Option<types::InputPeer>,
    /// Animated message effect ID from Telegram's catalog, not a document ID.
    pub effect: Option<i64>,
}

/// Send two to ten prepared media items as a reply, into a topic, or on a schedule.
/// This helper does not upload media. Use each item's `entities` for caption formatting.
/// Returns the IDs Telegram mapped to this request in input order. An item with
/// no unambiguous mapping has `None` in its slot; this does not mean it failed
/// and is not a reason to resend. A queued album's IDs are from the schedule queue.
pub async fn send_media_group_with_options(
    client: Arc<Client>,
    peer: types::InputPeer,
    items: Vec<MediaGroupItem>,
    options: SendMediaGroupOptions,
) -> Result<Vec<Option<i32>>, TransferError> {
    if !(2..=10).contains(&items.len()) {
        return Err(ClientError::InvalidArgument("media group requires two to ten items").into());
    }
    let request = media_group_request(peer, items, options)?;
    let response = invoke_media_group(&client, &request).await?;
    Ok(mapped_media_group_ids(&request.multi_media, &response))
}

fn media_group_request(
    peer: types::InputPeer,
    items: Vec<MediaGroupItem>,
    options: SendMediaGroupOptions,
) -> Result<functions::MessagesSendMultiMedia, ClientError> {
    let reply_to = options.reply.map(text_reply_input).transpose()?.flatten();
    let send_as = send_as_input(options.send_as)?;
    let mut random_ids = HashSet::with_capacity(items.len());
    Ok(functions::MessagesSendMultiMedia {
        silent: options.silent,
        background: false,
        clear_draft: false,
        noforwards: options.protect_content,
        update_stickersets_order: false,
        invert_media: options.caption_above_media,
        allow_paid_floodskip: false,
        peer: Box::new(peer),
        reply_to: reply_to.map(Box::new),
        multi_media: items
            .into_iter()
            .map(|item| {
                let random_id = loop {
                    let id = rand::random::<i64>();
                    if id != 0 && random_ids.insert(id) {
                        break id;
                    }
                };
                types::ctor::InputSingleMedia {
                    media: Box::new(item.media),
                    random_id,
                    message: item.caption,
                    entities: item.entities,
                }
                .into()
            })
            .collect(),
        schedule_date: options.schedule_date,
        send_as,
        quick_reply_shortcut: None,
        effect: options.effect,
        allow_paid_stars: None,
    })
}

async fn invoke_media_group(
    client: &Client,
    request: &functions::MessagesSendMultiMedia,
) -> Result<types::Updates, TransferError> {
    Ok(client
        .invoke(request, Duration::from_secs(30))
        .await
        .map_err(ClientError::from)?)
}

fn mapped_media_group_ids(
    items: &[types::InputSingleMedia],
    response: &types::Updates,
) -> Vec<Option<i32>> {
    let updates = match response {
        types::Updates::Updates(value) => value.updates.as_slice(),
        types::Updates::UpdatesCombined(value) => value.updates.as_slice(),
        types::Updates::UpdateShort(value) => std::slice::from_ref(value.update.as_ref()),
        _ => &[],
    };
    items
        .iter()
        .map(|item| {
            let types::InputSingleMedia::InputSingleMedia(item) = item;
            let mut ids = updates.iter().filter_map(|update| match update {
                types::Update::UpdateMessageID(value)
                    if value.random_id == item.random_id && value.id > 0 =>
                {
                    Some(value.id)
                }
                _ => None,
            });
            let id = ids.next()?;
            ids.all(|other| other == id).then_some(id)
        })
        .collect()
}

pub async fn send_media_group(
    client: Arc<Client>,
    peer: types::InputPeer,
    items: Vec<MediaGroupItem>,
) -> Result<Vec<i32>, TransferError> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    let request = media_group_request(peer, items, SendMediaGroupOptions::default())?;
    let response = invoke_media_group(&client, &request).await?;
    let mut ids = Vec::new();
    let updates: &[types::Update] = match &response {
        types::Updates::Updates(value) => &value.updates,
        types::Updates::UpdatesCombined(value) => &value.updates,
        _ => &[],
    };
    for update in updates {
        let message = match update {
            types::Update::UpdateNewMessage(value) => Some(&value.message),
            types::Update::UpdateNewChannelMessage(value) => Some(&value.message),
            types::Update::UpdateMessageID(_) => None,
            _ => None,
        };
        if let Some(message) = message {
            if let types::Message::Message(value) = message.as_ref() {
                ids.push(value.id);
            }
        }
    }
    Ok(ids)
}

pub async fn set_profile_photo(
    client: Arc<Client>,
    path: impl AsRef<Path>,
    fallback: bool,
    options: TransferOptions,
) -> Result<types::PhotosPhoto, TransferError> {
    let file_name = path
        .as_ref()
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("profile.jpg")
        .to_string();
    let uploaded = upload_file(client.clone(), path, file_name, options).await?;
    crate::methods::users::photos::upload_profile_photo_file(client, uploaded.input_file, fallback)
        .await
        .map_err(TransferError::from)
}

pub async fn set_channel_photo(
    client: Arc<Client>,
    channel: types::InputChannel,
    path: impl AsRef<Path>,
    options: TransferOptions,
) -> Result<(), TransferError> {
    let path = path.as_ref();
    let file_name = path_file_name(path);
    let uploaded = upload_file(client.clone(), path, file_name, options).await?;
    let _: types::Updates = client
        .invoke(
            &functions::ChannelsEditPhoto {
                channel: Box::new(channel),
                photo: Box::new(uploaded_chat_photo(uploaded)),
            },
            Duration::from_secs(30),
        )
        .await?;
    Ok(())
}

/// Build a static chat-photo constructor from an upload produced by
/// [`upload_file`] or [`upload_bytes`]. The upload is moved without changing
/// its file ID, name, part count, or checksum.
pub fn uploaded_chat_photo(uploaded: UploadedFile) -> types::InputChatPhoto {
    types::ctor::InputChatUploadedPhoto {
        file: Some(Box::new(uploaded.input_file)),
        video: None,
        video_start_ts: None,
        video_emoji_markup: None,
    }
    .into()
}

/// Build an animated chat-photo constructor from a square video upload.
/// Telegram validates the codec, duration, dimensions, and optional frame
/// timestamp. Use [`upload_file`] or [`upload_bytes`] first.
pub fn uploaded_chat_video(
    uploaded: UploadedFile,
    video_start_timestamp: Option<f64>,
) -> types::InputChatPhoto {
    types::ctor::InputChatUploadedPhoto {
        file: None,
        video: Some(Box::new(uploaded.input_file)),
        video_start_ts: video_start_timestamp,
        video_emoji_markup: None,
    }
    .into()
}

/// Upload a local static photo and set it on a basic group, supergroup, or
/// channel. For in-memory data, progress reporting, or explicit cancellation,
/// use [`upload_bytes`] or the progress upload variants, build the media with
/// [`uploaded_chat_photo`], and pass it to `photos::set_chat_photo`.
pub async fn set_chat_photo_from_file(
    client: Arc<Client>,
    peer: types::InputPeer,
    path: impl AsRef<Path>,
    options: TransferOptions,
) -> Result<types::Updates, TransferError> {
    let path = path.as_ref();
    let uploaded = upload_file(client.clone(), path, path_file_name(path), options).await?;
    crate::methods::users::photos::set_chat_photo(client, peer, uploaded_chat_photo(uploaded))
        .await
        .map_err(TransferError::from)
}

/// Upload a local square video and set it as a chat's animated photo. The
/// optional timestamp chooses the static preview frame and is passed to
/// Telegram unchanged. Telegram validates video format and administrator
/// permissions.
pub async fn set_chat_video_from_file(
    client: Arc<Client>,
    peer: types::InputPeer,
    path: impl AsRef<Path>,
    video_start_timestamp: Option<f64>,
    options: TransferOptions,
) -> Result<types::Updates, TransferError> {
    let path = path.as_ref();
    let uploaded = upload_file(client.clone(), path, path_file_name(path), options).await?;
    crate::methods::users::photos::set_chat_photo(
        client,
        peer,
        uploaded_chat_video(uploaded, video_start_timestamp),
    )
    .await
    .map_err(TransferError::from)
}

pub async fn download_sent_document(
    client: Arc<Client>,
    document: &SentDocument,
    output: impl AsRef<Path>,
    options: TransferOptions,
) -> Result<DownloadedFile, TransferError> {
    download_file(
        client,
        document.dc_id,
        document.location(),
        document.size,
        output,
        options,
    )
    .await
}

/// Download an extracted document with the progress behavior of
/// [`download_file_with_progress`].
pub async fn download_sent_document_with_progress(
    client: Arc<Client>,
    document: &SentDocument,
    output: impl AsRef<Path>,
    options: TransferOptions,
    progress: impl FnMut(DownloadProgress) + Send,
) -> Result<DownloadedFile, TransferError> {
    download_file_with_progress(
        DownloadSource {
            client,
            dc_id: document.dc_id,
            location: document.location(),
            refresh: None,
        },
        document.size,
        output,
        options,
        progress,
    )
    .await
}

pub fn sent_document_input(document: &SentDocument) -> Option<types::InputDocument> {
    document.input_document()
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chat_photo_upload_constructors_choose_static_file_or_video() {
        use types::ctor;
        let file: types::InputFile = ctor::InputFileBig {
            id: 6,
            parts: 2,
            name: "avatar.bin".into(),
        }
        .into();
        let uploaded = UploadedFile {
            input_file: file.clone(),
            size: 600_000,
            parts: 2,
        };
        let types::InputChatPhoto::InputChatUploadedPhoto(photo) =
            uploaded_chat_photo(uploaded.clone())
        else {
            panic!("static upload must produce an uploaded chat photo");
        };
        assert_eq!(photo.file.as_deref(), Some(&file));
        assert!(photo.video.is_none() && photo.video_start_ts.is_none());
        assert!(photo.video_emoji_markup.is_none());

        let types::InputChatPhoto::InputChatUploadedPhoto(video) =
            uploaded_chat_video(uploaded, Some(1.25))
        else {
            panic!("video upload must produce an uploaded chat photo");
        };
        assert_eq!(video.video.as_deref(), Some(&file));
        assert_eq!(video.video_start_ts, Some(1.25));
        assert!(video.file.is_none() && video.video_emoji_markup.is_none());
    }

    #[test]
    fn profile_audio_upload_registers_music_and_thumbnail_for_self() {
        use crate::tl::{TlRead, TlWrite};
        use types::ctor;
        let file: types::InputFile = ctor::InputFileBig {
            id: 4,
            parts: 3,
            name: "track.flac".into(),
        }
        .into();
        let thumb: types::InputFile = ctor::InputFileBig {
            id: 5,
            parts: 1,
            name: "cover.jpg".into(),
        }
        .into();
        let options = ProfileAudioUploadOptions {
            file_name: "Track.flac".into(),
            mime_type: "audio/flac".into(),
            duration: 180,
            title: Some("Track".into()),
            performer: Some("Artist".into()),
            thumbnail: Some(UploadedFile {
                input_file: thumb.clone(),
                size: 20,
                parts: 1,
            }),
        };
        let bytes = profile_audio_upload_request(false, file.clone(), options.clone())
            .unwrap()
            .write_vec();
        let mut body = bytes.as_slice();
        let decoded = functions::MessagesUploadMedia::read_body(&mut body).unwrap();
        assert!(body.is_empty());
        assert!(decoded.business_connection_id.is_none());
        assert!(matches!(*decoded.peer, types::InputPeer::InputPeerSelf(_)));
        let types::InputMedia::InputMediaUploadedDocument(media) = *decoded.media else {
            panic!("expected uploaded document");
        };
        assert_eq!(*media.file, file);
        assert_eq!(media.thumb.as_deref(), Some(&thumb));
        assert_eq!(media.mime_type, "audio/flac");
        assert!(!media.force_file);
        assert_eq!(
            media.attributes,
            vec![
                ctor::DocumentAttributeFilename {
                    file_name: "Track.flac".into()
                }
                .into(),
                ctor::DocumentAttributeAudio {
                    voice: false,
                    duration: 180,
                    title: Some("Track".into()),
                    performer: Some("Artist".into()),
                    waveform: None
                }
                .into(),
            ]
        );
        assert!(profile_audio_upload_request(true, file.clone(), options.clone()).is_err());
        assert!(
            profile_audio_upload_request(
                false,
                file,
                ProfileAudioUploadOptions {
                    duration: -1,
                    ..options
                }
            )
            .is_err()
        );
    }

    #[test]
    fn profile_audio_registration_requires_a_document_and_preserves_its_reference() {
        use types::ctor;
        let reference = TlBytes(vec![0xff, 0, 0x80]);
        let document = ctor::Document {
            id: 9_000_000_001,
            access_hash: -16,
            file_reference: reference.clone(),
            date: 3,
            mime_type: "audio/flac".into(),
            size: 80,
            thumbs: None,
            video_thumbs: None,
            dc_id: 2,
            attributes: vec![],
        };
        let media = |document| -> types::MessageMedia {
            ctor::MessageMediaDocument {
                nopremium: false,
                spoiler: false,
                video: false,
                round: false,
                voice: false,
                document,
                alt_documents: None,
                video_cover: None,
                video_timestamp: None,
                ttl_seconds: None,
            }
            .into()
        };
        assert_eq!(
            registered_profile_audio(media(Some(Box::new(document.into())))).unwrap(),
            ctor::InputDocument {
                id: 9_000_000_001,
                access_hash: -16,
                file_reference: reference
            }
            .into()
        );
        assert!(matches!(
            registered_profile_audio(media(None)),
            Err(TransferError::UnexpectedResponse)
        ));
        assert!(matches!(
            registered_profile_audio(ctor::MessageMediaEmpty {}.into()),
            Err(TransferError::UnexpectedResponse)
        ));
    }

    #[test]
    fn album_request_routes_once_and_preserves_each_caption() {
        use types::ctor;
        let peer: types::InputPeer = ctor::InputPeerChannel {
            channel_id: 72,
            access_hash: 16,
        }
        .into();
        let sender: types::InputPeer = ctor::InputPeerSelf {}.into();
        let media: types::InputMedia = ctor::InputMediaEmpty {}.into();
        let bold: types::MessageEntity = ctor::MessageEntityBold {
            offset: 0,
            length: 3,
        }
        .into();
        let req = media_group_request(
            peer.clone(),
            vec![
                MediaGroupItem {
                    media: media.clone(),
                    caption: "one".into(),
                    entities: Some(vec![bold.clone()]),
                },
                MediaGroupItem::new(media),
            ],
            SendMediaGroupOptions {
                reply: Some(TextReply::Message {
                    message_id: 9,
                    forum_topic_id: Some(8),
                    quote: None,
                }),
                schedule_date: Some(100),
                silent: true,
                protect_content: true,
                caption_above_media: true,
                send_as: Some(sender.clone()),
                effect: Some(9_000_000_001),
            },
        )
        .unwrap();
        let bytes = crate::tl::TlWrite::write_vec(&req);
        let mut body = bytes.as_slice();
        let decoded: functions::MessagesSendMultiMedia =
            crate::tl::TlRead::read_body(&mut body).unwrap();
        assert!(body.is_empty());
        assert_eq!(decoded.effect, Some(9_000_000_001));
        assert_eq!(*req.peer, peer);
        assert_eq!(req.send_as.as_deref(), Some(&sender));
        assert_eq!(req.schedule_date, Some(100));
        assert!(req.silent && req.noforwards && req.invert_media);
        assert!(
            matches!(req.reply_to.as_deref(), Some(types::InputReplyTo::InputReplyToMessage(reply)) if (reply.reply_to_msg_id, reply.top_msg_id) == (9, Some(8)))
        );
        let [
            types::InputSingleMedia::InputSingleMedia(first),
            types::InputSingleMedia::InputSingleMedia(second),
        ] = req.multi_media.as_slice()
        else {
            panic!("expected two items")
        };
        assert_eq!(first.message, "one");
        assert_eq!(first.entities.as_deref(), Some(&[bold][..]));
        assert!(second.message.is_empty() && second.entities.is_none());
        assert_ne!(first.random_id, 0);
        assert_ne!(second.random_id, 0);
        assert_ne!(first.random_id, second.random_id);
    }

    #[test]
    fn album_ids_follow_request_order_and_leave_missing_or_conflicting_slots_empty() {
        use types::ctor;
        let items = [1, 2, 3, 4].map(|random_id| {
            ctor::InputSingleMedia {
                media: Box::new(ctor::InputMediaEmpty {}.into()),
                random_id,
                message: String::new(),
                entities: None,
            }
            .into()
        });
        let mapping = |random_id, id| ctor::UpdateMessageID { id, random_id }.into();
        let response = ctor::Updates {
            updates: vec![
                mapping(4, 20),
                mapping(9, 99),
                mapping(2, 40),
                mapping(2, 41),
                mapping(1, 30),
                mapping(4, 20),
            ],
            users: vec![],
            chats: vec![],
            date: 1,
            seq: 1,
        }
        .into();
        assert_eq!(
            mapped_media_group_ids(&items, &response),
            [Some(30), None, None, Some(20)]
        );
    }

    #[test]
    fn album_preparation_accepts_external_photo_and_preserves_the_reference() {
        use types::ctor;
        let peer: types::InputPeer = ctor::InputPeerChat { chat_id: 72 }.into();
        let source: types::InputMedia = ctor::InputMediaPhotoExternal {
            spoiler: true,
            url: "https://example.com/photo.jpg".into(),
            ttl_seconds: None,
        }
        .into();
        let request = album_upload_request(peer.clone(), source.clone()).unwrap();
        assert_eq!(*request.peer, peer);
        assert_eq!(*request.media, source);
        assert!(request.business_connection_id.is_none());
        let reference = TlBytes(b"photo-reference".to_vec());
        let photo = ctor::Photo {
            has_stickers: false,
            id: 81,
            access_hash: -17,
            file_reference: reference.clone(),
            date: 3,
            sizes: vec![],
            video_sizes: None,
            dc_id: 2,
        };
        let response = ctor::MessageMediaPhoto {
            spoiler: false,
            live_photo: false,
            photo: Some(Box::new(photo.into())),
            ttl_seconds: None,
            video: None,
        }
        .into();
        let result = prepared_album_media(&source, response).unwrap();
        assert!(
            matches!(result, types::InputMedia::InputMediaPhoto(value) if value.spoiler && matches!(&*value.id, types::InputPhoto::InputPhoto(id) if id.id == 81 && id.access_hash == -17 && id.file_reference == reference))
        );
    }

    #[test]
    fn album_preparation_preserves_live_photo_flag_and_video_together() {
        use types::ctor;
        let peer: types::InputPeer = ctor::InputPeerSelf {}.into();
        let mut input = ctor::InputMediaUploadedPhoto {
            spoiler: false,
            live_photo: true,
            file: Box::new(
                ctor::InputFileBig {
                    id: 6,
                    parts: 1,
                    name: "live.jpg".into(),
                }
                .into(),
            ),
            stickers: None,
            ttl_seconds: None,
            video: None,
        };
        assert!(album_upload_request(peer.clone(), input.clone().into()).is_err());
        let video: types::InputDocument = ctor::InputDocument {
            id: 70,
            access_hash: 5,
            file_reference: TlBytes(b"live-video".to_vec()),
        }
        .into();
        input.video = Some(Box::new(video.clone()));
        input.live_photo = false;
        assert!(album_upload_request(peer.clone(), input.clone().into()).is_err());
        input.live_photo = true;
        let request = album_upload_request(peer, input.into()).unwrap();
        let response = ctor::MessageMediaPhoto {
            spoiler: false,
            live_photo: false,
            photo: Some(Box::new(
                ctor::Photo {
                    has_stickers: false,
                    id: 82,
                    access_hash: 5,
                    file_reference: TlBytes(b"photo".to_vec()),
                    date: 3,
                    sizes: vec![],
                    video_sizes: None,
                    dc_id: 2,
                }
                .into(),
            )),
            ttl_seconds: None,
            video: None,
        }
        .into();
        let result = prepared_album_media(&request.media, response).unwrap();
        assert!(
            matches!(result, types::InputMedia::InputMediaPhoto(photo) if photo.live_photo && photo.video.as_deref() == Some(&video))
        );
    }

    #[test]
    fn album_preparation_preserves_document_options_and_refreshes_the_cover() {
        use types::ctor;
        let reference = TlBytes(b"document-reference".to_vec());
        let cover_ref = TlBytes(b"new-cover".to_vec());
        let source = ctor::InputMediaUploadedDocument {
            nosound_video: false,
            force_file: false,
            spoiler: true,
            file: Box::new(
                ctor::InputFileBig {
                    id: 4,
                    parts: 1,
                    name: "video.mp4".into(),
                }
                .into(),
            ),
            thumb: None,
            mime_type: "video/mp4".into(),
            attributes: vec![],
            stickers: None,
            video_cover: Some(Box::new(
                ctor::InputPhoto {
                    id: 69,
                    access_hash: 8,
                    file_reference: TlBytes(b"old-cover".to_vec()),
                }
                .into(),
            )),
            video_timestamp: Some(2),
            ttl_seconds: None,
        }
        .into();
        let document = ctor::Document {
            id: 42,
            access_hash: -16,
            file_reference: reference.clone(),
            date: 3,
            mime_type: "video/mp4".into(),
            size: 80,
            thumbs: None,
            video_thumbs: None,
            dc_id: 2,
            attributes: vec![],
        };
        let cover = ctor::Photo {
            has_stickers: false,
            id: 69,
            access_hash: 8,
            file_reference: cover_ref.clone(),
            date: 3,
            sizes: vec![],
            video_sizes: None,
            dc_id: 2,
        };
        let response = ctor::MessageMediaDocument {
            nopremium: false,
            spoiler: false,
            video: true,
            round: false,
            voice: false,
            document: Some(Box::new(document.into())),
            alt_documents: None,
            video_cover: Some(Box::new(cover.into())),
            video_timestamp: None,
            ttl_seconds: None,
        }
        .into();
        let result = prepared_album_media(&source, response).unwrap();
        assert!(
            matches!(result, types::InputMedia::InputMediaDocument(value) if value.spoiler && value.video_timestamp == Some(2) && matches!(&*value.id, types::InputDocument::InputDocument(id) if id.id == 42 && id.access_hash == -16 && id.file_reference == reference) && matches!(value.video_cover.as_deref(), Some(types::InputPhoto::InputPhoto(id)) if id.file_reference == cover_ref))
        );
    }

    #[test]
    fn album_preparation_rejects_unsupported_inputs_and_empty_responses() {
        use types::ctor;
        let source: types::InputMedia = ctor::InputMediaPhotoExternal {
            spoiler: false,
            url: "https://example.com/photo.jpg".into(),
            ttl_seconds: None,
        }
        .into();
        assert!(album_upload_request(ctor::InputPeerEmpty {}.into(), source.clone()).is_err());
        assert!(
            album_upload_request(
                ctor::InputPeerSelf {}.into(),
                ctor::InputMediaEmpty {}.into()
            )
            .is_err()
        );
        let response = ctor::MessageMediaPhoto {
            spoiler: false,
            live_photo: false,
            photo: Some(Box::new(ctor::PhotoEmpty { id: 1 }.into())),
            ttl_seconds: None,
            video: None,
        }
        .into();
        assert!(matches!(
            prepared_album_media(&source, response),
            Err(TransferError::UnexpectedResponse)
        ));
        assert!(matches!(
            prepared_album_media(&source, ctor::MessageMediaEmpty {}.into()),
            Err(TransferError::UnexpectedResponse)
        ));
    }

    fn regular(size_type: &str, size: i32) -> types::PhotoSize {
        types::PhotoSize::PhotoSize(types::ctor::PhotoSize {
            r#type: size_type.into(),
            w: 100,
            h: 100,
            size,
        })
    }

    fn progressive(size_type: &str, sizes: Vec<i32>) -> types::PhotoSize {
        types::PhotoSize::PhotoSizeProgressive(types::ctor::PhotoSizeProgressive {
            r#type: size_type.into(),
            w: 200,
            h: 200,
            sizes,
        })
    }

    fn cached(size_type: &str, bytes: usize) -> types::PhotoSize {
        types::PhotoSize::PhotoCachedSize(types::ctor::PhotoCachedSize {
            r#type: size_type.into(),
            w: 300,
            h: 300,
            bytes: TlBytes(vec![1; bytes]),
        })
    }

    fn photo(sizes: Vec<types::PhotoSize>) -> types::ctor::Photo {
        types::ctor::Photo {
            has_stickers: false,
            id: 10,
            access_hash: 20,
            file_reference: TlBytes(vec![30]),
            date: 0,
            sizes,
            video_sizes: None,
            dc_id: 2,
        }
    }

    fn photo_media(photo: types::ctor::Photo) -> types::MessageMedia {
        let photo: types::Photo = photo.into();
        types::MessageMedia::MessageMediaPhoto(types::ctor::MessageMediaPhoto {
            spoiler: false,
            live_photo: false,
            photo: Some(Box::new(photo)),
            ttl_seconds: None,
            video: None,
        })
    }

    #[test]
    fn photo_extraction_ignores_cached_bytes_and_uses_downloadable_progressive_size() {
        let media = photo_media(photo(vec![
            regular("x", 20),
            progressive("y", vec![5, 40]),
            cached("c", 100),
        ]));
        let document = extract_from_media(&media, Some(77)).expect("downloadable photo");
        assert_eq!(document.id, 10);
        assert_eq!(document.access_hash, 20);
        assert_eq!(document.file_reference, vec![30]);
        assert_eq!(document.dc_id, 2);
        assert_eq!(document.size, 40);
        assert_eq!(document.message_id, Some(77));
        assert_eq!(document.photo_thumb_size.as_deref(), Some("y"));
        assert!(matches!(
            document.location(),
            types::InputFileLocation::InputPhotoFileLocation(location)
                if location.id == 10 && location.thumb_size == "y"
        ));
    }

    #[test]
    fn cached_only_photo_without_usable_downloadable_size_is_not_extracted() {
        for sizes in [Vec::new(), vec![0]] {
            let media = photo_media(photo(vec![
                cached("c", 100),
                progressive("y", sizes),
            ]));
            assert!(extract_from_media(&media, Some(77)).is_none());
        }
    }

    #[test]
    fn preferred_regular_photo_size_wins_despite_larger_progressive() {
        let fixture = photo(vec![regular("x", 20), progressive("y", vec![5, 40])]);
        let source = photo_download_source(&fixture, Some("x")).expect("regular photo size");
        assert_eq!(source.size, 20);
        assert_eq!(source.size_type, "x");
        assert!(matches!(
            source.location,
            types::InputFileLocation::InputPhotoFileLocation(location)
                if location.thumb_size == "x"
        ));
    }

    fn document_location(id: i64, thumb_size: &str, reference: u8) -> types::InputFileLocation {
        types::InputFileLocation::InputDocumentFileLocation(
            types::ctor::InputDocumentFileLocation {
                id,
                access_hash: 20,
                file_reference: TlBytes(vec![reference]),
                thumb_size: thumb_size.into(),
            },
        )
    }

    fn photo_location(id: i64, thumb_size: &str, reference: u8) -> types::InputFileLocation {
        types::InputFileLocation::InputPhotoFileLocation(types::ctor::InputPhotoFileLocation {
            id,
            access_hash: 20,
            file_reference: TlBytes(vec![reference]),
            thumb_size: thumb_size.into(),
        })
    }


    #[test]
    fn download_plan_validates_size_and_wire_geometry() {
        for invalid in [0, 1, 1024, 3 * 4096, DOWNLOAD_CHUNK_SIZE * 2] {
            assert!(DownloadPlan::new(17, 0, 17, invalid).is_err());
        }
        assert!(DownloadPlan::new(u64::MAX, 0, u64::MAX, DOWNLOAD_CHUNK_SIZE).is_err());
        assert!(DownloadPlan::new(10, 5, 11, DOWNLOAD_CHUNK_SIZE).is_err());
        assert!(DownloadPlan::new(10, 9, 5, DOWNLOAD_CHUNK_SIZE).is_err());
        for chunk_size in [4096, 64 * 1024, 512 * 1024, DOWNLOAD_CHUNK_SIZE] {
            let size = (DOWNLOAD_CHUNK_SIZE * 2 + 17) as u64;
            let plan = DownloadPlan::new(size, 0, size, chunk_size).unwrap();
            for job in plan.jobs() {
                let offset = plan.offset(job);
                let request = plan.request(document_location(10, "", 1), offset);
                assert_eq!(request.offset as u64, offset);
                assert_eq!(request.limit as usize, chunk_size);
                let boundary = DOWNLOAD_CHUNK_SIZE as u64;
                assert_eq!(
                    offset / boundary,
                    (offset + request.limit as u64 - 1) / boundary
                );
                assert!(!request.precise);
                assert_eq!(request.cdn_supported, chunk_size == DOWNLOAD_CHUNK_SIZE);
            }
            let tail = plan.offset(plan.jobs().last().unwrap());
            assert_eq!(plan.expected(tail), 17);
            assert_eq!(
                plan.request(document_location(10, "", 1), tail).limit as usize,
                chunk_size
            );
        }
    }

    #[test]
    fn download_plan_aligns_ranges_and_keeps_non_eof_reads_full() {
        let plan = DownloadPlan::new(13000, 4099, 8193, 4096).unwrap();
        let offsets: Vec<_> = plan.jobs().map(|job| plan.offset(job)).collect();
        assert_eq!(offsets, [4096, 8192]);
        assert_eq!(plan.expected(offsets[1]), 4096);
        assert_eq!(
            DownloadPlan::new(10, 7, 7, 4096).unwrap().chunk_count(),
            0
        );
        assert_eq!(
            DownloadPlan::new(0, 0, 0, 4096).unwrap().chunk_count(),
            0
        );
    }

    #[test]
    fn same_download_identity_allows_reference_refresh_for_same_file_and_size() {
        let original = document_location(10, "x", 30);
        let refreshed = document_location(10, "x", 31);
        assert!(same_download_identity(&original, &refreshed));
        assert!(!same_download_identity(&original, &document_location(11, "x", 31)));
        assert!(!same_download_identity(&original, &document_location(10, "y", 31)));

        let original = photo_location(10, "x", 30);
        let refreshed = photo_location(10, "x", 31);
        assert!(same_download_identity(&original, &refreshed));
        assert!(!same_download_identity(&original, &photo_location(11, "x", 31)));
        assert!(!same_download_identity(&original, &photo_location(10, "y", 31)));
    }

    #[test]
    fn same_download_identity_rejects_mixed_location_types() {
        assert!(!same_download_identity(
            &document_location(10, "x", 30),
            &photo_location(10, "x", 31)
        ));
        assert!(!same_download_identity(
            &photo_location(10, "x", 30),
            &document_location(10, "x", 31)
        ));
    }
}

#[cfg(test)]
mod upload_wire_tests {
    // The hand-written frame serialization must be byte-identical to the
    // generated object serialization it replaces.
    #[test]
    fn writer_matches_generated_serialization_for_both_part_requests() {
        use crate::tl::TlObject;
        use crate::tl::primitives::TlBytes;
        for len in [0usize, 10, 253, 254, 1024, 512 * 1024] {
            let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            for is_big in [true, false] {
                let (file_id, file_part, file_total_parts) = (-7i64, 3i32, 9i32);
                let bytes = TlBytes(payload.clone());
                let reference = if is_big {
                    crate::functions::UploadSaveBigFilePart {
                        file_id,
                        file_part,
                        file_total_parts,
                        bytes: bytes.clone(),
                    }
                    .object_vec()
                } else {
                    crate::functions::UploadSaveFilePart {
                        file_id,
                        file_part,
                        bytes: bytes.clone(),
                    }
                    .object_vec()
                };
                let mut written = Vec::new();
                if is_big {
                    written.extend_from_slice(&0xde7b673du32.to_le_bytes());
                    written.extend_from_slice(&file_id.to_le_bytes());
                    written.extend_from_slice(&file_part.to_le_bytes());
                    written.extend_from_slice(&file_total_parts.to_le_bytes());
                } else {
                    written.extend_from_slice(&0xb304a621u32.to_le_bytes());
                    written.extend_from_slice(&file_id.to_le_bytes());
                    written.extend_from_slice(&file_part.to_le_bytes());
                }
                crate::tl::primitives::write_bytes_payload(&bytes.0, &mut written);
                assert_eq!(written, reference, "is_big={is_big} len={len}");
                assert_eq!(
                    super::upload_part_wire_len(is_big, len),
                    reference.len(),
                    "wire len is_big={is_big} len={len}"
                );
            }
        }
    }
}

mod upload_part_count_tests {
    use super::*;

    #[test]
    fn upload_part_count_rejects_bad_options() {
        assert!(matches!(
            upload_part_count(0, UPLOAD_PART_SIZE),
            Err(ClientError::InvalidArgument("cannot upload an empty file"))
        ));
        for part_size in [0, 1000, 3 * 1024, 768 * 1024] {
            assert!(matches!(
                upload_part_count(1, part_size),
                Err(ClientError::InvalidArgument(_))
            ));
        }
    }

    #[test]
    fn upload_part_count_counts_uneven_final_part_and_overflow() {
        assert_eq!(
            upload_part_count(UPLOAD_PART_SIZE as u64 + 1, 1024).expect("valid count"),
            513
        );
        assert_eq!(
            upload_part_count(i32::MAX as u64 * 1024, 1024).expect("maximum valid count"),
            i32::MAX
        );
        assert!(matches!(
            upload_part_count(i32::MAX as u64 * 1024 + 1, 1024),
            Err(ClientError::InvalidArgument("upload requires too many parts"))
        ));
    }

    #[tokio::test]
    async fn byte_upload_prepares_the_same_bytes_for_checksum_and_part_reads() {
        let mut input = vec![b'a'; 1024];
        input.extend_from_slice(b"tail");
        let plan = UploadPlan::from_bytes(Bytes::from(input.clone()), 1024).unwrap();
        assert_eq!(plan.size, 1028);
        assert_eq!(plan.parts, 2);
        assert_eq!(
            plan.checksum.as_deref(),
            Some("e387cb61a7594ceefebe6dca16f31449")
        );
        let mut reader = plan.source.open().await.unwrap();
        assert_eq!(reader.read_part(0, 1024).await.unwrap().0, input[..1024]);
        assert_eq!(reader.read_part(1024, 4).await.unwrap().0, b"tail");
        assert_eq!(
            reader.read_part(1024, 5).await.unwrap_err().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn byte_upload_uses_the_small_file_checksum_only_through_the_cutoff() {
        assert!(UploadPlan::from_bytes(Bytes::new(), UPLOAD_PART_SIZE).is_err());
        let input = Bytes::from(vec![0u8; SMALL_UPLOAD_LIMIT as usize + 1]);
        let small = UploadPlan::from_bytes(
            input.slice(..SMALL_UPLOAD_LIMIT as usize),
            UPLOAD_PART_SIZE,
        )
        .unwrap();
        assert_eq!(small.parts, 20);
        assert!(small.checksum.is_some());
        let big = UploadPlan::from_bytes(input, UPLOAD_PART_SIZE).unwrap();
        assert_eq!(big.parts, 21);
        assert!(big.checksum.is_none());
    }
}

#[cfg(test)]
mod download_progress_tests {
    use super::*;

    #[tokio::test]
    async fn download_progress_counts_only_validated_chunks_written_at_their_offsets() {
        let (progress, updates) = watch::channel(0);
        let mut output = std::io::Cursor::new(vec![0u8; 7]);
        assert!(matches!(
            write_download_chunk(&mut output, 0, 4, b"abc", Some(&progress)).await,
            Err(TransferError::ShortChunk {
                offset: 0,
                expected: 4,
                actual: 3
            })
        ));
        assert_eq!(*updates.borrow(), 0);
        assert_eq!(output.get_ref(), &[0; 7]);
        write_download_chunk(&mut output, 4, 3, b"end", Some(&progress))
            .await
            .unwrap();
        assert_eq!(*updates.borrow(), 3);
        write_download_chunk(&mut output, 0, 4, b"head", Some(&progress))
            .await
            .unwrap();
        assert_eq!(*updates.borrow(), 7);
        assert_eq!(output.get_ref(), b"headend");
    }

    #[tokio::test]
    async fn failed_download_write_does_not_report_the_chunk() {
        let (progress, updates) = watch::channel(0);
        let mut storage = [0u8; 2];
        let mut output = std::io::Cursor::new(&mut storage[..]);
        let result = write_download_chunk(&mut output, 0, 3, b"abc", Some(&progress)).await;
        assert!(
            matches!(result, Err(TransferError::Io(err)) if err.kind() == std::io::ErrorKind::WriteZero)
        );
        assert_eq!(*updates.borrow(), 0);
    }
}

#[cfg(test)]
mod download_stream_tests {
    use super::*;
    use futures::{FutureExt, StreamExt};
    use tokio::sync::{mpsc, oneshot};

    #[tokio::test]
    async fn stream_orders_chunks_before_reporting_successful_eof() {
        let plan = DownloadPlan::new(4099, 0, 4099, 4096).unwrap();
        let (tx, rx) = mpsc::channel(2);
        let mut workers = JoinSet::new();
        let work = DownloadStreamWork::new(plan, 2);
        workers.spawn(async move {
            let (first, first_permits) = work.next(None, false).await.unwrap();
            let (second, second_permits) = work.next(None, false).await.unwrap();
            tx.send((second, b"end".to_vec(), second_permits))
                .await
                .unwrap();
            tx.send((first, vec![1; 4096], first_permits))
                .await
                .unwrap();
            Ok(())
        });
        let mut stream = start_download_stream(plan, workers, rx);
        assert_eq!(stream.next().await.unwrap().unwrap(), vec![1; 4096]);
        assert_eq!(stream.next().await.unwrap().unwrap(), b"end");
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn ranged_stream_reports_missing_requested_bytes_after_a_valid_prefix() {
        let plan = DownloadPlan::new(4100, 4090, 4098, 4096).unwrap();
        let (tx, rx) = mpsc::channel(1);
        let mut workers = JoinSet::new();
        let work = DownloadStreamWork::new(plan, 1);
        workers.spawn(async move {
            let (chunk, permits) = work.next(None, false).await.unwrap();
            tx.send((chunk, vec![1; 4096], permits)).await.unwrap();
            Ok(())
        });
        let mut stream = RangedDownloadStream {
            inner: start_download_stream(plan, workers, rx),
            skip: 4090,
            remaining: 8,
        };
        assert_eq!(stream.next().await.unwrap().unwrap(), vec![1; 6]);
        assert!(matches!(
            stream.next().await,
            Some(Err(TransferError::IncompleteDownload { remaining: 2 }))
        ));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn stalled_head_bounds_reordering_without_a_shared_gate() {
        let plan = DownloadPlan::new(12288, 0, 12288, 4096).unwrap();
        let work = DownloadStreamWork::new(plan, 2);
        let (tx, rx) = mpsc::channel(1);
        let mut stream = start_download_stream(plan, JoinSet::new(), rx);
        let (first, first_permits) = work.next(None, false).await.unwrap();
        let (second, second_permits) = work.next(None, false).await.unwrap();
        assert_eq!((first, second), (0, 1));
        tx.send((second, vec![2; 4096], second_permits))
            .await
            .unwrap();
        // Once the completion channel is empty, the later chunk is in the reorder buffer.
        drop(tx.reserve().await.unwrap());
        assert!(work.next(None, false).now_or_never().is_none());
        tx.send((first, vec![1; 4096], first_permits))
            .await
            .unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap(), vec![1; 4096]);
        assert_eq!(stream.next().await.unwrap().unwrap(), vec![2; 4096]);
        let (third, third_permits) = work.next(None, false).await.unwrap();
        assert_eq!(third, 2);
        tx.send((third, vec![3; 4096], third_permits))
            .await
            .unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap(), vec![3; 4096]);
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn dropping_a_stream_releases_fetch_and_reorder_permits() {
        let plan = DownloadPlan::new(12288, 0, 12288, 4096).unwrap();
        let work = Arc::new(DownloadStreamWork::new(plan, 2));
        let gate = MemoryGate::new(2, 1);
        let (tx, rx) = mpsc::channel(1);
        let (first, first_permits) = work.next(Some(&gate), false).await.unwrap();
        let (second, second_permits) = work.next(Some(&gate), false).await.unwrap();
        assert_eq!((first, second), (0, 1));
        let mut workers = JoinSet::new();
        workers.spawn(async move {
            let _in_flight = first_permits;
            std::future::pending::<Result<(), TransferError>>().await
        });
        let stream = start_download_stream(plan, workers, rx);
        tx.send((second, vec![2; 4096], second_permits))
            .await
            .unwrap();
        drop(tx.reserve().await.unwrap());
        assert_eq!(gate.shared.available_permits(), 0);
        assert_eq!(work.slots.available_permits(), 0);
        drop(stream);
        let local = work.slots.clone().acquire_many_owned(2);
        let shared = gate.shared.clone().acquire_many_owned(2);
        let (local, shared) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(local, shared)
        })
        .await
        .unwrap();
        assert!(local.is_ok() && shared.is_ok());
    }

    #[tokio::test]
    async fn stream_preserves_worker_error_after_completion_channel_closes() {
        let plan = DownloadPlan::new(1, 0, 1, 4096).unwrap();
        let (tx, rx) = mpsc::channel(1);
        let mut workers = JoinSet::new();
        workers.spawn(async move {
            drop(tx);
            tokio::task::yield_now().await;
            Err(TransferError::FileReferenceExpired)
        });
        let mut stream = start_download_stream(plan, workers, rx);
        assert!(matches!(
            stream.next().await,
            Some(Err(TransferError::FileReferenceExpired))
        ));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn stream_reports_worker_panic_and_aborts_a_blocked_sibling() {
        let plan = DownloadPlan::new(4097, 0, 4097, 4096).unwrap();
        let (tx, rx) = mpsc::channel(2);
        let (alive, dropped) = oneshot::channel::<()>();
        let mut workers = JoinSet::new();
        workers.spawn(async move {
            let _keep_alive = (tx, alive);
            std::future::pending::<Result<(), TransferError>>().await
        });
        workers.spawn(async { panic!("controlled download worker failure") });
        let mut stream = start_download_stream(plan, workers, rx);
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), stream.next())
                .await
                .unwrap(),
            Some(Err(TransferError::Join))
        ));
        assert!(
            tokio::time::timeout(Duration::from_secs(5), dropped)
                .await
                .unwrap()
                .is_err()
        );
        assert!(stream.next().await.is_none());
    }
}

#[cfg(test)]
mod upload_progress_tests {
    use super::*;
    use futures::FutureExt;
    use tokio::sync::{Notify, oneshot};

    #[tokio::test]
    async fn upload_progress_counts_the_short_part_even_if_it_finishes_first() {
        let (sender, receiver) = watch::channel(0);
        let reported_tail = Arc::new(Notify::new());
        let worker_signal = reported_tail.clone();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            sender.send_modify(|bytes| *bytes += 4);
            worker_signal.notified().await;
            sender.send_modify(|bytes| *bytes += 1024);
            Ok(())
        });
        let mut reports = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(5),
            report_transfer_progress(tasks, receiver, 1028, &mut |uploaded_bytes, total_bytes| {
                reports.push((uploaded_bytes, total_bytes));
                reported_tail.notify_one();
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(reports, [(4, 1028), (1028, 1028)]);
    }

    #[tokio::test]
    async fn upload_progress_never_reports_completion_when_a_worker_fails() {
        let (sender, receiver) = watch::channel(0);
        sender.send_replace(1024);
        let (fail, failing) = oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            failing.await.unwrap();
            Err(TransferError::UploadRejected)
        });
        let mut callback = |_, _| panic!("must not report completion");
        let mut upload = Box::pin(report_transfer_progress(tasks, receiver, 1024, &mut callback));
        assert!(upload.as_mut().now_or_never().is_none());
        fail.send(()).unwrap();
        assert!(matches!(upload.await, Err(TransferError::UploadRejected)));
    }

    #[tokio::test]
    async fn dropping_upload_progress_future_cancels_workers() {
        let (_sender, receiver) = watch::channel(0);
        let (completion, completed) = oneshot::channel::<()>();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let _completion = completion;
            std::future::pending::<Result<(), TransferError>>().await
        });
        let mut callback = |_, _| panic!("no acknowledgments");
        let mut upload = Box::pin(report_transfer_progress(tasks, receiver, 1024, &mut callback));
        assert!(upload.as_mut().now_or_never().is_none());
        drop(upload);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), completed)
                .await
                .unwrap()
                .is_err()
        );
    }
}

#[cfg(test)]
mod download_retry_tests {
    use super::*;

    #[test]
    fn retryable_session_error_unwraps_outcome_unknown_for_download_retry() {
        let wrapped_timeout = SessionError::OutcomeUnknown {
            source: Box::new(SessionError::Timeout),
        };
        assert!(retryable_session_error(&wrapped_timeout));

        let wrapped_rpc = SessionError::OutcomeUnknown {
            source: Box::new(SessionError::Rpc {
                code: 400,
                message: "BAD_REQUEST".into(),
            }),
        };
        assert!(!retryable_session_error(&wrapped_rpc));

        let wrapped_invalid = SessionError::OutcomeUnknown {
            source: Box::new(SessionError::CryptoTaskFailed),
        };
        assert!(!retryable_session_error(&wrapped_invalid));
    }

    #[test]
    fn transfer_flood_wait_keeps_unknown_420_but_not_malformed_known_prefix() {
        let unknown = SessionError::Rpc {
            code: 420,
            message: "420".into(),
        };
        assert_eq!(flood_wait_seconds(&unknown), Some(1));
        let malformed = SessionError::Rpc {
            code: 420,
            message: "FLOOD_WAIT_ABC".into(),
        };
        assert_eq!(flood_wait_seconds(&malformed), None);
        let valid = SessionError::Rpc {
            code: 420,
            message: "FLOOD_PREMIUM_WAIT_6".into(),
        };
        assert_eq!(flood_wait_seconds(&valid), Some(6));
    }
}
