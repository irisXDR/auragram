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
use crate::mtproto::session::SessionError;
use crate::tl::TlObject;
use crate::tl::generated::{functions, types};
use crate::tl::primitives::TlBytes;
use md5::{Digest, Md5};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

pub const UPLOAD_PART_SIZE: usize = 512 * 1024;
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
    pub part_size: usize,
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
    /// additional slots are reserved for priority streams. Total worst-case
    /// in-flight plaintext is therefore (shared + premium) * chunk_size.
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

#[derive(Debug, Clone)]
pub struct UploadedFile {
    pub input_file: types::InputFile,
    pub size: u64,
    pub parts: i32,
}

/// Upload a local file without sending a message.
///
/// Pass the result to a helper such as [`send_uploaded_document_to_with_caption`].
pub async fn upload_file(
    client: Arc<Client>,
    path: impl AsRef<Path>,
    file_name: String,
    options: TransferOptions,
) -> Result<UploadedFile, TransferError> {
    let path = path.as_ref();
    let mut file = tokio::fs::File::open(path).await?;
    let size = file.metadata().await?.len();
    let part_size = options.part_size;
    let parts = size.div_ceil(part_size as u64) as i32;
    let is_big = size > 10 * 1024 * 1024;
    let file_id = rand::random::<i64>();
    let md5_sum = if is_big {
        None
    } else {
        let mut hasher = Md5::new();
        let mut buffer = vec![0u8; 1024 * 1024];
        loop {
            let read = file.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        Some(hasher)
    };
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

    for worker_index in 0..workers.min(parts.max(1) as usize) {
        let session = pool[worker_index % pool.len()].clone();
        let work = work.clone();
        let path = path.to_path_buf();
        let timeout = options.timeout;
        let client = client.clone();
        tasks.spawn(async move {
            let mut file = tokio::fs::File::open(&path).await?;
            loop {
                let part = {
                    let mut guard = work.lock().expect("upload work queue poisoned");
                    guard.pop_front()
                };
                let Some(part) = part else {
                    return Ok::<bool, TransferError>(true);
                };
                let offset = part as u64 * part_size as u64;
                let remaining = size - offset;
                let len = remaining.min(part_size as u64) as usize;
                let mut bytes = vec![0u8; len];
                file.seek(std::io::SeekFrom::Start(offset)).await?;
                file.read_exact(&mut bytes).await?;
                let query = if is_big {
                    functions::UploadSaveBigFilePart {
                        file_id,
                        file_part: part,
                        file_total_parts: parts,
                        bytes: TlBytes(bytes),
                    }
                    .object_vec()
                } else {
                    functions::UploadSaveFilePart {
                        file_id,
                        file_part: part,
                        bytes: TlBytes(bytes),
                    }
                    .object_vec()
                };
                if !invoke_bool_with_retries(&client, &session, Arc::from(query), timeout).await? {
                    return Ok(false);
                }
            }
        });
    }

    while let Some(result) = tasks.join_next().await {
        if result.map_err(|_| TransferError::Join)?? {
        } else {
            return Err(TransferError::UploadRejected);
        }
    }

    let input_file = if is_big {
        types::InputFile::InputFileBig(types::ctor::InputFileBig {
            id: file_id,
            parts,
            name: file_name,
        })
    } else {
        types::InputFile::InputFile(types::ctor::InputFile {
            id: file_id,
            parts,
            name: file_name,
            md5_checksum: hex::encode(
                md5_sum
                    .expect("small uploads always have an md5 state")
                    .finalize(),
            ),
        })
    };
    Ok(UploadedFile {
        input_file,
        size,
        parts,
    })
}

async fn invoke_bool_with_retries(
    client: &Arc<Client>,
    session: &crate::mtproto::ReliableSession,
    body: Arc<[u8]>,
    timeout: Duration,
) -> Result<bool, TransferError> {
    let mut flood_retries = 0u32;
    loop {
        client.wait_flood_backoff("upload.saveFilePart").await;
        match session
            .invoke_serialized_arc(body.clone(), true, timeout)
            .await
        {
            Ok(result) => {
                let mut cur = result.as_slice();
                return Ok(<bool as crate::tl::TlRead>::read_body(&mut cur)?);
            }
            Err(err) => {
                if let Some(wait) = flood_wait_seconds(&err) {
                    flood_retries += 1;
                    if flood_retries > 16 {
                        return Err(err.into());
                    }
                    client.note_flood_wait("upload.saveFilePart", wait.max(1));
                    tokio::time::sleep(Duration::from_secs(wait.min(60).max(1))).await;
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
    use std::collections::VecDeque;

    let chunk_count = size.div_ceil(options.chunk_size as u64) as usize;
    // Telegram can throttle or drop pipelined requests, so default to one TCP lane per worker.
    let workers = options.workers.max(1).min(chunk_count.max(1));
    let pool_size = options
        .pool_size
        .unwrap_or(workers)
        .max(1)
        .min(chunk_count.max(1));
    let pool = client.media_session_pool(dc_id, pool_size).await?;
    let output = output.as_ref().to_path_buf();
    let out = tokio::fs::File::create(&output).await?;
    out.set_len(size).await?;
    drop(out);

    let chunks = size.div_ceil(options.chunk_size as u64);
    let work = Arc::new(std::sync::Mutex::new(
        (0..chunks)
            .map(|chunk| chunk * options.chunk_size as u64)
            .collect::<VecDeque<_>>(),
    ));
    let location = Arc::new(std::sync::RwLock::new(location));
    let mut tasks = JoinSet::new();

    for worker_index in 0..workers {
        let session = pool[worker_index % pool.len()].clone();
        let work = work.clone();
        let location = location.clone();
        let output = output.clone();
        let timeout = options.timeout;
        let chunk_size = options.chunk_size as u64;
        let client = client.clone();
        let refresh = refresh.clone();
        tasks.spawn(async move {
            let mut cdn_state = CdnWorkerState::default();
            let mut writer = tokio::fs::OpenOptions::new()
                .write(true)
                .open(&output)
                .await?;
            loop {
                let offset = {
                    let mut guard = work.lock().expect("download work queue poisoned");
                    guard.pop_front()
                };
                let Some(offset) = offset else {
                    return Ok::<(), TransferError>(());
                };
                let expected = (size - offset).min(chunk_size) as usize;
                let bytes = download_chunk_with_retries(
                    client.clone(),
                    dc_id,
                    pool_size,
                    session.clone(),
                    location.clone(),
                    refresh.clone(),
                    offset,
                    expected as i32,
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
                writer.seek(std::io::SeekFrom::Start(offset)).await?;
                writer.write_all(&bytes).await?;
            }
        });
    }

    while let Some(result) = tasks.join_next().await {
        result.map_err(|_| TransferError::Join)??;
    }
    Ok(DownloadedFile { size, chunks })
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
    limit: i32,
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
        // Telegram rejects arbitrary final-chunk limits even when they are
        // aligned. Use the standard 1 MiB wire request; Telegram truncates the
        // response at EOF and the caller still validates the exact remaining
        // byte count.
        let request_limit = 1024 * 1024i32;
        let query = functions::UploadGetFile {
            precise: false,
            cdn_supported: true,
            location: Box::new(current_location),
            offset: offset as i64,
            limit: request_limit,
        };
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
                    limit,
                    elapsed_ms = started.elapsed().as_millis(),
                    "getFile chunk complete"
                );
                return Ok(file.bytes.0);
            }
            Ok(types::UploadFile::UploadFileCdnRedirect(redirect)) => {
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
        return message.rsplit('_').next()?.parse().ok();
    }
    Some(1)
}

/// Bounded-memory ordered download stream for HTTP serving and other
/// consumers. At most one network chunk per worker plus a small ordered
/// prefetch queue is resident; slow consumers backpressure Telegram fetching.
pub struct DownloadStream {
    receiver: tokio::sync::mpsc::Receiver<Result<Vec<u8>, TransferError>>,
    workers: JoinSet<()>,
    sequencer: tokio::task::JoinHandle<()>,
}

impl futures::Stream for DownloadStream {
    type Item = Result<Vec<u8>, TransferError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.receiver.poll_recv(cx)
    }
}

impl Drop for DownloadStream {
    fn drop(&mut self) {
        self.workers.abort_all();
        self.sequencer.abort();
    }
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
    download_stream_inner(
        vec![DownloadSource {
            client,
            dc_id,
            location,
            refresh,
        }],
        size,
        0,
        size,
        options,
    )
    .await
}

async fn download_stream_inner(
    sources: Vec<DownloadSource>,
    size: u64,
    range_start: u64,
    range_end_exclusive: u64,
    options: TransferOptions,
) -> Result<DownloadStream, TransferError> {
    use std::collections::{BTreeMap, VecDeque};

    let chunk_size_u64 = options.chunk_size as u64;
    let aligned_start = (range_start / chunk_size_u64) * chunk_size_u64;
    let range_end_exclusive = range_end_exclusive.min(size);
    let aligned_end = range_end_exclusive.div_ceil(chunk_size_u64) * chunk_size_u64;
    let chunks = (aligned_end - aligned_start).div_ceil(chunk_size_u64);
    if sources.is_empty() {
        return Err(TransferError::UnexpectedResponse);
    }
    let workers_count = options.workers.max(1).min(chunks.max(1) as usize);
    let pool_size = options
        .pool_size
        .unwrap_or(workers_count.div_ceil(sources.len()))
        .max(1)
        .min(chunks.max(1) as usize);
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
    let work = Arc::new(std::sync::Mutex::new(
        (0..chunks)
            .map(|chunk| aligned_start + chunk * chunk_size_u64)
            .collect::<VecDeque<_>>(),
    ));
    let (completed_tx, mut completed_rx) =
        tokio::sync::mpsc::channel::<(u64, Result<Vec<u8>, TransferError>, Option<GatePermit>)>(
            workers_count,
        );
    let mut workers = JoinSet::new();

    for worker_index in 0..workers_count {
        let source_index = worker_index % sources.len();
        let (client, dc_id, location, refresh, pool) = &sources[source_index];
        let lane_index = worker_index / sources.len();
        let session = pool[lane_index % pool.len()].clone();
        let work = work.clone();
        let location = location.clone();
        let timeout = options.timeout;
        let chunk_size = options.chunk_size as u64;
        let completed_tx = completed_tx.clone();
        let client = client.clone();
        let refresh = refresh.clone();
        let dc_id = *dc_id;
        let gate = options.memory_gate.clone();
        let priority = options.priority;
        workers.spawn(async move {
            let mut cdn_state = CdnWorkerState::default();
            loop {
                // Acquire before assigning work so a blocked worker cannot hold the next needed offset.
                let permit = match &gate {
                    Some(gate) => Some(gate.acquire(priority).await),
                    None => None,
                };
                let offset = {
                    let mut guard = work.lock().expect("download work queue poisoned");
                    guard.pop_front()
                };
                let Some(offset) = offset else { return };
                let expected = (size - offset).min(chunk_size) as usize;
                let result = download_chunk_with_retries(
                    client.clone(),
                    dc_id,
                    pool_size,
                    session.clone(),
                    location.clone(),
                    refresh.clone(),
                    offset,
                    expected as i32,
                    timeout,
                    &mut cdn_state,
                )
                .await
                .and_then(|bytes| {
                    if bytes.len() == expected {
                        Ok(bytes)
                    } else {
                        Err(TransferError::ShortChunk {
                            offset,
                            expected,
                            actual: bytes.len(),
                        })
                    }
                });
                let failed = result.is_err();
                if completed_tx.send((offset, result, permit)).await.is_err() || failed {
                    return;
                }
            }
        });
    }
    drop(completed_tx);

    let (output_tx, output_rx) = tokio::sync::mpsc::channel::<Result<Vec<u8>, TransferError>>(2);
    let total_chunks = chunks;
    let chunk_size = options.chunk_size as u64;
    let sequencer = tokio::spawn(async move {
        let mut pending = BTreeMap::new();
        let mut received = 0u64;
        let mut next_offset = aligned_start;
        while received < total_chunks {
            let Some((offset, result, permit)) = completed_rx.recv().await else {
                break;
            };
            received += 1;
            match result {
                Ok(bytes) => {
                    // Hold the permit until the chunk leaves the reorder buffer and enters the output channel.
                    pending.insert(offset, (bytes, permit));
                    while let Some((bytes, permit)) = pending.remove(&next_offset) {
                        if output_tx.send(Ok(bytes)).await.is_err() {
                            return;
                        }
                        drop(permit);
                        next_offset += chunk_size;
                    }
                }
                Err(err) => {
                    let _ = output_tx.send(Err(err)).await;
                    return;
                }
            }
        }
    });

    Ok(DownloadStream {
        receiver: output_rx,
        workers,
        sequencer,
    })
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
                std::task::Poll::Ready(None) => return std::task::Poll::Ready(None),
                std::task::Poll::Ready(Some(Err(err))) => {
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
                    let take = available.min(this.remaining as usize);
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
    if start >= size || end_inclusive < start {
        return Err(TransferError::UnexpectedResponse);
    }
    let end_inclusive = end_inclusive.min(size.saturating_sub(1));
    let end_exclusive = end_inclusive.saturating_add(1);
    let aligned_start = (start / options.chunk_size as u64) * options.chunk_size as u64;
    let inner = download_stream_inner(
        vec![DownloadSource {
            client,
            dc_id,
            location,
            refresh,
        }],
        size,
        start,
        end_exclusive,
        options,
    )
    .await?;
    Ok(RangedDownloadStream {
        inner,
        skip: (start - aligned_start) as usize,
        remaining: end_inclusive - start + 1,
    })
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
    let aligned_start = (start / options.chunk_size as u64) * options.chunk_size as u64;
    let inner = download_stream_inner(sources, size, start, end_exclusive, options).await?;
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

pub async fn send_media_group(
    client: Arc<Client>,
    peer: types::InputPeer,
    items: Vec<MediaGroupItem>,
) -> Result<Vec<i32>, TransferError> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    let response: types::Updates = client
        .invoke(
            &functions::MessagesSendMultiMedia {
                silent: false,
                background: false,
                clear_draft: false,
                noforwards: false,
                update_stickersets_order: false,
                invert_media: false,
                allow_paid_floodskip: false,
                peer: Box::new(peer),
                reply_to: None,
                multi_media: items
                    .into_iter()
                    .map(|item| {
                        types::InputSingleMedia::InputSingleMedia(types::ctor::InputSingleMedia {
                            media: Box::new(item.media),
                            random_id: rand::random(),
                            message: item.caption,
                            entities: item.entities,
                        })
                    })
                    .collect(),
                schedule_date: None,
                send_as: None,
                quick_reply_shortcut: None,
                effect: None,
                allow_paid_stars: None,
            },
            Duration::from_secs(30),
        )
        .await
        .map_err(ClientError::from)?;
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
                photo: Box::new(types::InputChatPhoto::InputChatUploadedPhoto(
                    types::ctor::InputChatUploadedPhoto {
                        file: Some(Box::new(uploaded.input_file)),
                        video: None,
                        video_start_ts: None,
                        video_emoji_markup: None,
                    },
                )),
            },
            Duration::from_secs(30),
        )
        .await?;
    Ok(())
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

pub fn sent_document_input(document: &SentDocument) -> Option<types::InputDocument> {
    document.input_document()
}


#[cfg(test)]
mod tests {
    use super::*;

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
