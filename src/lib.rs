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

//! Async Telegram MTProto client for Rust.
//!
//! Start with [`Client`] and [`ClientParams`]. Use [`methods`] and
//! [`transfers`] for common operations, [`Dispatcher`] for updates, or
//! [`Client::invoke`] with [`raw`] for generated TL requests.

pub mod client;
pub mod dc;
pub mod dispatcher;
pub mod filters;
pub mod handlers;
pub mod methods;
pub mod model;
pub mod mtproto;
pub mod parser;
pub mod password;
pub mod storage;
pub mod tl;
pub mod transfers;

pub use client::{
    Client, ClientError, ClientParams, PhoneLogin, QrLogin, QrLoginPoll, QrLoginStart,
};
pub use dispatcher::{
    Dispatcher, HandlerPropagation, UpdateContext, UpdateFilter, UpdateListener, UpdateOrdering,
    WaitForError,
};
pub use methods::messages::{ChatHistory, history};
pub use methods::{
    account, bots, business, channels, contacts, ephemeral, folders, inline, messages,
    notifications, payments, phone, photos, premium, quick_replies, reactions, stats, stickers,
    stories, topics, wallet,
};
pub use mtproto::RetryPolicy;
pub use model::{
    ChatInfo, ChatKind, MediaKind, MessageInfo, UserInfo, peer_numeric_id, signed_channel_id,
};
pub use parser as entities;
pub use storage::session_string;
pub use storage::session_string::{SessionStringError, StoredSession};

// The generated TL source still resolves these names from the crate root.
pub(crate) use tl::{TlError, TlObject, TlRead, TlResult, TlWrite, generated, primitives};

#[doc(no_inline)]
pub use tl::generated::{functions, types};

/// Generated Telegram TL requests and response types.
pub mod raw {
    #[doc(no_inline)]
    pub use crate::tl::generated::{functions, types};
}
pub use transfers::{
    DEFAULT_WORKERS, DOWNLOAD_CHUNK_SIZE, DocumentRefresh, DocumentThumbnail, DownloadSource,
    DownloadedFile, DownloadProgress, PhotoDownload, SentDocument, TransferAdmission, TransferError,
    TransferOptions,
    UPLOAD_PART_SIZE, UploadedFile, UploadProgress, document_from_media, download_document_thumbnail,
    download_file, download_file_with_progress, download_file_with_refresh, download_photo,
    download_sent_document, download_sent_document_with_progress, download_stream,
    download_stream_multi_range, download_stream_range, find_saved_document,
    get_channel_document, photo_download_source, send_audio_to, send_document_to,
    send_existing_document, send_photo_to, send_uploaded_animation_to_with_caption,
    send_uploaded_audio_to, send_uploaded_audio_to_with_caption, send_uploaded_document,
    send_uploaded_document_to, send_uploaded_document_to_with_caption, send_uploaded_photo,
    send_uploaded_photo_with_caption, send_uploaded_sticker, send_uploaded_video_to,
    send_uploaded_video_to_with_caption, send_uploaded_voice_to,
    send_uploaded_voice_to_with_caption, send_video_to, send_voice_to, upload_bytes,
    upload_bytes_with_progress, upload_file, upload_file_with_progress,
};
