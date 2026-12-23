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

pub async fn update_profile_photo(
    client: Arc<Client>,
    photo: types::InputPhoto,
    fallback: bool,
) -> Result<types::PhotosPhoto, ClientError> {
    client
        .invoke(
            &functions::PhotosUpdateProfilePhoto {
                fallback,
                bot: None,
                id: Box::new(photo),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn upload_profile_photo_file(
    client: Arc<Client>,
    file: types::InputFile,
    fallback: bool,
) -> Result<types::PhotosPhoto, ClientError> {
    client
        .invoke(
            &functions::PhotosUploadProfilePhoto {
                fallback,
                bot: None,
                file: Some(Box::new(file)),
                video: None,
                video_start_ts: None,
                video_emoji_markup: None,
            },
            Duration::from_secs(25),
        )
        .await
}

pub async fn delete_profile_photos(
    client: Arc<Client>,
    photos: Vec<types::InputPhoto>,
) -> Result<Vec<i64>, ClientError> {
    client
        .invoke(
            &functions::PhotosDeletePhotos { id: photos },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_user_photos(
    client: Arc<Client>,
    user: types::InputUser,
    offset: i32,
    max_id: i64,
    limit: i32,
) -> Result<types::PhotosPhotos, ClientError> {
    client
        .invoke(
            &functions::PhotosGetUserPhotos {
                user_id: Box::new(user),
                offset,
                max_id,
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

/// Upload a small file part-wise and return the `InputFile` handle —
/// the profile-photo upload path.
pub async fn upload_small_file(
    client: Arc<Client>,
    data: Vec<u8>,
    name: &str,
) -> Result<types::InputFile, ClientError> {
    use rand::RngCore;
    let file_id: i64 = rand::rng().next_u64() as i64;
    const CHUNK: usize = 512 * 1024;
    let total_parts = data.len().div_ceil(CHUNK).max(1) as i32;
    for (index, chunk) in data.chunks(CHUNK).enumerate() {
        let ok: bool = client
            .invoke(
                &functions::UploadSaveFilePart {
                    file_id,
                    file_part: index as i32,
                    bytes: crate::tl::primitives::TlBytes(chunk.to_vec()),
                },
                Duration::from_secs(20),
            )
            .await?;
        if !ok {
            return Err(ClientError::UnexpectedResponse);
        }
    }
    Ok(types::InputFile::InputFile(types::ctor::InputFile {
        id: file_id,
        parts: total_parts,
        name: name.to_string(),
        md5_checksum: String::new(),
    }))
}
