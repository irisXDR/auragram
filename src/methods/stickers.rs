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

pub async fn get_sticker_set(
    client: Arc<Client>,
    stickerset: types::InputStickerSet,
) -> Result<types::MessagesStickerSet, ClientError> {
    client
        .invoke(
            &functions::MessagesGetStickerSet {
                stickerset: Box::new(stickerset),
                hash: 0,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn create_sticker_set(
    client: Arc<Client>,
    user: types::InputUser,
    title: String,
    short_name: String,
    stickers: Vec<types::InputStickerSetItem>,
    masks: bool,
) -> Result<types::MessagesStickerSet, ClientError> {
    client
        .invoke(
            &functions::StickersCreateStickerSet {
                masks,
                emojis: false,
                text_color: false,
                user_id: Box::new(user),
                title,
                short_name,
                thumb: None,
                stickers,
                software: None,
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn add_sticker_to_set(
    client: Arc<Client>,
    stickerset: types::InputStickerSet,
    sticker: types::InputStickerSetItem,
) -> Result<types::MessagesStickerSet, ClientError> {
    client
        .invoke(
            &functions::StickersAddStickerToSet {
                stickerset: Box::new(stickerset),
                sticker: Box::new(sticker),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn remove_sticker_from_set(
    client: Arc<Client>,
    sticker: types::InputDocument,
) -> Result<types::MessagesStickerSet, ClientError> {
    client
        .invoke(
            &functions::StickersRemoveStickerFromSet {
                sticker: Box::new(sticker),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn change_sticker_position(
    client: Arc<Client>,
    sticker: types::InputDocument,
    position: i32,
) -> Result<types::MessagesStickerSet, ClientError> {
    client
        .invoke(
            &functions::StickersChangeStickerPosition {
                sticker: Box::new(sticker),
                position,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_sticker_set(
    client: Arc<Client>,
    stickerset: types::InputStickerSet,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::StickersDeleteStickerSet {
                stickerset: Box::new(stickerset),
            },
            Duration::from_secs(20),
        )
        .await
}

pub fn sticker_set_item(
    document: types::InputDocument,
    emoji: String,
    keywords: Option<String>,
) -> types::InputStickerSetItem {
    types::InputStickerSetItem::InputStickerSetItem(types::ctor::InputStickerSetItem {
        document: Box::new(document),
        emoji,
        mask_coords: None,
        keywords,
    })
}

pub async fn change_sticker(
    client: Arc<Client>,
    sticker: types::InputDocument,
    emoji: Option<String>,
    keywords: Option<String>,
    mask_coords: Option<types::MaskCoords>,
) -> Result<types::MessagesStickerSet, ClientError> {
    client
        .invoke(
            &functions::StickersChangeSticker {
                sticker: Box::new(sticker),
                emoji,
                mask_coords: mask_coords.map(Box::new),
                keywords,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn rename_sticker_set(
    client: Arc<Client>,
    stickerset: types::InputStickerSet,
    title: impl Into<String>,
) -> Result<types::MessagesStickerSet, ClientError> {
    client
        .invoke(
            &functions::StickersRenameStickerSet {
                stickerset: Box::new(stickerset),
                title: title.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn check_sticker_short_name(
    client: Arc<Client>,
    short_name: impl Into<String>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::StickersCheckShortName {
                short_name: short_name.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn suggest_sticker_short_name(
    client: Arc<Client>,
    title: impl Into<String>,
) -> Result<types::StickersSuggestedShortName, ClientError> {
    client
        .invoke(
            &functions::StickersSuggestShortName {
                title: title.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn set_sticker_set_thumb(
    client: Arc<Client>,
    stickerset: types::InputStickerSet,
    thumb: Option<types::InputDocument>,
    thumb_document_id: Option<i64>,
) -> Result<types::MessagesStickerSet, ClientError> {
    client
        .invoke(
            &functions::StickersSetStickerSetThumb {
                stickerset: Box::new(stickerset),
                thumb: thumb.map(Box::new),
                thumb_document_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn replace_sticker(
    client: Arc<Client>,
    sticker: types::InputDocument,
    new_sticker: types::InputStickerSetItem,
) -> Result<types::MessagesStickerSet, ClientError> {
    client
        .invoke(
            &functions::StickersReplaceSticker {
                sticker: Box::new(sticker),
                new_sticker: Box::new(new_sticker),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn save_gif(
    client: Arc<Client>,
    document: types::InputDocument,
    unsave: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesSaveGif {
                id: Box::new(document),
                unsave,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn save_recent_sticker(
    client: Arc<Client>,
    document: types::InputDocument,
    unsave: bool,
    attached: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesSaveRecentSticker {
                attached,
                id: Box::new(document),
                unsave,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn add_favorite_sticker(
    client: Arc<Client>,
    document: types::InputDocument,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesFaveSticker {
                id: Box::new(document),
                unfave: false,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn remove_favorite_sticker(
    client: Arc<Client>,
    document: types::InputDocument,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesFaveSticker {
                id: Box::new(document),
                unfave: true,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_faved_stickers(
    client: Arc<Client>,
    hash: i64,
) -> Result<types::MessagesFavedStickers, ClientError> {
    client
        .invoke(
            &functions::MessagesGetFavedStickers { hash },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_recent_stickers(
    client: Arc<Client>,
    hash: i64,
    attached: bool,
) -> Result<types::MessagesRecentStickers, ClientError> {
    client
        .invoke(
            &functions::MessagesGetRecentStickers { attached, hash },
            Duration::from_secs(20),
        )
        .await
}

pub async fn clear_recent_stickers(
    client: Arc<Client>,
    attached: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesClearRecentStickers { attached },
            Duration::from_secs(20),
        )
        .await
}

#[allow(clippy::too_many_arguments)]
pub async fn search_stickers(
    client: Arc<Client>,
    query: impl Into<String>,
    emoticon: impl Into<String>,
    lang_code: Vec<String>,
    offset: i32,
    limit: i32,
    hash: i64,
    emojis: bool,
) -> Result<types::MessagesFoundStickers, ClientError> {
    client
        .invoke(
            &functions::MessagesSearchStickers {
                emojis,
                q: query.into(),
                emoticon: emoticon.into(),
                lang_code,
                offset,
                limit,
                hash,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_stickers_by_emoticon(
    client: Arc<Client>,
    emoticon: impl Into<String>,
    hash: i64,
) -> Result<types::MessagesStickers, ClientError> {
    client
        .invoke(
            &functions::MessagesGetStickers {
                emoticon: emoticon.into(),
                hash,
            },
            Duration::from_secs(20),
        )
        .await
}
