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

use crate::entities::{parse_html, parse_markdown};
use crate::{Client, ClientError};
use crate::tl::generated::{functions, types};
use std::sync::Arc;
use std::time::Duration;
use super::forward::extract_message_id;

pub async fn send_text(
    client: Arc<Client>,
    peer: types::InputPeer,
    message: impl Into<String>,
) -> Result<Option<i32>, ClientError> {
    let response: types::Updates = client
        .invoke(
            &functions::MessagesSendMessage {
                no_webpage: client.params().disable_web_page_preview,
                silent: false,
                background: false,
                clear_draft: false,
                noforwards: false,
                update_stickersets_order: false,
                invert_media: false,
                allow_paid_floodskip: false,
                peer: Box::new(peer),
                reply_to: None,
                message: message.into(),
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
                rich_message: None,
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(extract_message_id(&response))
}

pub fn inline_url_markup(rows: Vec<Vec<(String, String)>>) -> types::ReplyMarkup {
    types::ReplyMarkup::ReplyInlineMarkup(types::ctor::ReplyInlineMarkup {
        force_reply: false,
        rows: rows
            .into_iter()
            .map(|row| {
                types::KeyboardInlineButtonRow::KeyboardInlineButtonRow(
                    types::ctor::KeyboardInlineButtonRow {
                        buttons: row
                            .into_iter()
                            .map(|(text, url)| {
                                types::KeyboardInlineButton::KeyboardInlineButton(
                                    types::ctor::KeyboardInlineButton {
                                        style: None,
                                        text,
                                        r#type: Box::new(
                                            types::InlineButtonType::InlineButtonTypeUrl(
                                                types::ctor::InlineButtonTypeUrl { url },
                                            ),
                                        ),
                                    },
                                )
                            })
                            .collect(),
                    },
                )
            })
            .collect(),
    })
}

pub async fn send_text_with_markup(
    client: Arc<Client>,
    peer: types::InputPeer,
    message: impl Into<String>,
    reply_markup: types::ReplyMarkup,
) -> Result<Option<i32>, ClientError> {
    send_message_internal(client, peer, message.into(), Some(reply_markup), None, None).await
}

pub async fn send_text_with_entities(
    client: Arc<Client>,
    peer: types::InputPeer,
    message: impl Into<String>,
    entities: Vec<types::MessageEntity>,
) -> Result<Option<i32>, ClientError> {
    send_message_internal(client, peer, message.into(), None, Some(entities), None).await
}

pub async fn send_text_with_entities_and_markup(
    client: Arc<Client>,
    peer: types::InputPeer,
    message: impl Into<String>,
    entities: Vec<types::MessageEntity>,
    reply_markup: types::ReplyMarkup,
) -> Result<Option<i32>, ClientError> {
    send_message_internal(
        client,
        peer,
        message.into(),
        Some(reply_markup),
        Some(entities),
        None,
    )
    .await
}

pub async fn send_markdown(
    client: Arc<Client>,
    peer: types::InputPeer,
    markdown: impl AsRef<str>,
) -> Result<Option<i32>, ClientError> {
    let parsed = parse_markdown(markdown.as_ref());
    send_message_internal(client, peer, parsed.text, None, Some(parsed.entities), None).await
}

pub async fn send_markdown_with_markup(
    client: Arc<Client>,
    peer: types::InputPeer,
    markdown: impl AsRef<str>,
    reply_markup: types::ReplyMarkup,
) -> Result<Option<i32>, ClientError> {
    let parsed = parse_markdown(markdown.as_ref());
    send_message_internal(
        client,
        peer,
        parsed.text,
        Some(reply_markup),
        Some(parsed.entities),
        None,
    )
    .await
}

pub async fn send_html(
    client: Arc<Client>,
    peer: types::InputPeer,
    html: impl AsRef<str>,
) -> Result<Option<i32>, ClientError> {
    let parsed = parse_html(html.as_ref());
    send_message_internal(client, peer, parsed.text, None, Some(parsed.entities), None).await
}

pub async fn send_html_with_markup(
    client: Arc<Client>,
    peer: types::InputPeer,
    html: impl AsRef<str>,
    reply_markup: types::ReplyMarkup,
) -> Result<Option<i32>, ClientError> {
    let parsed = parse_html(html.as_ref());
    send_message_internal(
        client,
        peer,
        parsed.text,
        Some(reply_markup),
        Some(parsed.entities),
        None,
    )
    .await
}

pub async fn send_text_scheduled(
    client: Arc<Client>,
    peer: types::InputPeer,
    message: impl Into<String>,
    schedule_date: i32,
) -> Result<Option<i32>, ClientError> {
    send_message_internal(
        client,
        peer,
        message.into(),
        None,
        None,
        Some(schedule_date),
    )
    .await
}

async fn send_message_internal(
    client: Arc<Client>,
    peer: types::InputPeer,
    message: String,
    reply_markup: Option<types::ReplyMarkup>,
    entities: Option<Vec<types::MessageEntity>>,
    schedule_date: Option<i32>,
) -> Result<Option<i32>, ClientError> {
    let response: types::Updates = client
        .invoke(
            &functions::MessagesSendMessage {
                no_webpage: client.params().disable_web_page_preview,
                silent: false,
                background: false,
                clear_draft: false,
                noforwards: false,
                update_stickersets_order: false,
                invert_media: false,
                allow_paid_floodskip: false,
                peer: Box::new(peer),
                reply_to: None,
                message,
                random_id: rand::random(),
                reply_markup: reply_markup.map(Box::new),
                entities,
                schedule_date,
                schedule_repeat_period: None,
                send_as: None,
                quick_reply_shortcut: None,
                effect: None,
                allow_paid_stars: None,
                suggested_post: None,
                rich_message: None,
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(extract_message_id(&response))
}

pub async fn send_input_media(
    client: Arc<Client>,
    peer: types::InputPeer,
    media: types::InputMedia,
    caption: String,
    entities: Option<Vec<types::MessageEntity>>,
) -> Result<Option<i32>, ClientError> {
    let response: types::Updates = client
        .invoke(
            &functions::MessagesSendMedia {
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
                entities,
                schedule_date: None,
                schedule_repeat_period: None,
                send_as: None,
                quick_reply_shortcut: None,
                effect: None,
                allow_paid_stars: None,
                suggested_post: None,
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(extract_message_id(&response))
}

pub async fn send_location(
    client: Arc<Client>,
    peer: types::InputPeer,
    latitude: f64,
    longitude: f64,
) -> Result<Option<i32>, ClientError> {
    send_input_media(
        client,
        peer,
        types::InputMedia::InputMediaGeoPoint(types::ctor::InputMediaGeoPoint {
            geo_point: Box::new(types::InputGeoPoint::InputGeoPoint(
                types::ctor::InputGeoPoint {
                    lat: latitude,
                    long: longitude,
                    accuracy_radius: None,
                },
            )),
        }),
        String::new(),
        None,
    )
    .await
}

pub async fn send_contact(
    client: Arc<Client>,
    peer: types::InputPeer,
    phone_number: String,
    first_name: String,
    last_name: String,
    vcard: String,
) -> Result<Option<i32>, ClientError> {
    send_input_media(
        client,
        peer,
        types::InputMedia::InputMediaContact(types::ctor::InputMediaContact {
            phone_number,
            first_name,
            last_name,
            vcard,
        }),
        String::new(),
        None,
    )
    .await
}

pub async fn send_dice(
    client: Arc<Client>,
    peer: types::InputPeer,
    emoticon: String,
) -> Result<Option<i32>, ClientError> {
    send_input_media(
        client,
        peer,
        types::InputMedia::InputMediaDice(types::ctor::InputMediaDice { emoticon }),
        String::new(),
        None,
    )
    .await
}

pub async fn send_venue(
    client: Arc<Client>,
    peer: types::InputPeer,
    latitude: f64,
    longitude: f64,
    title: String,
    address: String,
    provider: String,
    venue_id: String,
    venue_type: String,
) -> Result<Option<i32>, ClientError> {
    send_input_media(
        client,
        peer,
        types::InputMedia::InputMediaVenue(types::ctor::InputMediaVenue {
            geo_point: Box::new(types::InputGeoPoint::InputGeoPoint(
                types::ctor::InputGeoPoint {
                    lat: latitude,
                    long: longitude,
                    accuracy_radius: None,
                },
            )),
            title,
            address,
            provider,
            venue_id,
            venue_type,
        }),
        String::new(),
        None,
    )
    .await
}

pub async fn send_game(
    client: Arc<Client>,
    peer: types::InputPeer,
    bot: types::InputUser,
    short_name: String,
) -> Result<Option<i32>, ClientError> {
    send_input_media(
        client,
        peer,
        types::InputMedia::InputMediaGame(types::ctor::InputMediaGame {
            id: Box::new(types::InputGame::InputGameShortName(
                types::ctor::InputGameShortName {
                    bot_id: Box::new(bot),
                    short_name,
                },
            )),
        }),
        String::new(),
        None,
    )
    .await
}
