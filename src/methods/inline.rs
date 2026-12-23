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
use crate::tl::generated::{functions, types};
use std::sync::Arc;
use std::time::Duration;

pub async fn get_inline_bot_results(
    client: Arc<Client>,
    bot: types::InputUser,
    peer: types::InputPeer,
    query: impl Into<String>,
    offset: impl Into<String>,
    geo_point: Option<types::InputGeoPoint>,
) -> Result<types::MessagesBotResults, ClientError> {
    client
        .invoke(
            &functions::MessagesGetInlineBotResults {
                bot: Box::new(bot),
                peer: Box::new(peer),
                geo_point: geo_point.map(Box::new),
                query: query.into(),
                offset: offset.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

#[allow(clippy::too_many_arguments)]
pub async fn set_inline_bot_results(
    client: Arc<Client>,
    query_id: i64,
    results: Vec<types::InputBotInlineResult>,
    cache_time: i32,
    gallery: bool,
    private: bool,
    next_offset: Option<String>,
    switch_pm: Option<types::InlineBotSwitchPM>,
    switch_webview: Option<types::InlineBotWebView>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesSetInlineBotResults {
                gallery,
                private,
                query_id,
                results,
                cache_time,
                next_offset,
                switch_pm: switch_pm.map(Box::new),
                switch_webview: switch_webview.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

#[allow(clippy::too_many_arguments)]
pub async fn send_inline_bot_result(
    client: Arc<Client>,
    peer: types::InputPeer,
    random_id: i64,
    query_id: i64,
    id: impl Into<String>,
    reply_to: Option<types::InputReplyTo>,
    schedule_date: Option<i32>,
    send_as: Option<types::InputPeer>,
    silent: bool,
    background: bool,
    clear_draft: bool,
    hide_via: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesSendInlineBotResult {
                silent,
                background,
                clear_draft,
                hide_via,
                peer: Box::new(peer),
                reply_to: reply_to.map(Box::new),
                random_id,
                query_id,
                id: id.into(),
                schedule_date,
                send_as: send_as.map(Box::new),
                quick_reply_shortcut: None,
                allow_paid_stars: None,
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn set_game_score(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    user: types::InputUser,
    score: i32,
    edit_message: bool,
    force: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesSetGameScore {
                edit_message,
                force,
                peer: Box::new(peer),
                id: message_id,
                user_id: Box::new(user),
                score,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn set_inline_game_score(
    client: Arc<Client>,
    id: types::InputBotInlineMessageID,
    user: types::InputUser,
    score: i32,
    edit_message: bool,
    force: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesSetInlineGameScore {
                edit_message,
                force,
                id: Box::new(id),
                user_id: Box::new(user),
                score,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_inline_game_high_scores(
    client: Arc<Client>,
    id: types::InputBotInlineMessageID,
    user: types::InputUser,
) -> Result<types::MessagesHighScores, ClientError> {
    client
        .invoke(
            &functions::MessagesGetInlineGameHighScores {
                id: Box::new(id),
                user_id: Box::new(user),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_game_high_scores(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    user: types::InputUser,
) -> Result<types::MessagesHighScores, ClientError> {
    client
        .invoke(
            &functions::MessagesGetGameHighScores {
                peer: Box::new(peer),
                id: message_id,
                user_id: Box::new(user),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn request_web_view(
    client: Arc<Client>,
    peer: types::InputPeer,
    bot: types::InputUser,
    platform: impl Into<String>,
    url: Option<String>,
    start_param: Option<String>,
    theme_params: Option<types::DataJSON>,
    reply_to: Option<types::InputReplyTo>,
    send_as: Option<types::InputPeer>,
    from_bot_menu: bool,
    silent: bool,
    compact: bool,
    fullscreen: bool,
) -> Result<types::WebViewResult, ClientError> {
    client
        .invoke(
            &functions::MessagesRequestWebView {
                from_bot_menu,
                silent,
                compact,
                fullscreen,
                peer: Box::new(peer),
                bot: Box::new(bot),
                url,
                start_param,
                theme_params: theme_params.map(Box::new),
                platform: platform.into(),
                reply_to: reply_to.map(Box::new),
                send_as: send_as.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn send_web_view_data(
    client: Arc<Client>,
    bot: types::InputUser,
    random_id: i64,
    button_text: impl Into<String>,
    data: impl Into<String>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesSendWebViewData {
                bot: Box::new(bot),
                random_id,
                button_text: button_text.into(),
                data: data.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn send_web_view_result_message(
    client: Arc<Client>,
    bot_query_id: impl Into<String>,
    result: types::InputBotInlineResult,
) -> Result<types::WebViewMessageSent, ClientError> {
    client
        .invoke(
            &functions::MessagesSendWebViewResultMessage {
                bot_query_id: bot_query_id.into(),
                result: Box::new(result),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn prolong_web_view(
    client: Arc<Client>,
    peer: types::InputPeer,
    bot: types::InputUser,
    query_id: i64,
    reply_to: Option<types::InputReplyTo>,
    send_as: Option<types::InputPeer>,
    silent: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesProlongWebView {
                silent,
                peer: Box::new(peer),
                bot: Box::new(bot),
                query_id,
                reply_to: reply_to.map(Box::new),
                send_as: send_as.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn request_simple_web_view(
    client: Arc<Client>,
    bot: types::InputUser,
    platform: impl Into<String>,
    url: Option<String>,
    start_param: Option<String>,
    theme_params: Option<types::DataJSON>,
    compact: bool,
    fullscreen: bool,
) -> Result<types::WebViewResult, ClientError> {
    client
        .invoke(
            &functions::MessagesRequestSimpleWebView {
                from_switch_webview: false,
                from_side_menu: false,
                compact,
                fullscreen,
                bot: Box::new(bot),
                url,
                start_param,
                theme_params: theme_params.map(Box::new),
                platform: platform.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_bot_callback_answer(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    data: Option<Vec<u8>>,
    game: bool,
    password: Option<types::InputCheckPasswordSRP>,
) -> Result<types::MessagesBotCallbackAnswer, ClientError> {
    client
        .invoke(
            &functions::MessagesGetBotCallbackAnswer {
                game,
                peer: Box::new(peer),
                msg_id: message_id,
                data: data.map(crate::tl::primitives::TlBytes),
                password: password.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn answer_callback_query(
    client: Arc<Client>,
    query_id: i64,
    message: Option<String>,
    url: Option<String>,
    cache_time: i32,
    alert: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesSetBotCallbackAnswer {
                alert,
                query_id,
                message,
                url,
                cache_time,
            },
            Duration::from_secs(20),
        )
        .await
}

#[allow(clippy::too_many_arguments)]
pub async fn edit_inline_bot_message(
    client: Arc<Client>,
    id: types::InputBotInlineMessageID,
    message: Option<String>,
    entities: Option<Vec<types::MessageEntity>>,
    media: Option<types::InputMedia>,
    reply_markup: Option<types::ReplyMarkup>,
    no_webpage: bool,
    invert_media: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesEditInlineBotMessage {
                no_webpage,
                invert_media,
                id: Box::new(id),
                message,
                media: media.map(Box::new),
                reply_markup: reply_markup.map(Box::new),
                entities,
                rich_message: None,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn save_prepared_inline_message(
    client: Arc<Client>,
    user: types::InputUser,
    result: types::InputBotInlineResult,
    peer_types: Option<Vec<types::InlineQueryPeerType>>,
) -> Result<types::MessagesBotPreparedInlineMessage, ClientError> {
    client
        .invoke(
            &functions::MessagesSavePreparedInlineMessage {
                result: Box::new(result),
                user_id: Box::new(user),
                peer_types,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_prepared_inline_message(
    client: Arc<Client>,
    bot: types::InputUser,
    id: impl Into<String>,
) -> Result<types::MessagesPreparedInlineMessage, ClientError> {
    client
        .invoke(
            &functions::MessagesGetPreparedInlineMessage {
                bot: Box::new(bot),
                id: id.into(),
            },
            Duration::from_secs(20),
        )
        .await
}
