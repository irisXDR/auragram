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

pub async fn delete_scheduled_messages(
    client: Arc<Client>,
    peer: types::InputPeer,
    ids: Vec<i32>,
) -> Result<(), ClientError> {
    let _: types::Updates = client
        .invoke(
            &functions::MessagesDeleteScheduledMessages {
                peer: Box::new(peer),
                id: ids,
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

pub async fn delete_messages(
    client: Arc<Client>,
    ids: Vec<i32>,
    revoke: bool,
) -> Result<(), ClientError> {
    let _: types::MessagesAffectedMessages = client
        .invoke(
            &functions::MessagesDeleteMessages { revoke, id: ids },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

pub async fn edit_message_reply_markup(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    reply_markup: types::ReplyMarkup,
) -> Result<(), ClientError> {
    let _: types::Updates = client
        .invoke(
            &functions::MessagesEditMessage {
                no_webpage: client.params().disable_web_page_preview,
                invert_media: false,
                peer: Box::new(peer),
                id: message_id,
                message: None,
                media: None,
                reply_markup: Some(Box::new(reply_markup)),
                entities: None,
                schedule_date: None,
                schedule_repeat_period: None,
                quick_reply_shortcut_id: None,
                rich_message: None,
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

pub async fn edit_message_caption(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    caption: String,
) -> Result<(), ClientError> {
    edit_message_caption_entities(client, peer, message_id, caption, None).await
}

pub async fn edit_message_caption_markdown(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    caption: String,
) -> Result<(), ClientError> {
    let parsed = crate::entities::parse_markdown(&caption);
    edit_message_caption_entities(client, peer, message_id, parsed.text, Some(parsed.entities))
        .await
}

pub async fn edit_message_caption_entities(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    caption: String,
    entities: Option<Vec<types::MessageEntity>>,
) -> Result<(), ClientError> {
    let _: types::Updates = client
        .invoke(
            &functions::MessagesEditMessage {
                no_webpage: client.params().disable_web_page_preview,
                invert_media: false,
                peer: Box::new(peer),
                id: message_id,
                message: Some(caption),
                media: None,
                reply_markup: None,
                entities,
                schedule_date: None,
                schedule_repeat_period: None,
                quick_reply_shortcut_id: None,
                rich_message: None,
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

pub async fn edit_message_media(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    media: types::InputMedia,
    caption: Option<String>,
) -> Result<(), ClientError> {
    let _: types::Updates = client
        .invoke(
            &functions::MessagesEditMessage {
                no_webpage: client.params().disable_web_page_preview,
                invert_media: false,
                peer: Box::new(peer),
                id: message_id,
                message: caption,
                media: Some(Box::new(media)),
                reply_markup: None,
                entities: None,
                schedule_date: None,
                schedule_repeat_period: None,
                quick_reply_shortcut_id: None,
                rich_message: None,
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

pub async fn edit_text(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    text: impl Into<String>,
) -> Result<(), ClientError> {
    edit_text_internal(client, peer, message_id, text.into(), None, None).await
}

pub async fn edit_text_with_entities(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    text: impl Into<String>,
    entities: Vec<types::MessageEntity>,
) -> Result<(), ClientError> {
    edit_text_internal(client, peer, message_id, text.into(), Some(entities), None).await
}

pub async fn edit_markdown(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    markdown: impl AsRef<str>,
) -> Result<(), ClientError> {
    let parsed = parse_markdown(markdown.as_ref());
    edit_text_internal(client, peer, message_id, parsed.text, Some(parsed.entities), None).await
}

pub async fn edit_html(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    html: impl AsRef<str>,
) -> Result<(), ClientError> {
    let parsed = parse_html(html.as_ref());
    edit_text_internal(client, peer, message_id, parsed.text, Some(parsed.entities), None).await
}

async fn edit_text_internal(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    text: String,
    entities: Option<Vec<types::MessageEntity>>,
    reply_markup: Option<types::ReplyMarkup>,
) -> Result<(), ClientError> {
    let _: types::Updates = client
        .invoke(
            &functions::MessagesEditMessage {
                no_webpage: client.params().disable_web_page_preview,
                invert_media: false,
                peer: Box::new(peer),
                id: message_id,
                message: Some(text),
                media: None,
                reply_markup: reply_markup.map(Box::new),
                entities,
                schedule_date: None,
                schedule_repeat_period: None,
                quick_reply_shortcut_id: None,
                rich_message: None,
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

/// Edit a message's text (HTML) and inline keyboard in one call — the
/// standard bot UI update path.
pub async fn edit_html_with_markup(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    html: impl AsRef<str>,
    reply_markup: types::ReplyMarkup,
) -> Result<(), ClientError> {
    let parsed = parse_html(html.as_ref());
    edit_text_internal(client, peer, message_id, parsed.text, Some(parsed.entities), Some(reply_markup)).await
}

pub async fn set_pinned(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    pinned: bool,
    silent: bool,
) -> Result<(), ClientError> {
    let _: types::Updates = client
        .invoke(
            &functions::MessagesUpdatePinnedMessage {
                silent,
                unpin: !pinned,
                pm_oneside: false,
                peer: Box::new(peer),
                id: message_id,
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

pub async fn edit_chat_about(
    client: Arc<Client>,
    peer: types::InputPeer,
    about: impl Into<String>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesEditChatAbout {
                peer: Box::new(peer),
                about: about.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn unpin_all_messages(
    client: Arc<Client>,
    peer: types::InputPeer,
    top_msg_id: Option<i32>,
    saved_peer_id: Option<types::InputPeer>,
) -> Result<types::MessagesAffectedHistory, ClientError> {
    client
        .invoke(
            &functions::MessagesUnpinAllMessages {
                peer: Box::new(peer),
                top_msg_id,
                saved_peer_id: saved_peer_id.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn toggle_todo_completed(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    completed: Vec<i32>,
    incompleted: Vec<i32>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesToggleTodoCompleted {
                peer: Box::new(peer),
                msg_id: message_id,
                completed,
                incompleted,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn append_todo_list(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    items: Vec<types::TodoItem>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesAppendTodoList {
                peer: Box::new(peer),
                msg_id: message_id,
                list: items,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn approve_suggested_post(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    schedule_date: Option<i32>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesToggleSuggestedPostApproval {
                reject: false,
                peer: Box::new(peer),
                msg_id: message_id,
                schedule_date,
                reject_comment: None,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn decline_suggested_post(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    reject_comment: Option<String>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesToggleSuggestedPostApproval {
                reject: true,
                peer: Box::new(peer),
                msg_id: message_id,
                schedule_date: None,
                reject_comment,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn send_scheduled_messages_now(
    client: Arc<Client>,
    peer: types::InputPeer,
    ids: Vec<i32>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesSendScheduledMessages {
                peer: Box::new(peer),
                id: ids,
            },
            Duration::from_secs(20),
        )
        .await
}
