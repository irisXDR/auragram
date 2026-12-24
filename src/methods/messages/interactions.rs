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
use super::history::get_messages_for_peer;
use super::send::send_input_media;

/// Increment view counters on channel posts — the AutoView primitive.
pub async fn view_messages(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_ids: Vec<i32>,
) -> Result<(), ClientError> {
    view_messages_read(client, peer, message_ids, false).await
}

/// `view_messages` with optional force-read — pyroblack parity: the read
/// clears the channel's unread badge up to the newest viewed message, the
/// way a human actually opening the channel would.
pub async fn view_messages_read(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_ids: Vec<i32>,
    force_read: bool,
) -> Result<(), ClientError> {
    let _: Vec<types::MessageViews> = client
        .invoke(
            &functions::MessagesGetMessagesViews {
                peer: Box::new(peer.clone()),
                id: message_ids.clone(),
                increment: true,
            },
            Duration::from_secs(20),
        )
        .await?;
    if force_read {
        if let Some(max_id) = message_ids.iter().copied().max() {
            let _ = client
                .invoke::<_, types::MessagesAffectedMessages>(
                    &functions::MessagesReadHistory {
                        peer: Box::new(peer),
                        max_id,
                    },
                    Duration::from_secs(15),
                )
                .await;
        }
    }
    Ok(())
}

pub async fn answer_callback_query(
    client: Arc<Client>,
    query_id: i64,
    message: Option<String>,
    url: Option<String>,
    alert: bool,
    cache_time: i32,
) -> Result<bool, ClientError> {
    client
        .invoke::<_, bool>(
            &functions::MessagesSetBotCallbackAnswer {
                alert,
                query_id,
                message,
                url,
                cache_time,
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn send_reaction(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    emoticons: Vec<String>,
    big: bool,
) -> Result<(), ClientError> {
    let reaction = if emoticons.is_empty() {
        None
    } else {
        Some(
            emoticons
                .into_iter()
                .map(|emoticon| {
                    types::Reaction::ReactionEmoji(types::ctor::ReactionEmoji { emoticon })
                })
                .collect(),
        )
    };
    let _: types::Updates = client
        .invoke(
            &functions::MessagesSendReaction {
                big,
                add_to_recent: false,
                peer: Box::new(peer),
                msg_id: message_id,
                reaction,
            },
            Duration::from_secs(15),
        )
        .await?;
    Ok(())
}

pub async fn send_chat_action(
    client: Arc<Client>,
    peer: types::InputPeer,
    action: types::SendMessageAction,
    top_message_id: Option<i32>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesSetTyping {
                peer: Box::new(peer),
                top_msg_id: top_message_id,
                action: Box::new(action),
            },
            Duration::from_secs(10),
        )
        .await
}

pub struct PollOptions {
    pub anonymous: bool,
    pub multiple_choice: bool,
    pub quiz: bool,
    pub close_period: Option<i32>,
    pub close_date: Option<i32>,
    pub correct_answers: Option<Vec<i32>>,
}

impl Default for PollOptions {
    fn default() -> Self {
        Self {
            anonymous: true,
            multiple_choice: false,
            quiz: false,
            close_period: None,
            close_date: None,
            correct_answers: None,
        }
    }
}

pub async fn send_poll(
    client: Arc<Client>,
    peer: types::InputPeer,
    question: String,
    answers: Vec<String>,
    options: PollOptions,
) -> Result<Option<i32>, ClientError> {
    let text_with_entities = |text: String| {
        Box::new(types::TextWithEntities::TextWithEntities(
            types::ctor::TextWithEntities {
                text,
                entities: Vec::new(),
            },
        ))
    };
    let answers = answers
        .into_iter()
        .map(|answer| {
            types::PollAnswer::InputPollAnswer(types::ctor::InputPollAnswer {
                text: text_with_entities(answer),
                media: None,
            })
        })
        .collect();
    send_input_media(
        client,
        peer,
        types::InputMedia::InputMediaPoll(types::ctor::InputMediaPoll {
            poll: Box::new(types::Poll::Poll(types::ctor::Poll {
                id: rand::random(),
                closed: false,
                public_voters: !options.anonymous,
                multiple_choice: options.multiple_choice,
                quiz: options.quiz,
                open_answers: false,
                revoting_disabled: false,
                shuffle_answers: false,
                hide_results_until_close: false,
                creator: false,
                subscribers_only: false,
                question: text_with_entities(question),
                answers,
                close_period: options.close_period,
                close_date: options.close_date,
                countries_iso2: None,
                hash: 0,
            })),
            correct_answers: options.correct_answers,
            attached_media: None,
            solution: None,
            solution_entities: None,
            solution_media: None,
        }),
        String::new(),
        None,
    )
    .await
}

pub async fn send_reactions(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    reactions: Vec<types::Reaction>,
    big: bool,
) -> Result<(), ClientError> {
    send_reactions_recent(client, peer, message_id, reactions, big, false).await
}

/// `send_reactions` with control over the recent-reactions list — pyroblack
/// parity: engagement reactions pass `add_to_recent` so the emoji lands in
/// the account's recents, the way a human tap does.
pub async fn send_reactions_recent(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    reactions: Vec<types::Reaction>,
    big: bool,
    add_to_recent: bool,
) -> Result<(), ClientError> {
    let reaction = (!reactions.is_empty()).then_some(reactions);
    let _: types::Updates = client
        .invoke(
            &functions::MessagesSendReaction {
                big,
                add_to_recent,
                peer: Box::new(peer),
                msg_id: message_id,
                reaction,
            },
            Duration::from_secs(15),
        )
        .await?;
    Ok(())
}

pub fn custom_emoji_reaction(document_id: i64) -> types::Reaction {
    types::Reaction::ReactionCustomEmoji(types::ctor::ReactionCustomEmoji { document_id })
}

pub async fn get_poll_results(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    poll_hash: i64,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesGetPollResults {
                peer: Box::new(peer),
                msg_id: message_id,
                poll_hash,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_poll_votes(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    option: Option<Vec<u8>>,
    offset: Option<String>,
    limit: i32,
) -> Result<types::MessagesVotesList, ClientError> {
    client
        .invoke(
            &functions::MessagesGetPollVotes {
                peer: Box::new(peer),
                id: message_id,
                option: option.map(crate::tl::primitives::TlBytes),
                offset,
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn translate_text(
    client: Arc<Client>,
    to_lang: impl Into<String>,
    text: Vec<types::TextWithEntities>,
    peer: Option<types::InputPeer>,
    message_ids: Option<Vec<i32>>,
    tone: Option<String>,
) -> Result<types::MessagesTranslatedText, ClientError> {
    client
        .invoke(
            &functions::MessagesTranslateText {
                peer: peer.map(Box::new),
                id: message_ids,
                text: (!text.is_empty()).then_some(text),
                to_lang: to_lang.into(),
                tone,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_fact_check(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_ids: Vec<i32>,
) -> Result<Vec<types::FactCheck>, ClientError> {
    client
        .invoke(
            &functions::MessagesGetFactCheck {
                peer: Box::new(peer),
                msg_id: message_ids,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_extended_media(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_ids: Vec<i32>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesGetExtendedMedia {
                peer: Box::new(peer),
                id: message_ids,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn set_typing(
    client: Arc<Client>,
    peer: types::InputPeer,
    action: types::SendMessageAction,
    top_msg_id: Option<i32>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesSetTyping {
                peer: Box::new(peer),
                top_msg_id,
                action: Box::new(action),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn report_spam(client: Arc<Client>, peer: types::InputPeer) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesReportSpam {
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn report(
    client: Arc<Client>,
    peer: types::InputPeer,
    ids: Vec<i32>,
    option: Vec<u8>,
    message: impl Into<String>,
) -> Result<types::ReportResult, ClientError> {
    client
        .invoke(
            &functions::MessagesReport {
                peer: Box::new(peer),
                id: ids,
                option: crate::tl::primitives::TlBytes(option),
                message: message.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn report_reaction(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    reaction_peer: types::InputPeer,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesReportReaction {
                peer: Box::new(peer),
                id: message_id,
                reaction_peer: Box::new(reaction_peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn mark_dialog_unread(
    client: Arc<Client>,
    peer: types::InputDialogPeer,
    unread: bool,
    parent_peer: Option<types::InputPeer>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesMarkDialogUnread {
                unread,
                parent_peer: parent_peer.map(Box::new),
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn read_reactions(
    client: Arc<Client>,
    peer: types::InputPeer,
    top_msg_id: Option<i32>,
    saved_peer_id: Option<types::InputPeer>,
) -> Result<types::MessagesAffectedHistory, ClientError> {
    client
        .invoke(
            &functions::MessagesReadReactions {
                peer: Box::new(peer),
                top_msg_id,
                saved_peer_id: saved_peer_id.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn vote_poll(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    options: Vec<Vec<u8>>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesSendVote {
                peer: Box::new(peer),
                msg_id: message_id,
                options: options
                    .into_iter()
                    .map(crate::tl::primitives::TlBytes)
                    .collect(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn stop_poll(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
) -> Result<types::Updates, ClientError> {
    let messages = get_messages_for_peer(client.clone(), peer.clone(), vec![message_id]).await?;
    let poll = messages.iter().find_map(|message| match message {
        types::Message::Message(value) => match value.media.as_deref() {
            Some(types::MessageMedia::MessageMediaPoll(media)) => match media.poll.as_ref() {
                types::Poll::Poll(poll) => Some(poll.clone()),
            },
            _ => None,
        },
        _ => None,
    });
    let Some(mut poll) = poll else {
        return Err(ClientError::UnexpectedResponse);
    };
    poll.closed = true;
    let media = types::InputMedia::InputMediaPoll(types::ctor::InputMediaPoll {
        poll: Box::new(types::Poll::Poll(poll)),
        correct_answers: None,
        attached_media: None,
        solution: None,
        solution_entities: None,
        solution_media: None,
    });
    client
        .invoke(
            &functions::MessagesEditMessage {
                no_webpage: client.params().disable_web_page_preview,
                invert_media: false,
                peer: Box::new(peer),
                id: message_id,
                message: None,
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
        .await
}

pub async fn transcribe_audio(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
) -> Result<types::MessagesTranscribedAudio, ClientError> {
    client
        .invoke(
            &functions::MessagesTranscribeAudio {
                peer: Box::new(peer),
                msg_id: message_id,
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn rate_transcribed_audio(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    transcription_id: i64,
    good: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesRateTranscribedAudio {
                peer: Box::new(peer),
                msg_id: message_id,
                transcription_id,
                good,
            },
            Duration::from_secs(20),
        )
        .await
}
