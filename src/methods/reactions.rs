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

pub async fn send_reaction(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    reactions: Vec<types::Reaction>,
    big: bool,
    add_to_recent: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesSendReaction {
                big,
                add_to_recent,
                peer: Box::new(peer),
                msg_id: message_id,
                reaction: (!reactions.is_empty()).then_some(reactions),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn set_chat_available_reactions(
    client: Arc<Client>,
    peer: types::InputPeer,
    available_reactions: types::ChatReactions,
    reactions_limit: Option<i32>,
    paid_enabled: Option<bool>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesSetChatAvailableReactions {
                peer: Box::new(peer),
                available_reactions: Box::new(available_reactions),
                reactions_limit,
                paid_enabled,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_available_reactions(
    client: Arc<Client>,
    hash: i32,
) -> Result<types::MessagesAvailableReactions, ClientError> {
    client
        .invoke(
            &functions::MessagesGetAvailableReactions { hash },
            Duration::from_secs(20),
        )
        .await
}

pub async fn set_default_reaction(
    client: Arc<Client>,
    reaction: types::Reaction,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesSetDefaultReaction {
                reaction: Box::new(reaction),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn send_paid_reaction(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    count: i32,
    random_id: i64,
    private: Option<types::PaidReactionPrivacy>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesSendPaidReaction {
                peer: Box::new(peer),
                msg_id: message_id,
                count,
                random_id,
                private: private.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn toggle_paid_reaction_privacy(
    client: Arc<Client>,
    peer: types::InputPeer,
    message_id: i32,
    private: types::PaidReactionPrivacy,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesTogglePaidReactionPrivacy {
                peer: Box::new(peer),
                msg_id: message_id,
                private: Box::new(private),
            },
            Duration::from_secs(20),
        )
        .await
}
