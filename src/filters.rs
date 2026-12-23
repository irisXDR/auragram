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

//! Update filtering and compositional event matching.

use crate::handlers::{UpdateContext, update_message};
use crate::tl::generated::types;

#[derive(Clone, Debug)]
pub enum UpdateFilter {
    All,
    NewMessage,
    EditedMessage,
    ChannelPost,
    MediaMessage,
    Command(String),
    FromUser(i64),
    CallbackQuery,
    InlineQuery,
    DeletedMessage,
    UserStatus,
    MessageReaction,
    Poll,
    ChatMember,
    EphemeralMessage,
    ChosenInlineResult,
    ChatJoinRequest,
    Story,
    BusinessConnection,
    ShippingQuery,
    PreCheckoutQuery,
    PurchasedPaidMedia,
    ManagedBot,
    ChatBoost,
    GuestMessage,
    WalletState,
    WidgetQuery,
    SharedWidgetQuery,
    And(Vec<UpdateFilter>),
    Or(Vec<UpdateFilter>),
    Not(Box<UpdateFilter>),
}

impl UpdateFilter {
    pub fn matches(&self, context: &UpdateContext) -> bool {
        self.matches_update(&context.update)
    }

    pub fn matches_update(&self, update: &types::Update) -> bool {
        match self {
            Self::All => true,
            Self::NewMessage => matches!(
                update,
                types::Update::UpdateNewMessage(_)
                    | types::Update::UpdateNewChannelMessage(_)
                    | types::Update::UpdateNewScheduledMessage(_)
                    | types::Update::UpdateBotNewBusinessMessage(_)
            ),
            Self::EditedMessage => matches!(
                update,
                types::Update::UpdateEditMessage(_)
                    | types::Update::UpdateEditChannelMessage(_)
                    | types::Update::UpdateBotEditBusinessMessage(_)
            ),
            Self::ChannelPost => {
                matches!(
                    update,
                    types::Update::UpdateNewChannelMessage(_)
                        | types::Update::UpdateEditChannelMessage(_)
                ) && update_message(update).is_some_and(|message| message.post)
            }
            Self::MediaMessage => {
                update_message(update).is_some_and(|message| message.media.is_some())
            }
            Self::Command(command) => update_message(update).is_some_and(|message| {
                let text = message.message.trim_start();
                let Some(rest) = text.strip_prefix('/') else {
                    return false;
                };
                let name = rest
                    .split_whitespace()
                    .next()
                    .unwrap_or_default()
                    .split('@')
                    .next()
                    .unwrap_or_default();
                name.eq_ignore_ascii_case(command)
            }),
            Self::CallbackQuery => matches!(
                update,
                types::Update::UpdateBotCallbackQuery(_)
                    | types::Update::UpdateInlineBotCallbackQuery(_)
                    | types::Update::UpdateBusinessBotCallbackQuery(_)
            ),
            Self::InlineQuery => matches!(update, types::Update::UpdateBotInlineQuery(_)),
            Self::DeletedMessage => matches!(
                update,
                types::Update::UpdateDeleteMessages(_)
                    | types::Update::UpdateDeleteChannelMessages(_)
                    | types::Update::UpdateDeleteScheduledMessages(_)
                    | types::Update::UpdateBotDeleteBusinessMessage(_)
                    | types::Update::UpdateDeleteEphemeralMessages(_)
            ),
            Self::UserStatus => matches!(update, types::Update::UpdateUserStatus(_)),
            Self::MessageReaction => matches!(
                update,
                types::Update::UpdateMessageReactions(_)
                    | types::Update::UpdateBotMessageReaction(_)
                    | types::Update::UpdateBotMessageReactions(_)
            ),
            Self::Poll => matches!(
                update,
                types::Update::UpdateMessagePoll(_) | types::Update::UpdateMessagePollVote(_)
            ),
            Self::ChatMember => matches!(
                update,
                types::Update::UpdateChatParticipant(_)
                    | types::Update::UpdateChannelParticipant(_)
                    | types::Update::UpdateChatParticipantAdd(_)
                    | types::Update::UpdateChatParticipantDelete(_)
                    | types::Update::UpdateChatParticipantAdmin(_)
                    | types::Update::UpdateBotStopped(_)
            ),
            Self::EphemeralMessage => matches!(
                update,
                types::Update::UpdateNewEphemeralMessage(_)
                    | types::Update::UpdateEditEphemeralMessage(_)
                    | types::Update::UpdateDeleteEphemeralMessages(_)
            ),
            Self::ChosenInlineResult => matches!(update, types::Update::UpdateBotInlineSend(_)),
            Self::ChatJoinRequest => {
                matches!(update, types::Update::UpdateBotChatInviteRequester(_))
            }
            Self::Story => matches!(update, types::Update::UpdateStory(_)),
            Self::BusinessConnection => {
                matches!(update, types::Update::UpdateBotBusinessConnect(_))
            }
            Self::ShippingQuery => matches!(update, types::Update::UpdateBotShippingQuery(_)),
            Self::PreCheckoutQuery => {
                matches!(update, types::Update::UpdateBotPrecheckoutQuery(_))
            }
            Self::PurchasedPaidMedia => {
                matches!(update, types::Update::UpdateBotPurchasedPaidMedia(_))
            }
            Self::ManagedBot => matches!(update, types::Update::UpdateManagedBot(_)),
            Self::ChatBoost => matches!(update, types::Update::UpdateBotChatBoost(_)),
            Self::GuestMessage => matches!(update, types::Update::UpdateBotGuestChatQuery(_)),
            Self::WalletState => matches!(update, types::Update::UpdateWalletState(_)),
            Self::WidgetQuery => matches!(
                update,
                types::Update::UpdateBotWidgetQuery(_)
                    | types::Update::UpdateInlineBotWidgetQuery(_)
            ),
            Self::SharedWidgetQuery => {
                matches!(update, types::Update::UpdateBotWidgetCopyQuery(_))
            }
            Self::And(filters) => filters.iter().all(|filter| filter.matches_update(update)),
            Self::Or(filters) => filters.iter().any(|filter| filter.matches_update(update)),
            Self::Not(filter) => !filter.matches_update(update),
            Self::FromUser(user_id) => {
                update_message(update).is_some_and(|message| match message.from_id.as_deref() {
                    Some(types::Peer::PeerUser(peer)) => peer.user_id == *user_id,
                    None if !message.out => matches!(
                        message.peer_id.as_ref(),
                        types::Peer::PeerUser(peer) if peer.user_id == *user_id
                    ),
                    _ => false,
                })
            }
        }
    }
}
