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

pub async fn create_channel(
    client: Arc<Client>,
    title: impl Into<String>,
    about: impl Into<String>,
    broadcast: bool,
) -> Result<Option<types::InputChannel>, ClientError> {
    create_chat_channel(client, title, about, broadcast, !broadcast, false).await
}

pub async fn create_supergroup(
    client: Arc<Client>,
    title: impl Into<String>,
    about: impl Into<String>,
) -> Result<Option<types::InputChannel>, ClientError> {
    create_chat_channel(client, title, about, false, true, false).await
}

pub async fn create_forum(
    client: Arc<Client>,
    title: impl Into<String>,
    about: impl Into<String>,
) -> Result<Option<types::InputChannel>, ClientError> {
    create_chat_channel(client, title, about, false, true, true).await
}

pub async fn create_chat_channel(
    client: Arc<Client>,
    title: impl Into<String>,
    about: impl Into<String>,
    broadcast: bool,
    megagroup: bool,
    forum: bool,
) -> Result<Option<types::InputChannel>, ClientError> {
    let updates: types::Updates = client
        .invoke(
            &functions::ChannelsCreateChannel {
                broadcast,
                megagroup,
                for_import: false,
                forum,
                title: title.into(),
                about: about.into(),
                geo_point: None,
                address: None,
                ttl_period: None,
            },
            Duration::from_secs(20),
        )
        .await?;
    let chats = match &updates {
        types::Updates::Updates(value) => {
            client.cache_users(&value.users);
            &value.chats
        }
        types::Updates::UpdatesCombined(value) => {
            client.cache_users(&value.users);
            &value.chats
        }
        _ => return Ok(None),
    };
    client.cache_chats(chats);
    for chat in chats {
        if let types::Chat::Channel(channel) = chat {
            if let Some(access_hash) = channel.access_hash {
                return Ok(Some(types::InputChannel::InputChannel(
                    types::ctor::InputChannel {
                        channel_id: channel.id,
                        access_hash,
                    },
                )));
            }
        }
    }
    Ok(None)
}

pub async fn delete_channel(
    client: Arc<Client>,
    channel: types::InputChannel,
) -> Result<(), ClientError> {
    let _: types::Updates = client
        .invoke(
            &functions::ChannelsDeleteChannel {
                channel: Box::new(channel),
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

/// Resolve and cache channels by bare id. Telegram generally requires an
/// access hash, but zero-hash resolution is also the bootstrap path used when
/// the account is already a participant and Telegram permits the lookup.
pub async fn resolve_channels(
    client: Arc<Client>,
    channel_ids: &[i64],
) -> Result<Vec<types::InputChannel>, ClientError> {
    if channel_ids.is_empty() {
        return Ok(Vec::new());
    }
    let inputs = channel_ids
        .iter()
        .map(|channel_id| {
            types::InputChannel::InputChannel(types::ctor::InputChannel {
                channel_id: *channel_id,
                access_hash: 0,
            })
        })
        .collect();
    let response: types::MessagesChats = client
        .invoke(
            &functions::ChannelsGetChannels { id: inputs },
            Duration::from_secs(20),
        )
        .await?;
    let chats = match response {
        types::MessagesChats::MessagesChats(value) => value.chats,
        types::MessagesChats::MessagesChatsSlice(value) => value.chats,
    };
    client.cache_chats(&chats);
    let mut resolved = Vec::new();
    for chat in chats {
        if let types::Chat::Channel(channel) = chat {
            if let Some(access_hash) = channel.access_hash {
                resolved.push(types::InputChannel::InputChannel(
                    types::ctor::InputChannel {
                        channel_id: channel.id,
                        access_hash,
                    },
                ));
            }
        }
    }
    Ok(resolved)
}

pub async fn delete_messages(
    client: Arc<Client>,
    channel: types::InputChannel,
    ids: Vec<i32>,
) -> Result<(), ClientError> {
    let _: types::MessagesAffectedMessages = client
        .invoke(
            &functions::ChannelsDeleteMessages {
                channel: Box::new(channel),
                id: ids,
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

pub async fn get_participant(
    client: Arc<Client>,
    channel: types::InputChannel,
    participant: types::InputPeer,
) -> Result<types::ChannelParticipant, ClientError> {
    let response: types::ChannelsChannelParticipant = client
        .invoke(
            &functions::ChannelsGetParticipant {
                channel: Box::new(channel),
                participant: Box::new(participant),
            },
            Duration::from_secs(20),
        )
        .await?;
    match response {
        types::ChannelsChannelParticipant::ChannelsChannelParticipant(value) => {
            client.cache_users(&value.users);
            client.cache_chats(&value.chats);
            Ok(*value.participant)
        }
    }
}

fn banned_rights(view_messages: bool) -> types::ChatBannedRights {
    types::ChatBannedRights::ChatBannedRights(types::ctor::ChatBannedRights {
        view_messages,
        send_messages: false,
        send_media: false,
        send_stickers: false,
        send_gifs: false,
        send_games: false,
        send_inline: false,
        embed_links: false,
        send_polls: false,
        change_info: false,
        invite_users: false,
        pin_messages: false,
        manage_topics: false,
        send_photos: false,
        send_videos: false,
        send_roundvideos: false,
        send_audios: false,
        send_voices: false,
        send_docs: false,
        send_plain: false,
        edit_rank: false,
        send_reactions: false,
        manage_linked_peers: false,
        until_date: 0,
    })
}

pub async fn edit_banned(
    client: Arc<Client>,
    channel: types::InputChannel,
    participant: types::InputPeer,
    banned: bool,
) -> Result<(), ClientError> {
    let _: types::Updates = client
        .invoke(
            &functions::ChannelsEditBanned {
                channel: Box::new(channel),
                participant: Box::new(participant),
                banned_rights: Box::new(banned_rights(banned)),
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

pub async fn join_channel(
    client: Arc<Client>,
    channel: types::InputChannel,
) -> Result<(), ClientError> {
    let _: types::MessagesChatInviteJoinResult = client
        .invoke(
            &functions::ChannelsJoinChannel {
                channel: Box::new(channel),
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

pub async fn leave_channel(
    client: Arc<Client>,
    channel: types::InputChannel,
) -> Result<(), ClientError> {
    let _: types::Updates = client
        .invoke(
            &functions::ChannelsLeaveChannel {
                channel: Box::new(channel),
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

pub async fn invite_to_channel(
    client: Arc<Client>,
    channel: types::InputChannel,
    users: Vec<types::InputUser>,
) -> Result<types::MessagesInvitedUsers, ClientError> {
    client
        .invoke(
            &functions::ChannelsInviteToChannel {
                channel: Box::new(channel),
                users,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn edit_admin(
    client: Arc<Client>,
    channel: types::InputChannel,
    user: types::InputUser,
    rights: types::ChatAdminRights,
    rank: Option<String>,
) -> Result<(), ClientError> {
    let _: types::Updates = client
        .invoke(
            &functions::ChannelsEditAdmin {
                channel: Box::new(channel),
                user_id: Box::new(user),
                admin_rights: Box::new(rights),
                rank,
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(())
}

pub async fn export_chat_invite(
    client: Arc<Client>,
    peer: types::InputPeer,
    expire_date: Option<i32>,
    usage_limit: Option<i32>,
    request_needed: bool,
    title: Option<String>,
) -> Result<types::ExportedChatInvite, ClientError> {
    client
        .invoke(
            &functions::MessagesExportChatInvite {
                legacy_revoke_permanent: false,
                request_needed,
                peer: Box::new(peer),
                expire_date,
                usage_limit,
                title,
                subscription_pricing: None,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn check_chat_invite(
    client: Arc<Client>,
    hash: String,
) -> Result<types::ChatInvite, ClientError> {
    client
        .invoke(
            &functions::MessagesCheckChatInvite { hash },
            Duration::from_secs(15),
        )
        .await
}

pub async fn import_chat_invite(
    client: Arc<Client>,
    hash: String,
) -> Result<types::MessagesChatInviteJoinResult, ClientError> {
    client
        .invoke(
            &functions::MessagesImportChatInvite { hash },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_exported_chat_invites(
    client: Arc<Client>,
    peer: types::InputPeer,
    admin: types::InputUser,
    revoked: bool,
    limit: i32,
) -> Result<types::MessagesExportedChatInvites, ClientError> {
    client
        .invoke(
            &functions::MessagesGetExportedChatInvites {
                revoked,
                peer: Box::new(peer),
                admin_id: Box::new(admin),
                offset_date: None,
                offset_link: None,
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn edit_exported_chat_invite(
    client: Arc<Client>,
    peer: types::InputPeer,
    link: String,
    revoked: bool,
    expire_date: Option<i32>,
    usage_limit: Option<i32>,
    request_needed: Option<bool>,
    title: Option<String>,
) -> Result<types::MessagesExportedChatInvite, ClientError> {
    client
        .invoke(
            &functions::MessagesEditExportedChatInvite {
                revoked,
                peer: Box::new(peer),
                link,
                expire_date,
                usage_limit,
                request_needed,
                title,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_exported_chat_invite(
    client: Arc<Client>,
    peer: types::InputPeer,
    link: String,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesDeleteExportedChatInvite {
                peer: Box::new(peer),
                link,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn hide_chat_join_request(
    client: Arc<Client>,
    peer: types::InputPeer,
    user: types::InputUser,
    approved: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesHideChatJoinRequest {
                approved,
                peer: Box::new(peer),
                user_id: Box::new(user),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn create_basic_group(
    client: Arc<Client>,
    title: String,
    users: Vec<types::InputUser>,
    ttl_period: Option<i32>,
) -> Result<types::MessagesInvitedUsers, ClientError> {
    client
        .invoke(
            &functions::MessagesCreateChat {
                users,
                title,
                ttl_period,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn add_chat_user(
    client: Arc<Client>,
    chat_id: i64,
    user: types::InputUser,
    forward_limit: i32,
) -> Result<types::MessagesInvitedUsers, ClientError> {
    client
        .invoke(
            &functions::MessagesAddChatUser {
                chat_id,
                user_id: Box::new(user),
                fwd_limit: forward_limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_chat_user(
    client: Arc<Client>,
    chat_id: i64,
    user: types::InputUser,
    revoke_history: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesDeleteChatUser {
                revoke_history,
                chat_id,
                user_id: Box::new(user),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn migrate_chat(
    client: Arc<Client>,
    chat_id: i64,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesMigrateChat { chat_id },
            Duration::from_secs(20),
        )
        .await
}

fn cache_chats_response(client: &Client, response: &types::MessagesChats) {
    match response {
        types::MessagesChats::MessagesChats(value) => client.cache_chats(&value.chats),
        types::MessagesChats::MessagesChatsSlice(value) => client.cache_chats(&value.chats),
    }
}

pub async fn get_basic_chats(
    client: Arc<Client>,
    chat_ids: Vec<i64>,
) -> Result<types::MessagesChats, ClientError> {
    let response: types::MessagesChats = client
        .invoke(
            &functions::MessagesGetChats { id: chat_ids },
            Duration::from_secs(20),
        )
        .await?;
    cache_chats_response(&client, &response);
    Ok(response)
}

pub async fn get_channels(
    client: Arc<Client>,
    channels: Vec<types::InputChannel>,
) -> Result<types::MessagesChats, ClientError> {
    let response: types::MessagesChats = client
        .invoke(
            &functions::ChannelsGetChannels { id: channels },
            Duration::from_secs(20),
        )
        .await?;
    cache_chats_response(&client, &response);
    Ok(response)
}

pub async fn get_full_basic_chat(
    client: Arc<Client>,
    chat_id: i64,
) -> Result<types::MessagesChatFull, ClientError> {
    client
        .invoke(
            &functions::MessagesGetFullChat { chat_id },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_full_channel(
    client: Arc<Client>,
    channel: types::InputChannel,
) -> Result<types::MessagesChatFull, ClientError> {
    client
        .invoke(
            &functions::ChannelsGetFullChannel {
                channel: Box::new(channel),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_online_count(
    client: Arc<Client>,
    peer: types::InputPeer,
) -> Result<types::ChatOnlines, ClientError> {
    client
        .invoke(
            &functions::MessagesGetOnlines {
                peer: Box::new(peer),
            },
            Duration::from_secs(15),
        )
        .await
}

pub async fn edit_channel_title(
    client: Arc<Client>,
    channel: types::InputChannel,
    title: String,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::ChannelsEditTitle {
                channel: Box::new(channel),
                title,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn update_channel_username(
    client: Arc<Client>,
    channel: types::InputChannel,
    username: String,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::ChannelsUpdateUsername {
                channel: Box::new(channel),
                username,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn create_basic_chat(
    client: Arc<Client>,
    title: String,
    users: Vec<types::InputUser>,
) -> Result<Option<i64>, ClientError> {
    let invited: types::MessagesInvitedUsers = client
        .invoke(
            &functions::MessagesCreateChat {
                users,
                title,
                ttl_period: None,
            },
            Duration::from_secs(20),
        )
        .await?;
    let types::MessagesInvitedUsers::MessagesInvitedUsers(invited) = invited;
    let updates = *invited.updates;
    let chats = match &updates {
        types::Updates::Updates(value) => {
            client.cache_users(&value.users);
            &value.chats
        }
        types::Updates::UpdatesCombined(value) => {
            client.cache_users(&value.users);
            &value.chats
        }
        _ => return Ok(None),
    };
    client.cache_chats(chats);
    Ok(chats.iter().find_map(|chat| match chat {
        types::Chat::Chat(value) => Some(value.id),
        _ => None,
    }))
}

pub async fn approve_chat_join_request(
    client: Arc<Client>,
    peer: types::InputPeer,
    user: types::InputUser,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesHideChatJoinRequest {
                approved: true,
                peer: Box::new(peer),
                user_id: Box::new(user),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn decline_chat_join_request(
    client: Arc<Client>,
    peer: types::InputPeer,
    user: types::InputUser,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesHideChatJoinRequest {
                approved: false,
                peer: Box::new(peer),
                user_id: Box::new(user),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn approve_all_chat_join_requests(
    client: Arc<Client>,
    peer: types::InputPeer,
    link: Option<String>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesHideAllChatJoinRequests {
                approved: true,
                peer: Box::new(peer),
                link,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn decline_all_chat_join_requests(
    client: Arc<Client>,
    peer: types::InputPeer,
    link: Option<String>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::MessagesHideAllChatJoinRequests {
                approved: false,
                peer: Box::new(peer),
                link,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn create_chat_invite_link(
    client: Arc<Client>,
    peer: types::InputPeer,
    expire_date: Option<i32>,
    usage_limit: Option<i32>,
    title: Option<String>,
    request_needed: bool,
) -> Result<types::ExportedChatInvite, ClientError> {
    client
        .invoke(
            &functions::MessagesExportChatInvite {
                legacy_revoke_permanent: false,
                request_needed,
                peer: Box::new(peer),
                expire_date,
                usage_limit,
                title,
                subscription_pricing: None,
            },
            Duration::from_secs(20),
        )
        .await
}

#[allow(clippy::too_many_arguments)]
pub async fn edit_chat_invite_link(
    client: Arc<Client>,
    peer: types::InputPeer,
    link: impl Into<String>,
    expire_date: Option<i32>,
    usage_limit: Option<i32>,
    title: Option<String>,
    request_needed: Option<bool>,
    revoked: bool,
) -> Result<types::MessagesExportedChatInvite, ClientError> {
    client
        .invoke(
            &functions::MessagesEditExportedChatInvite {
                revoked,
                peer: Box::new(peer),
                link: link.into(),
                expire_date,
                usage_limit,
                request_needed,
                title,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_chat_invite_link(
    client: Arc<Client>,
    peer: types::InputPeer,
    link: impl Into<String>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesDeleteExportedChatInvite {
                peer: Box::new(peer),
                link: link.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_chat_invite_link(
    client: Arc<Client>,
    peer: types::InputPeer,
    link: impl Into<String>,
) -> Result<types::MessagesExportedChatInvite, ClientError> {
    client
        .invoke(
            &functions::MessagesGetExportedChatInvite {
                peer: Box::new(peer),
                link: link.into(),
            },
            Duration::from_secs(20),
        )
        .await
}
