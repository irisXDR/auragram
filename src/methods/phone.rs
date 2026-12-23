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
use crate::tl::primitives::TlBytes;
use std::sync::Arc;
use std::time::Duration;

pub async fn create_video_chat(
    client: Arc<Client>,
    peer: types::InputPeer,
    random_id: i32,
    title: Option<String>,
    schedule_date: Option<i32>,
    rtmp_stream: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::PhoneCreateGroupCall {
                rtmp_stream,
                peer: Box::new(peer),
                random_id,
                title,
                schedule_date,
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn discard_group_call(
    client: Arc<Client>,
    call: types::InputGroupCall,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::PhoneDiscardGroupCall {
                call: Box::new(call),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_group_call(
    client: Arc<Client>,
    call: types::InputGroupCall,
    limit: i32,
) -> Result<types::PhoneGroupCall, ClientError> {
    client
        .invoke(
            &functions::PhoneGetGroupCall {
                call: Box::new(call),
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_group_participants(
    client: Arc<Client>,
    call: types::InputGroupCall,
    ids: Vec<types::InputPeer>,
    sources: Vec<i32>,
    offset: impl Into<String>,
    limit: i32,
) -> Result<types::PhoneGroupParticipants, ClientError> {
    client
        .invoke(
            &functions::PhoneGetGroupParticipants {
                call: Box::new(call),
                ids,
                sources,
                offset: offset.into(),
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn invite_group_call_participants(
    client: Arc<Client>,
    call: types::InputGroupCall,
    users: Vec<types::InputUser>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::PhoneInviteToGroupCall {
                call: Box::new(call),
                users,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn export_group_call_invite(
    client: Arc<Client>,
    call: types::InputGroupCall,
    can_self_unmute: bool,
) -> Result<types::PhoneExportedGroupCallInvite, ClientError> {
    client
        .invoke(
            &functions::PhoneExportGroupCallInvite {
                can_self_unmute,
                call: Box::new(call),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_group_call_rtmp_url(
    client: Arc<Client>,
    peer: types::InputPeer,
    revoke: bool,
) -> Result<types::PhoneGroupCallStreamRtmpUrl, ClientError> {
    client
        .invoke(
            &functions::PhoneGetGroupCallStreamRtmpUrl {
                live_story: false,
                peer: Box::new(peer),
                revoke,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn toggle_group_call_settings(
    client: Arc<Client>,
    call: types::InputGroupCall,
    reset_invite_hash: bool,
    join_muted: Option<bool>,
    messages_enabled: Option<bool>,
    send_paid_messages_stars: Option<i64>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::PhoneToggleGroupCallSettings {
                reset_invite_hash,
                call: Box::new(call),
                join_muted,
                messages_enabled,
                send_paid_messages_stars,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn discard_call(
    client: Arc<Client>,
    peer: types::InputPhoneCall,
    duration: i32,
    reason: types::PhoneCallDiscardReason,
    connection_id: i64,
    video: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::PhoneDiscardCall {
                video,
                peer: Box::new(peer),
                duration,
                reason: Box::new(reason),
                connection_id,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn set_call_rating(
    client: Arc<Client>,
    peer: types::InputPhoneCall,
    rating: i32,
    comment: impl Into<String>,
    user_initiative: bool,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::PhoneSetCallRating {
                user_initiative,
                peer: Box::new(peer),
                rating,
                comment: comment.into(),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_call_config(client: Arc<Client>) -> Result<types::DataJSON, ClientError> {
    client
        .invoke(&functions::PhoneGetCallConfig {}, Duration::from_secs(20))
        .await
}

pub async fn send_signaling_data(
    client: Arc<Client>,
    peer: types::InputPhoneCall,
    data: Vec<u8>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::PhoneSendSignalingData {
                peer: Box::new(peer),
                data: TlBytes(data),
            },
            Duration::from_secs(20),
        )
        .await
}
