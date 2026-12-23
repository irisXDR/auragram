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

pub async fn update_business_work_hours(
    client: Arc<Client>,
    hours: Option<types::BusinessWorkHours>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountUpdateBusinessWorkHours {
                business_work_hours: hours.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn update_business_location(
    client: Arc<Client>,
    address: Option<String>,
    geo_point: Option<types::InputGeoPoint>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountUpdateBusinessLocation {
                geo_point: geo_point.map(Box::new),
                address,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn update_business_greeting_message(
    client: Arc<Client>,
    message: Option<types::InputBusinessGreetingMessage>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountUpdateBusinessGreetingMessage {
                message: message.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn update_business_away_message(
    client: Arc<Client>,
    message: Option<types::InputBusinessAwayMessage>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountUpdateBusinessAwayMessage {
                message: message.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn update_business_intro(
    client: Arc<Client>,
    intro: Option<types::InputBusinessIntro>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountUpdateBusinessIntro {
                intro: intro.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_connected_bots(
    client: Arc<Client>,
) -> Result<types::AccountConnectedBots, ClientError> {
    client
        .invoke(
            &functions::AccountGetConnectedBots {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn create_business_chat_link(
    client: Arc<Client>,
    link: types::InputBusinessChatLink,
) -> Result<types::BusinessChatLink, ClientError> {
    client
        .invoke(
            &functions::AccountCreateBusinessChatLink {
                link: Box::new(link),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn edit_business_chat_link(
    client: Arc<Client>,
    slug: impl Into<String>,
    link: types::InputBusinessChatLink,
) -> Result<types::BusinessChatLink, ClientError> {
    client
        .invoke(
            &functions::AccountEditBusinessChatLink {
                slug: slug.into(),
                link: Box::new(link),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_business_chat_link(
    client: Arc<Client>,
    slug: impl Into<String>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::AccountDeleteBusinessChatLink { slug: slug.into() },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_business_chat_links(
    client: Arc<Client>,
) -> Result<types::AccountBusinessChatLinks, ClientError> {
    client
        .invoke(
            &functions::AccountGetBusinessChatLinks {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn resolve_business_chat_link(
    client: Arc<Client>,
    slug: impl Into<String>,
) -> Result<types::AccountResolvedBusinessChatLinks, ClientError> {
    client
        .invoke(
            &functions::AccountResolveBusinessChatLink { slug: slug.into() },
            Duration::from_secs(20),
        )
        .await
}
