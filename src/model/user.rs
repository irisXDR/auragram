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

use crate::tl::generated::types;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserInfo {
    pub id: i64,
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    pub username: Option<String>,
    pub phone: Option<String>,
    pub is_bot: bool,
    pub is_self: bool,
    pub is_contact: bool,
    pub is_verified: bool,
    pub is_premium: bool,
    pub is_deleted: bool,
}

impl From<&types::ctor::User> for UserInfo {
    fn from(value: &types::ctor::User) -> Self {
        Self {
            id: value.id,
            first_name: value.first_name.clone(),
            last_name: value.last_name.clone(),
            username: value.username.clone(),
            phone: value.phone.clone(),
            is_bot: value.bot,
            is_self: value.self_,
            is_contact: value.contact,
            is_verified: value.verified,
            is_premium: value.premium,
            is_deleted: value.deleted,
        }
    }
}

impl From<&types::User> for UserInfo {
    fn from(value: &types::User) -> Self {
        match value {
            types::User::User(value) => Self::from(value),
            types::User::UserEmpty(value) => Self {
                id: value.id,
                first_name: None,
                last_name: None,
                username: None,
                phone: None,
                is_bot: false,
                is_self: false,
                is_contact: false,
                is_verified: false,
                is_premium: false,
                is_deleted: false,
            },
        }
    }
}
