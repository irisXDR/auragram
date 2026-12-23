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

//! Telegram API methods grouped by domain.

pub mod account;
pub mod bots;
pub mod business;
pub mod chats;
pub mod convenience;
pub mod ephemeral;
pub mod inline;
pub mod messages;
pub mod payments;
pub mod phone;
pub mod premium;
pub mod quick_replies;
pub mod reactions;
pub mod stickers;
pub mod stories;
pub mod users;
pub mod wallet;

pub use chats::{channels, folders, notifications, stats, topics};
pub use users::{contacts, photos};
