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

pub mod auth;
pub mod crypto;
pub mod msg_id;
pub mod mtproto2;
pub mod reliable;
pub mod service;
pub mod session;
pub mod transport;

pub use auth::{AuthKey, create_auth_key};
pub use crypto::{Ctr256, ige256_decrypt, ige256_encrypt};
pub use mtproto2::{PlainMessage, auth_key_id, pack_serialized, unpack};
pub use reliable::ReliableSession;
pub use session::{Session, SessionError, SessionHandle};
pub use transport::{ProxyConfig, TcpTransport, TransportMode};
