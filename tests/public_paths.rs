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

#[test]
fn grouped_and_legacy_paths_share_types() {
    let _: auragram::filters::UpdateFilter = auragram::dispatcher::UpdateFilter::All;
    let _: Option<auragram::handlers::UpdateContext> = None::<auragram::dispatcher::UpdateContext>;
    let _: Option<auragram::raw::types::Update> = None::<auragram::types::Update>;
    let _: Option<auragram::storage::session_string::StoredSession> = None::<auragram::session_string::StoredSession>;
    let _: Option<auragram::methods::messages::ChatHistory> = None::<auragram::ChatHistory>;
    let _: fn(&auragram::types::Updates) -> Option<i32> = auragram::methods::messages::extract_message_id;
    let _: fn(&auragram::types::Updates) -> Option<i32> = auragram::messages::extract_message_id;
    let _: Option<auragram::mtproto::SessionError> = None::<auragram::mtproto::session::SessionError>;
    let _: auragram::TransferOptions = auragram::transfers::TransferOptions::default();
    let _: Option<auragram::tl::generated::types::Update> = None::<auragram::raw::types::Update>;
}
