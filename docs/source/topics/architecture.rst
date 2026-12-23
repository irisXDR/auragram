..
   auragram - Telegram MTProto API Client Library for Rust
   Copyright (C) 2026-present irisXDR <https://github.com/irisXDR>

   This file is part of auragram.

   auragram is free software: you can redistribute it and/or modify
   it under the terms of the GNU Affero General Public License v3.0 as published
   by the Free Software Foundation, either version 3 of the License, or
   (at your option) any later version.

   auragram is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU Affero General Public License v3.0 for more details.

   auragram is inspired from Pyroblack <https://github.com/eymarv/pyroblack>

   You should have received a copy of the GNU Affero General Public License v3.0
   along with auragram.  If not, see <http://www.gnu.org/licenses/>.

Repository layout
=================

auragram is released as one crate. The source tree keeps the same domain boundaries:

- ``src/client`` and ``src/methods``: client connection, sign-in, and domain helpers for chats, users, messages, and other Telegram features.
- ``src/filters.rs``, ``src/handlers.rs``, and ``src/dispatcher.rs``: update filtering, handler context, and dispatch.
- ``src/model``, ``src/parser``, and ``src/storage``: high-level data types, message formatting, and session storage. A single-account redb database has a 1 MiB page-cache budget. Fleet deployments can share one redb instance and an 8 MiB default budget across account-scoped handles. These budgets are not RSS caps. Both disk-backed modes avoid in-memory peer maps and preload scans.
- ``src/transfers``: file upload, download, and range streaming.
- ``src/mtproto`` and ``src/tl``: transport, protocol sessions, TL encoding, and generated Telegram types and functions.
- ``schema`` and ``examples/tl-codegen``: upstream schema inputs and the development-only generator.

PyroBlack's domain-oriented modules are the organizational reference, not a promise of identical Python and Rust feature sets. Existing imports such as ``auragram::Client`` and ``auragram::messages`` remain available. Code that depends directly on one of the former component crates should depend on ``auragram`` instead and import from ``auragram::tl``, ``auragram::mtproto``, ``auragram::transfers``, or the crate root.
