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

Authentication and sessions
===========================

Bots use ``Client::connect_bot`` or ``Client::connect_bot_cached``. User sessions can use ``Client::connect``, ``PhoneLogin``, or ``QrLogin``. Persistent entry points take ``Arc<storage::Storage>`` as their first argument. Open one private ``.redb`` database per Telegram account and test/production environment:

.. code-block:: rust

   use auragram::{Client, ClientParams, StoredSession, storage::Storage};
   use std::sync::Arc;

   let session = StoredSession::parse(&std::env::var("TELEGRAM_SESSION")?)?;
   let storage = Arc::new(Storage::open("account.redb")?);
   let client = Client::connect(storage.clone(), session, ClientParams::default()).await?;

After a successful login or connect, later restarts can use ``Client::resume(storage, ClientParams::default())``. The cached bot form reuses the sole session in that file; it does not compare or replace sessions based on the bot token.

``StoredSession::parse`` imports compatible modern PyroBlack session strings, and ``StoredSession::export`` writes the same string format for backup or transfer. auragram does not migrate legacy SQLite session databases. Export a session string from the legacy installation, then connect it with a new ``.redb`` file; the old database remains untouched.

.. warning::

   Session exports, database files, and backups contain reusable authorization material. Store them privately. auragram does not encrypt these at rest; do not print or check them into Git.
