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

Frequently asked questions
==========================

Is this the Bot API?
--------------------

No. auragram connects using MTProto; even bot accounts need a Telegram API ID and hash in addition to a bot token.

Can I import a PyroBlack session?
---------------------------------

``StoredSession::parse`` accepts compatible modern PyroBlack/Pyrogram strings, not SQLite database files. Export a session string from the legacy installation and connect it with a new ``.redb`` file; old database files are untouched, while peer caches and update checkpoints are not carried over. Treat an exported string like a password.

Why did I miss an update?
-------------------------

A disconnected or overloaded subscriber can miss updates. See :doc:`../start/updates` for the delivery guarantees and reconciliation guidance.
