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

Quick start
===========

1. Get an API ID and hash from https://my.telegram.org and a bot token from BotFather.
2. Set ``TELEGRAM_API_ID``, ``TELEGRAM_API_HASH``, ``TELEGRAM_BOT_TOKEN``, and ``AURAGRAM_SESSION_DB``. Point the database path into a private directory and use one file per bot.
3. Run ``cargo run --example whoami`` from a checkout. The program prints the bot ID.

.. literalinclude:: ../../../examples/whoami.rs
   :language: rust
   :start-at: use auragram::

For an existing user session, see :doc:`../start/auth`.
