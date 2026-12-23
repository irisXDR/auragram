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

Media transfers
===============

To upload and **send** a file to a chat, start with :doc:`../api/send-document`. For other media types, see :doc:`../api/sending`.

Use ``auragram::transfers`` for upload, download, and range streams. ``TransferOptions`` controls worker count, part and chunk sizes, and timeout. A ``MemoryGate`` can bound in-flight download chunks across streams. Start with the defaults and tune against your process's actual memory use and Telegram limits.

File references are scoped to the account that resolved them. Resolve locations separately for each account in a multi-source download. For channel media, supply ``DocumentRefresh`` on supported paths so an expired file reference can be refreshed without switching media.
