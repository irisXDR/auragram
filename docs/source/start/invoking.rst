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

Invoking methods
================

Start with ``Client`` and the helpers under ``auragram::methods``, for example ``methods::messages`` or ``methods::chats::channels``. Existing aliases such as ``auragram::messages`` continue to work.

Use ``Client::resolve_peer_ref`` to resolve a username or known peer before passing an ``InputPeer`` to a method. Telegram may require an account-specific access hash; a numeric ID alone does not always resolve.

For operations without a helper, call ``Client::invoke`` with a ``raw::functions`` request, an explicit response type, and a timeout. Raw request and response definitions follow the Telegram TL layer shipped with the crate.
