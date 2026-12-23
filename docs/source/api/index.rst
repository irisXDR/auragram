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

API reference
=============

.. toctree::
   :maxdepth: 2

   sending

The linked Rustdoc is generated from the same checkout as this guide.

- `auragram crate <../rustdoc/auragram/index.html>`_
- `Core client <../rustdoc/auragram/client/index.html>`_
- `Media transfers <../rustdoc/auragram/transfers/index.html>`_
- `Generated Telegram TL <../rustdoc/auragram/tl/generated/index.html>`_
- `MTProto internals <../rustdoc/auragram/mtproto/index.html>`_

Use ``Client``, ``ClientParams``, and ``StoredSession`` to connect. The ``methods`` namespaces group client helpers; ``model`` provides high-level chat, user, and message types; ``raw`` exposes Telegram's generated TL. The ``filters``, ``handlers``, ``parser``, and ``storage`` modules are available from the crate root.
