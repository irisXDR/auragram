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

Installation
============

auragram requires Rust 1.85 or newer and the system linker already required for Rust on the host platform. Session persistence uses pure-Rust redb rather than bundled SQLite. The auragram crate includes the client, transfer helpers, MTProto runtime, and Telegram TL types.

After the crates.io release:

.. code-block:: bash

   cargo add auragram@1.0.0
   cargo add tokio --features macros,rt-multi-thread

Before publication, use a checkout:

.. code-block:: bash

   cargo add auragram --path /path/to/auragram

Continue to :doc:`quickstart`.
