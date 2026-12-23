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

Updates and filters
===================

Create a ``Dispatcher`` from your ``Arc<Client>``, register a handler with ``on``, and then await ``run``. ``UpdateContext`` exposes the raw update and optional parsed message info. Compose filters with ``And``, ``Or``, and ``Not``, or use ``wait_for`` for a one-shot conversation step.

.. code-block:: rust

   let dispatcher = auragram::Dispatcher::new(client.clone());
   dispatcher.on(auragram::UpdateFilter::NewMessage, |ctx| async move {
       if let Some(message) = ctx.message() {
           println!("new message {}", message.id);
       }
   }).await;
   dispatcher.run().await?;

Live handlers can overlap. Updates are not exactly-once or guaranteed gap-free: design idempotent handlers and reconcile with Telegram when completeness matters.
