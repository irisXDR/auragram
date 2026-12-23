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

Sending messages and media
==========================

The examples below take an already connected ``Arc<Client>``. See :doc:`auth` to connect a bot or a user. Use a chat you control when trying the examples.

Choose a destination
--------------------

Resolve a destination with ``client.resolve_peer_ref(...)`` before calling a send method. It accepts an ``@username``, a known numeric chat ID, or ``"me"`` for a user's Saved Messages. Pass an existing ``InputPeer`` directly to a send helper if you already have one. For a numeric ID, Telegram may also require an access hash associated with your account; a chat ID by itself does not always resolve. Bots should use a chat where they already have permission to send, not ``"me"``.

Send text
---------

.. code-block:: rust

   use auragram::{Client, ClientError};
   use std::sync::Arc;

   pub async fn announce(client: Arc<Client>, chat: &str) -> Result<i32, ClientError> {
       let peer = client.resolve_peer_ref(chat).await?;
       client.send_message_to(peer, "Build complete.".into()).await
   }

``Client::send_message_to`` returns a message ID. Use ``messages::send_markdown`` or ``messages::send_html`` for formatted text; those helpers return ``Option<i32>`` because not every response yields an ID.

Send a photo or document
------------------------

Use ``send_photo_to`` for a photo preview. Use :doc:`../api/send-document` to send a file as an attachment instead, such as a PDF, ZIP, or image that you want to preserve as a document.

.. code-block:: rust

   use auragram::{Client, SentDocument, TransferOptions, send_photo_to};
   use std::sync::Arc;

   pub async fn send_chart(
       client: Arc<Client>,
       chat: &str,
   ) -> Result<SentDocument, Box<dyn std::error::Error>> {
       let peer = client.resolve_peer_ref(chat).await?;
       Ok(send_photo_to(
           client,
           "chart.jpg",
           peer,
           "Today's chart".into(),
           TransferOptions::default(),
       )
       .await?)
   }

The media helpers upload a local file and send it in one call. To prepare an upload separately or reuse an existing Telegram document without re-uploading, see :doc:`../api/send-document`. For audio, voice notes, video, stickers, albums, and locations, see :doc:`../api/sending`.
