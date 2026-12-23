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

send_document_to
================

Upload a local file and send it as a Telegram document. This is the usual auragram equivalent of PyroBlack's ``send_document`` for a local path. Bots and users can send documents to chats where they have permission to send files.

`Rust signature <../rustdoc/auragram/transfers/fn.send_document_to.html>`__

.. code-block:: rust

   use auragram::{Client, SentDocument, TransferOptions, send_document_to};
   use std::sync::Arc;

   pub async fn send_report(
       client: Arc<Client>,
       chat: &str,
   ) -> Result<SentDocument, Box<dyn std::error::Error>> {
       let peer = client.resolve_peer_ref(chat).await?;
       let sent = send_document_to(
           client,
           "./report.pdf",
           peer,
           "application/pdf".into(),
           "Monthly report".into(),
           TransferOptions::default(),
       )
       .await?;
       Ok(sent)
   }

Parameters
----------

``client``
   The connected ``Arc<Client>`` used for both upload and sending.
``path``
   A readable local file. The helper uses its basename as the filename displayed in Telegram. It does not accept URLs or PyroBlack file ID strings.
``peer``
   An ``InputPeer`` for the destination. See :doc:`../start/sending` for usernames, IDs, and Saved Messages.
``mime_type``
   The file's MIME type, such as ``application/pdf`` or ``application/octet-stream`` for a generic file. The helper does not guess it from the filename.
``caption``
   Plain caption text. Use ``String::new()`` for no caption. This helper does not parse Markdown or HTML.
``options``
   Use ``TransferOptions::default()`` to start. See :doc:`../topics/transfers` before tuning upload concurrency or part sizes.

Return value and errors
-----------------------

The result is ``Result<SentDocument, TransferError>``. The `SentDocument <../rustdoc/auragram/transfers/struct.SentDocument.html>`__ contains the Telegram document ID, file reference, DC, reported size, and optional message ID. The document ID identifies the media; use ``message_id`` (when present) for editing or deleting the message.

A local file error or a Telegram RPC rejection is returned as a ``TransferError``. If the send times out or the response cannot be interpreted, check the destination before retrying; Telegram may already have accepted the message. See :doc:`../start/errors`.

Upload separately or set a custom filename
------------------------------------------

``upload_file`` returns an ``UploadedFile`` without posting a message. Send it with ``send_uploaded_document_to_with_caption``. The example also downloads the returned document to a different path. Use an unused output path.

.. code-block:: rust

   use auragram::{
       Client, TransferOptions, download_sent_document,
       send_uploaded_document_to_with_caption, upload_file,
   };
   use std::sync::Arc;

   pub async fn send_named_copy(
       client: Arc<Client>,
       chat: &str,
   ) -> Result<(), Box<dyn std::error::Error>> {
       let peer = client.resolve_peer_ref(chat).await?;
       let options = TransferOptions::default();
       let name = "public-report.pdf".to_owned();
       let uploaded = upload_file(
           client.clone(), "./report.pdf", name.clone(), options.clone(),
       ).await?;
       let sent = send_uploaded_document_to_with_caption(
           client.clone(), uploaded, peer, name,
           "application/pdf".into(), "Monthly report".into(),
       ).await?;
       download_sent_document(client, &sent, "./downloaded-report.pdf", options).await?;
       Ok(())
   }

Related methods
---------------

- `send_document <../rustdoc/auragram/transfers/fn.send_document.html>`__ sends a local file to a **user's Saved Messages** with an explicit filename and no caption. Use ``send_document_to`` for other destinations.
- `send_existing_document <../rustdoc/auragram/transfers/fn.send_existing_document.html>`__ sends an existing ``SentDocument`` without re-uploading or adding a caption. Use a valid document reference obtained with the same Telegram account; references can expire.
- `transfers::send_uploaded_document_custom <../rustdoc/auragram/transfers/fn.send_uploaded_document_custom.html>`__ sends an uploaded file with caller-supplied document attributes.
- `messages::send_input_media <../rustdoc/auragram/methods/messages/fn.send_input_media.html>`__ accepts caller-built Telegram ``InputMedia`` and caption entities. Use raw requests for additional controls not exposed by that helper.
