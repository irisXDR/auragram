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

Send methods
============

Coming from PyroBlack? Start with the method name you know and choose the corresponding auragram helper. These are equivalents for the common operation, not drop-in matches for every Python argument. For destination resolution and a first text or photo example, see :doc:`../start/sending`.

.. toctree::
   :maxdepth: 1

   send-document

.. list-table:: PyroBlack to auragram
   :header-rows: 1
   :widths: 24 43 33

   * - PyroBlack
     - auragram
     - What to pass
   * - ``send_message``
     - `Client::send_message_to <../rustdoc/auragram/client/struct.Client.html#method.send_message_to>`__ or `messages::send_text <../rustdoc/auragram/methods/messages/fn.send_text.html>`__
     - An ``InputPeer`` and plain text. Use ``messages::send_markdown`` or ``messages::send_html`` for formatting.
   * - ``send_document``
     - :doc:`send-document`
     - A local path or a separately uploaded file; pass the MIME type explicitly.
   * - ``send_photo``
     - `send_photo_to <../rustdoc/auragram/transfers/fn.send_photo_to.html>`__
     - A local image, destination, and caption.
   * - ``send_video``
     - `send_video_to <../rustdoc/auragram/transfers/fn.send_video_to.html>`__
     - A local video with MIME type, duration in seconds, dimensions, and a streaming flag.
   * - ``send_audio``
     - `send_audio_to <../rustdoc/auragram/transfers/fn.send_audio_to.html>`__
     - A local audio file with MIME type, duration in seconds, and optional title and performer.
   * - ``send_voice``
     - `send_voice_to <../rustdoc/auragram/transfers/fn.send_voice_to.html>`__
     - A local Ogg voice file, duration in seconds, and optional encoded waveform. The helper does not transcode.
   * - ``send_animation``
     - `send_uploaded_animation_to_with_caption <../rustdoc/auragram/transfers/fn.send_uploaded_animation_to_with_caption.html>`__
     - Call ``upload_file`` first. Supply the MIME type, duration, and dimensions.
   * - ``send_video_note``
     - `transfers::send_uploaded_video_note_to <../rustdoc/auragram/transfers/fn.send_uploaded_video_note_to.html>`__
     - Call ``upload_file`` first. Supply the duration and square frame size.
   * - ``send_sticker``
     - `send_uploaded_sticker <../rustdoc/auragram/transfers/fn.send_uploaded_sticker.html>`__
     - Call ``upload_file`` first. Supply sticker dimensions and an emoji.
   * - ``send_media_group``
     - `transfers::send_media_group <../rustdoc/auragram/transfers/fn.send_media_group.html>`__
     - A list of ``MediaGroupItem`` values holding Telegram ``InputMedia`` and optional caption entities. This helper does not upload local paths.
   * - ``send_location`` / ``send_contact`` / ``send_dice``
     - `messages::send_location <../rustdoc/auragram/methods/messages/fn.send_location.html>`__ / `messages::send_contact <../rustdoc/auragram/methods/messages/fn.send_contact.html>`__ / `messages::send_dice <../rustdoc/auragram/methods/messages/fn.send_dice.html>`__
     - The destination plus coordinates, contact details, or a dice emoji, respectively.

Edit or delete a sent message
-----------------------------

Keep the returned message ID if you need to edit or delete the message later. Use `messages::edit_text <../rustdoc/auragram/methods/messages/fn.edit_text.html>`__ for text or `messages::edit_message_caption <../rustdoc/auragram/methods/messages/fn.edit_message_caption.html>`__ for media captions. Use `messages::delete_messages <../rustdoc/auragram/methods/messages/fn.delete_messages.html>`__ for non-channel message IDs and `channels::delete_messages <../rustdoc/auragram/methods/chats/channels/fn.delete_messages.html>`__ for channel or supergroup messages.
