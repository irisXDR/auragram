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

``ctx.update`` is an ``Arc<types::Update>`` shared by every handler and
listener that receives the update, so handing a context to many handlers does
not copy the message. Read it through the ``Arc`` as usual; to match on the
variants write ``match &*ctx.update { ... }``, and call ``(*ctx.update).clone()``
if you need an owned update.

Use ``on_in_group`` for PyroBlack-style ordered handling of each update.
Lower group numbers run first; handlers in a group are considered in
registration order. A matching handler returns ``HandlerPropagation::NextGroup``
to skip its remaining group, ``Continue`` to try the next handler in that group,
or ``Stop`` to skip all remaining ordered handlers for that update. Existing
``on`` callbacks still run independently and are unaffected by propagation.

Live handlers can overlap. Checkpoints advance in receive order after every
earlier envelope finishes its handlers, so a crash, cancellation, or recovery
can repeat an uncommitted prefix. Channel PTS cursors are stored separately
for each account and channel. The first observed counted channel update only
establishes its baseline; that update is not marked complete until its
handlers finish. When Telegram reports a channel gap or ``UpdateChannelTooLong``,
auragram performs targeted channel-difference recovery rather than sweeping
every tracked channel at startup. If channel difference retention has expired,
the server snapshot may omit old events; auragram logs a warning, delivers the
available snapshot, and advances only after checked handlers finish.

By default two updates from the same chat can reach handlers out of order,
because their handlers run at the same time. If your handlers depend on the
order of messages in a chat, create the dispatcher with per-chat ordering:

.. code-block:: rust

   let dispatcher = auragram::Dispatcher::with_ordering(
       client.clone(),
       auragram::UpdateOrdering::PerChat,
   );

Handlers for one chat then run one update at a time, in the order the updates
were received, while different chats still run side by side. This applies to
new and edited messages, service messages included, and to channel message
deletions; updates that do not name a single chat are dispatched as before.
The cost is that a slow handler delays later updates of its own chat, and with
them the checkpoint of the envelopes they arrived in. Updates you pass to
``dispatch`` yourself are not ordered.

One-shot listeners are served for a whole batch before any of its handlers
run, so the ordering itself never starves them — but arming order still
applies: a listener can only observe updates of batches delivered after it
was armed. Arm the listener first and then send whatever prompts the reply;
arming inside a handler cannot catch a reply that already arrived in the same
batch as the update that handler is running for.

Delivery remains at-least-once rather than exactly-once, and there is no total
event order across channels or between channel and account updates. If Telegram
reports that the full account difference is too old to replay, auragram stops
with an explicit recovery error rather than skipping history; reset the update
cursor deliberately or reconcile manually. Consecutive gap recovery is also
bounded: if neither account PTS/QTS/sequence nor channel PTS progress is
committed, auragram retries at most five times with delays from 250 ms to 4
seconds. Date-only checkpoint movement does not count as progress, even when
the server keeps returning a newer date. ``run_forever`` resubscribes after
transient failures but stops on this specific ``UpdateRecoveryStalled`` error
rather than starting another unbounded cycle. Keep handler work short where
practical, because long-running handlers delay checkpoint persistence.

Conversations
-------------

Use ``wait_for_message`` to await an incoming message in a chat. If you are
sending a prompt first, register with ``listen_for_message`` before sending it
so a reply can arrive even before the send call returns. Use a sender filter
in a group chat so another participant cannot satisfy the wait.

.. code-block:: rust

   let listener = dispatcher.listen_for_message(chat_id, auragram::UpdateFilter::FromUser(user_id));
   auragram::messages::send_text(client.clone(), peer, "What is your name?").await?;
   let reply = listener.wait(std::time::Duration::from_secs(30)).await?;

The listener observes the first matching update without consuming it or
waiting for regular handlers to finish. Dropping the listener or cancelling
its wait unregisters it. This observes dispatcher delivery, including
recovered updates. It does not guarantee durable delivery or prove the message
was sent in reply to the prompt.
