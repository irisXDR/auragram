<!--
auragram - High Performance Telegram MTProto API Client Library for Rust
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
-->

<p align="center">
  <a href="https://github.com/irisXDR/auragram"><img src="docs/source/_static/auragram.svg" width="430" alt="auragram"></a><br>
  <b>Telegram MTProto client library for Rust</b><br>
  <a href="https://irisxdr.github.io/auragram/">Documentation</a> &bull;
  <a href="https://github.com/irisXDR/auragram/issues">Issues</a> &bull;
  <a href="https://github.com/irisXDR/auragram/blob/HEAD/LICENSE">License</a>
</p>

## auragram

auragram is an asynchronous Telegram MTProto client for user accounts and bots. It is built on Tokio and takes its API and project organization cues from [PyroBlack](https://github.com/eyMarv/pyroblack). It is not a wrapper for Telegram's HTTP Bot API or an official Telegram SDK.

With an existing compatible PyroBlack session, connect and fetch the profile:

```rust
use auragram::{Client, ClientParams, StoredSession, storage::Storage};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let session = StoredSession::parse(&std::env::var("TELEGRAM_SESSION")?)?;
    let storage = Arc::new(Storage::open(
        std::env::var_os("AURAGRAM_SESSION_DB").ok_or("set AURAGRAM_SESSION_DB to a private .redb path")?,
    )?);
    let client = Client::connect(storage, session, ClientParams::default()).await?;
    let profile = client.me().await?;
    println!("Connected as user {}", auragram::UserInfo::from(&profile).id);
    Ok(())
}
```

For bot-token login, see the [complete bot example](https://github.com/irisXDR/auragram/blob/HEAD/examples/whoami.rs). Treat session exports, `.redb` files, and backups as credentials; auragram does not encrypt them at rest. Use one database file per Telegram account and test/production environment.

### Key features

- Typed clients and helpers for messaging, chats, contacts, bots, and stories.
- Async handlers and composable filters for incoming updates.
- Parallel media transfers, byte-range streaming, and optional memory admission control.
- Raw Telegram TL requests and response types via `auragram::raw`.

### Installing

From crates.io:

```sh
cargo add auragram@1.1.0
cargo add tokio --features macros,rt-multi-thread
```

From a local checkout, use `cargo add auragram --path /path/to/auragram`. auragram requires Rust 1.89 or newer. Session persistence uses pure-Rust redb rather than bundled SQLite. The client, transfer helpers, MTProto runtime, and Telegram TL types are all included in the same crate.

### Resources

- See the [changelog](CHANGELOG.md) for changes and upgrade notes.
- Check out the docs at https://irisXDR.github.io/auragram to learn more about auragram, get started right
  away and discover more in-depth material for building your client applications.
- [Sending messages and media](https://irisxdr.github.io/auragram/start/sending.html), including [sending documents](https://irisxdr.github.io/auragram/api/send-document.html).
- Join the official group at https://t.me/ChiheisenUnion and stay tuned for news, updates and announcements.

auragram does not promise full PyroBlack API parity or exactly-once update delivery. auragram is licensed under [GNU AGPLv3 or later](https://github.com/irisXDR/auragram/blob/HEAD/LICENSE).

---

<p align="center">
  Made with ❤️ by <a href="https://github.com/irisXDR">@irisXDR</a>
</p>
