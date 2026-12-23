//  auragram - Telegram MTProto API Client Library for Rust
//  Copyright (C) 2026-present irisXDR <https://github.com/irisXDR>
//
//  This file is part of auragram.
//
//  auragram is free software: you can redistribute it and/or modify
//  it under the terms of the GNU Affero General Public License v3.0 as published
//  by the Free Software Foundation, either version 3 of the License, or
//  (at your option) any later version.
//
//  auragram is distributed in the hope that it will be useful,
//  but WITHOUT ANY WARRANTY; without even the implied warranty of
//  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
//  GNU Affero General Public License v3.0 for more details.
//
//  auragram is inspired from Pyroblack <https://github.com/eymarv/pyroblack>
//
//  You should have received a copy of the GNU Affero General Public License v3.0
//  along with auragram.  If not, see <http://www.gnu.org/licenses/>.

use auragram::{Client, ClientParams, storage::Storage, types};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_id: i32 = std::env::var("TELEGRAM_API_ID")?.parse()?;
    let api_hash = std::env::var("TELEGRAM_API_HASH")?;
    let token = std::env::var("TELEGRAM_BOT_TOKEN")?;
    let session_db = std::env::var_os("AURAGRAM_SESSION_DB")
        .ok_or("set AURAGRAM_SESSION_DB to a private .redb path")?;
    let storage = Arc::new(Storage::open(session_db)?);
    let client = Client::connect_bot_cached(
        storage,
        api_id,
        api_hash,
        token,
        2,
        ClientParams::default(),
    )
    .await?;
    let types::User::User(bot) = client.me().await? else {
        return Err("Telegram returned an empty bot profile".into());
    };
    println!("Connected as Telegram bot {}", bot.id);
    Ok(())
}
