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

use crate::{Client, ClientError};
use crate::tl::generated::{functions, types};
use std::sync::Arc;
use std::time::Duration;

pub async fn get_wallet_state(client: Arc<Client>) -> Result<types::WalletState, ClientError> {
    client
        .invoke(&functions::WalletGetState {}, Duration::from_secs(20))
        .await
}

pub async fn get_user_wallet_addresses(
    client: Arc<Client>,
    users: Vec<types::InputUser>,
    addresses: Vec<String>,
    force: bool,
) -> Result<types::WalletUserAddresses, ClientError> {
    client
        .invoke(
            &functions::WalletGetUserAddresses {
                force,
                id: users,
                addresses,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_wallet_transactions(
    client: Arc<Client>,
    offset: impl Into<String>,
    limit: i32,
    inbound: bool,
    outbound: bool,
) -> Result<types::WalletTransactions, ClientError> {
    client
        .invoke(
            &functions::WalletGetTransactions {
                inbound,
                outbound,
                offset: offset.into(),
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_wallet_transactions_by_ids(
    client: Arc<Client>,
    ids: Vec<String>,
) -> Result<types::WalletTransactions, ClientError> {
    client
        .invoke(
            &functions::WalletGetTransactionsByIDs { id: ids },
            Duration::from_secs(20),
        )
        .await
}

pub async fn replace_wallet(
    client: Arc<Client>,
    wallet: types::InputWalletReplacement,
    password: Option<types::InputCheckPasswordSRP>,
) -> Result<types::WalletState, ClientError> {
    client
        .invoke(
            &functions::WalletReplaceWallet {
                wallet: Box::new(wallet),
                password: password.map(Box::new),
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn get_wallet_proof_challenge(
    client: Arc<Client>,
) -> Result<types::WalletProofChallenge, ClientError> {
    client
        .invoke(
            &functions::WalletGetProofChallenge {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_existing_wallet_balance(
    client: Arc<Client>,
) -> Result<types::WalletExistingBalance, ClientError> {
    client
        .invoke(
            &functions::WalletGetExistingWaltBalance {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_wallet_nfts(
    client: Arc<Client>,
    offset: impl Into<String>,
    limit: i32,
) -> Result<types::WalletNftItems, ClientError> {
    client
        .invoke(
            &functions::WalletGetNfts {
                offset: offset.into(),
                limit,
            },
            Duration::from_secs(20),
        )
        .await
}
