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

pub async fn get_dialog_filters(
    client: Arc<Client>,
) -> Result<types::MessagesDialogFilters, ClientError> {
    client
        .invoke(
            &functions::MessagesGetDialogFilters {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_suggested_dialog_filters(
    client: Arc<Client>,
) -> Result<Vec<types::DialogFilterSuggested>, ClientError> {
    client
        .invoke(
            &functions::MessagesGetSuggestedDialogFilters {},
            Duration::from_secs(20),
        )
        .await
}

pub async fn update_dialog_filter(
    client: Arc<Client>,
    id: i32,
    filter: Option<types::DialogFilter>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesUpdateDialogFilter {
                id,
                filter: filter.map(Box::new),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn delete_dialog_filter(client: Arc<Client>, id: i32) -> Result<bool, ClientError> {
    update_dialog_filter(client, id, None).await
}

pub async fn update_dialog_filters_order(
    client: Arc<Client>,
    order: Vec<i32>,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesUpdateDialogFiltersOrder { order },
            Duration::from_secs(20),
        )
        .await
}

pub async fn edit_peer_folders(
    client: Arc<Client>,
    folder_peers: Vec<types::InputFolderPeer>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::FoldersEditPeerFolders { folder_peers },
            Duration::from_secs(20),
        )
        .await
}

pub fn input_folder_peer(peer: types::InputPeer, folder_id: i32) -> types::InputFolderPeer {
    types::InputFolderPeer::InputFolderPeer(types::ctor::InputFolderPeer {
        peer: Box::new(peer),
        folder_id,
    })
}

pub async fn move_peers_to_folder(
    client: Arc<Client>,
    peers: Vec<types::InputPeer>,
    folder_id: i32,
) -> Result<types::Updates, ClientError> {
    edit_peer_folders(
        client,
        peers
            .into_iter()
            .map(|peer| input_folder_peer(peer, folder_id))
            .collect(),
    )
    .await
}

pub async fn archive_chats(
    client: Arc<Client>,
    peers: Vec<types::InputPeer>,
) -> Result<types::Updates, ClientError> {
    move_peers_to_folder(client, peers, 1).await
}

pub async fn unarchive_chats(
    client: Arc<Client>,
    peers: Vec<types::InputPeer>,
) -> Result<types::Updates, ClientError> {
    move_peers_to_folder(client, peers, 0).await
}

pub async fn toggle_dialog_pin(
    client: Arc<Client>,
    peer: types::InputDialogPeer,
    pinned: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesToggleDialogPin {
                pinned,
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn reorder_pinned_dialogs(
    client: Arc<Client>,
    folder_id: i32,
    order: Vec<types::InputDialogPeer>,
    force: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::MessagesReorderPinnedDialogs {
                force,
                folder_id,
                order,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_pinned_dialogs(
    client: Arc<Client>,
    folder_id: i32,
) -> Result<types::MessagesPeerDialogs, ClientError> {
    client
        .invoke(
            &functions::MessagesGetPinnedDialogs { folder_id },
            Duration::from_secs(20),
        )
        .await
}
