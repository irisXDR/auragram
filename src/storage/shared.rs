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

use super::{
    Backend, Storage, StorageError, StoredSession, StoredSessionValue, UpdateStateValue,
    open_database,
};
use redb::{Database, TableDefinition};
use std::{path::Path, sync::Arc};

pub(super) type AccountKey = (u64, bool, bool);
pub(super) const SHARED_SESSION: TableDefinition<AccountKey, StoredSessionValue> =
    TableDefinition::new("session_v1");
pub(super) const SHARED_UPDATE_STATE: TableDefinition<AccountKey, UpdateStateValue> =
    TableDefinition::new("update_state_v1");
pub(super) const SHARED_PEERS: TableDefinition<(AccountKey, u8, i64), i64> =
    TableDefinition::new("peers_v1");
pub(super) const SHARED_USER_NAMES: TableDefinition<(AccountKey, i64), &str> =
    TableDefinition::new("user_names_v1");
pub(super) const SHARED_PEER_COUNTS: TableDefinition<AccountKey, u64> =
    TableDefinition::new("peer_counts_v1");
const SHARED_PAGE_CACHE_BYTES: usize = 8 * 1024 * 1024;

/// Selects one Telegram account and environment within a shared database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageAccount {
    pub user_id: u64,
    pub is_bot: bool,
    pub test_mode: bool,
}

impl StorageAccount {
    pub(super) fn key(self) -> AccountKey {
        (self.user_id, self.is_bot, self.test_mode)
    }

    pub(super) fn check(self, session: &StoredSession) -> Result<(), StorageError> {
        if self.key() != (session.user_id, session.is_bot, session.test_mode) {
            return Err(StorageError::AccountMismatch);
        }
        Ok(())
    }
}

/// One durable redb database shared by multiple account-scoped storage handles.
///
/// Open the file once per process and create each account handle with [`Self::account`].
/// A database serializes concurrent writes; use separate shared files to shard a busy fleet.
#[derive(Clone)]
pub struct SharedStorage {
    db: Arc<Database>,
}

impl SharedStorage {
    /// Open a shared database with an 8 MiB total page-cache budget.
    /// Use a new file or an existing shared database, not a single-account file.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::open_with_cache_size(path, SHARED_PAGE_CACHE_BYTES)
    }

    /// Open a shared database with an explicit redb cache budget in bytes (not an RSS cap).
    pub fn open_with_cache_size(
        path: impl AsRef<Path>,
        cache_size_bytes: usize,
    ) -> Result<Self, StorageError> {
        let db = open_database(path, cache_size_bytes)?;
        let initialize = match db.begin_read()?.open_table(SHARED_SESSION) {
            Ok(_) => false,
            Err(redb::TableError::TableDoesNotExist(_)) => true,
            Err(error) => return Err(error.into()),
        };
        if initialize {
            let write = db.begin_write()?;
            {
                write.open_table(SHARED_SESSION)?;
                write.open_table(SHARED_UPDATE_STATE)?;
                write.open_table(SHARED_PEERS)?;
                write.open_table(SHARED_USER_NAMES)?;
                write.open_table(SHARED_PEER_COUNTS)?;
            }
            write.commit()?;
        }
        Ok(Self { db: Arc::new(db) })
    }

    /// Get a handle for an account without loading its peers or opening another file.
    /// The selected identity must match the first (and every subsequent) saved session.
    pub fn account(&self, account: StorageAccount) -> Arc<Storage> {
        Arc::new(Storage {
            backend: Backend::Shared {
                db: self.db.clone(),
                account,
            },
        })
    }
}
