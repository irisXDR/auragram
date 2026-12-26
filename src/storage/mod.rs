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

pub mod session_string;
mod shared;
pub use shared::{SharedStorage, StorageAccount};

use crate::session_string::StoredSession;
use redb::{Database, ReadableTable, ReadableTableMetadata, TableDefinition};
use shared::{
    AccountKey, SHARED_PEER_COUNTS, SHARED_PEERS, SHARED_SESSION, SHARED_UPDATE_STATE,
    SHARED_USER_NAMES,
};
use std::{fs::OpenOptions, path::Path, sync::Arc};
use thiserror::Error;

const PAGE_CACHE_BYTES: usize = 1024 * 1024;
const SESSION: TableDefinition<(), StoredSessionValue> = TableDefinition::new("session_v1");
type StoredSessionValue = (u8, Option<u32>, bool, &'static [u8; 256], u64, bool);
type UpdateStateValue = (i32, i32, i32, i32);
const UPDATE_STATE: TableDefinition<(), UpdateStateValue> = TableDefinition::new("update_state_v1");
const PEERS: TableDefinition<(u8, i64), i64> = TableDefinition::new("peers_v1");
const USER_NAMES: TableDefinition<i64, &str> = TableDefinition::new("user_names_v1");

#[derive(Debug, Error)]
pub enum StorageError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Database(#[from] redb::DatabaseError),
    #[error(transparent)]
    Transaction(#[from] redb::TransactionError),
    #[error(transparent)]
    Table(#[from] redb::TableError),
    #[error(transparent)]
    Storage(#[from] redb::StorageError),
    #[error(transparent)]
    Commit(#[from] redb::CommitError),
    #[error(
        "storage belongs to a different Telegram account; use a separate account storage handle"
    )]
    AccountMismatch,
    #[error("storage does not contain an authorized session")]
    MissingSession,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum PeerKind {
    User = 0,
    Group = 1,
    Channel = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredUpdateState {
    pub pts: i32,
    pub qts: i32,
    pub date: i32,
    pub seq: i32,
}

#[derive(Default)]
struct MemoryState {
    session: Option<StoredSession>,
    update_state: Option<StoredUpdateState>,
    peers: std::collections::HashMap<(u8, i64), (i64, u64)>,
    user_names: std::collections::HashMap<i64, (String, u64)>,
    clock: u64,
}

/// In-memory peer/name caches are LRU-bounded: an account in busy groups
/// otherwise accumulates an entry for every user it ever sees in an update
/// frame, leaking ~2 MB/hour per fleet of ~100 accounts. 4096 entries per
/// map is far above the hot set of any real account; evicted peers simply
/// re-resolve through the bot-legal direct fetch on next use.
const MEMORY_PEER_CAP: usize = 4096;
const MEMORY_NAME_CAP: usize = 4096;

impl MemoryState {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    fn evict_peers_if_needed(&mut self) {
        if self.peers.len() <= MEMORY_PEER_CAP {
            return;
        }
        let target = MEMORY_PEER_CAP * 3 / 4;
        let mut by_age: Vec<((u8, i64), u64)> =
            self.peers.iter().map(|(k, (_, stamp))| (*k, *stamp)).collect();
        by_age.sort_unstable_by_key(|(_, stamp)| *stamp);
        for (key, _) in by_age.into_iter().take(self.peers.len() - target) {
            self.peers.remove(&key);
        }
    }

    fn evict_names_if_needed(&mut self) {
        if self.user_names.len() <= MEMORY_NAME_CAP {
            return;
        }
        let target = MEMORY_NAME_CAP * 3 / 4;
        let mut by_age: Vec<(i64, u64)> =
            self.user_names.iter().map(|(k, (_, stamp))| (*k, *stamp)).collect();
        by_age.sort_unstable_by_key(|(_, stamp)| *stamp);
        for (key, _) in by_age.into_iter().take(self.user_names.len() - target) {
            self.user_names.remove(&key);
        }
    }
}

enum Backend {
    Redb(Database),
    Shared {
        db: Arc<Database>,
        account: StorageAccount,
    },
    /// Plain in-memory maps — redb carries ~1MB of structural overhead per
    /// database (page cache, region allocators) even when empty, which makes
    /// it unusable for ephemeral fleets of hundreds or thousands of clients.
    /// Update state and the peer cache live for the process lifetime only.
    Memory(std::sync::Mutex<MemoryState>),
}

pub struct Storage {
    backend: Backend,
}

fn decode_session(
    (dc_id, api_id, test_mode, auth_key, user_id, is_bot): (
        u8,
        Option<u32>,
        bool,
        &[u8; 256],
        u64,
        bool,
    ),
) -> StoredSession {
    StoredSession {
        dc_id,
        api_id,
        test_mode,
        auth_key: *auth_key,
        user_id,
        is_bot,
    }
}

fn session_value(session: &StoredSession) -> (u8, Option<u32>, bool, &[u8; 256], u64, bool) {
    (
        session.dc_id,
        session.api_id,
        session.test_mode,
        &session.auth_key,
        session.user_id,
        session.is_bot,
    )
}

fn same_account(left: &StoredSession, right: &StoredSession) -> bool {
    left.user_id == right.user_id && left.is_bot == right.is_bot && left.test_mode == right.test_mode
}

fn decode_update_state((pts, qts, date, seq): UpdateStateValue) -> StoredUpdateState {
    StoredUpdateState { pts, qts, date, seq }
}

fn update_state_value(state: StoredUpdateState) -> UpdateStateValue {
    (state.pts, state.qts, state.date, state.seq)
}

fn open_database(
    path: impl AsRef<Path>,
    cache_size_bytes: usize,
) -> Result<Database, StorageError> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    Ok(Database::builder()
        .set_cache_size(cache_size_bytes)
        .create_file(options.open(path)?)?)
}

fn read_redb_session<K: redb::Key + 'static>(
    db: &Database,
    definition: TableDefinition<'_, K, StoredSessionValue>,
    key: K::SelfType<'_>,
) -> Result<Option<StoredSession>, StorageError> {
    let read = db.begin_read()?;
    let table = read.open_table(definition)?;
    Ok(table.get(key)?.map(|value| decode_session(value.value())))
}

fn write_redb_session<K: redb::Key + 'static>(
    db: &Database,
    definition: TableDefinition<'_, K, StoredSessionValue>,
    key: K::SelfType<'_>,
    session: &StoredSession,
) -> Result<(), StorageError> {
    let write = db.begin_write()?;
    {
        let mut table = write.open_table(definition)?;
        if let Some(current) = table.get(&key)?.map(|value| decode_session(value.value())) {
            if !same_account(&current, session) {
                return Err(StorageError::AccountMismatch);
            }
            if current == *session {
                return Ok(());
            }
        }
        table.insert(key, session_value(session))?;
    }
    write.commit()?;
    Ok(())
}

fn read_redb_update_state<K: redb::Key + 'static>(
    db: &Database,
    definition: TableDefinition<'_, K, UpdateStateValue>,
    key: K::SelfType<'_>,
) -> Result<Option<StoredUpdateState>, StorageError> {
    let read = db.begin_read()?;
    let table = read.open_table(definition)?;
    Ok(table
        .get(key)?
        .map(|value| decode_update_state(value.value())))
}

fn write_redb_update_state<K: redb::Key + 'static>(
    db: &Database,
    definition: TableDefinition<'_, K, UpdateStateValue>,
    key: K::SelfType<'_>,
    merge: impl FnOnce(Option<StoredUpdateState>) -> Option<StoredUpdateState>,
) -> Result<(), StorageError> {
    let write = db.begin_write()?;
    {
        let mut table = write.open_table(definition)?;
        let existing = table
            .get(&key)?
            .map(|value| decode_update_state(value.value()));
        let Some(next) = merge(existing) else {
            return Ok(());
        };
        table.insert(key, update_state_value(next))?;
    }
    write.commit()?;
    Ok(())
}

type PeerRecord = (PeerKind, i64, Option<i64>, Option<String>);

fn write_redb_peers<P: redb::Key + 'static, N: redb::Key + 'static>(
    db: &Database,
    peer_definition: TableDefinition<'_, P, i64>,
    name_definition: TableDefinition<'_, N, &str>,
    count_key: Option<AccountKey>,
    peers: Vec<PeerRecord>,
    peer_key: impl Fn(u8, i64) -> P::SelfType<'static>,
    name_key: impl Fn(i64) -> N::SelfType<'static>,
) -> Result<(), StorageError> {
    let write = db.begin_write()?;
    let mut changed = false;
    let mut inserted = 0u64;
    {
        let mut peer_table = write.open_table(peer_definition)?;
        let mut name_table = write.open_table(name_definition)?;
        for (kind, id, access_hash, name) in peers {
            let access_hash = if kind == PeerKind::Group {
                Some(0)
            } else {
                access_hash
            };
            if let Some(access_hash) = access_hash {
                let key = peer_key(kind as u8, id);
                let previous = peer_table.get(&key)?.map(|value| value.value());
                if previous != Some(access_hash) {
                    peer_table.insert(key, access_hash)?;
                    inserted += u64::from(previous.is_none());
                    changed = true;
                }
            }
            if let Some(name) = name {
                let key = name_key(id);
                let unchanged = name_table
                    .get(&key)?
                    .is_some_and(|value| value.value() == name);
                if !unchanged {
                    name_table.insert(key, name.as_str())?;
                    changed = true;
                }
            }
        }
    }
    if let Some(key) = count_key.filter(|_| inserted != 0) {
        let mut counts = write.open_table(SHARED_PEER_COUNTS)?;
        let previous = counts.get(key)?.map_or(0, |value| value.value());
        counts.insert(key, previous + inserted)?;
    }
    if changed {
        write.commit()?;
    }
    Ok(())
}

impl Storage {
    /// Ephemeral storage backed by memory only — for fleets whose sessions
    /// are persisted externally (e.g. a central database) and where per-client
    /// files on disk are pure overhead. Update state and the peer cache live
    /// for the lifetime of the process only.
    pub fn in_memory() -> Result<Self, StorageError> {
        Ok(Self {
            backend: Backend::Memory(std::sync::Mutex::new(MemoryState::default())),
        })
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let db = open_database(path, PAGE_CACHE_BYTES)?;

        let initialize = match db.begin_read() {
            Ok(read) => match read.open_table(SESSION) {
                Ok(_) => false,
                Err(redb::TableError::TableDoesNotExist(_)) => true,
                Err(error) => return Err(error.into()),
            },
            Err(error) => return Err(error.into()),
        };
        if initialize {
            let write = db.begin_write()?;
            {
                let _session = write.open_table(SESSION)?;
                let _update_state = write.open_table(UPDATE_STATE)?;
                let _peers = write.open_table(PEERS)?;
                let _user_names = write.open_table(USER_NAMES)?;
            }
            write.commit()?;
        }
        Ok(Self {
            backend: Backend::Redb(db),
        })
    }

    pub fn load_session(&self) -> Result<Option<StoredSession>, StorageError> {
        match &self.backend {
            Backend::Redb(db) => read_redb_session(db, SESSION, ()),
            Backend::Shared { db, account } => read_redb_session(db, SHARED_SESSION, account.key()),
            Backend::Memory(state) => Ok(state.lock().unwrap().session.clone()),
        }
    }

    pub fn save_session(&self, session: &StoredSession) -> Result<(), StorageError> {
        match &self.backend {
            Backend::Redb(db) => write_redb_session(db, SESSION, (), session),
            Backend::Shared { db, account } => {
                account.check(session)?;
                write_redb_session(db, SHARED_SESSION, account.key(), session)
            }
            Backend::Memory(state) => {
                let mut state = state.lock().unwrap();
                if let Some(current) = state.session.clone() {
                    if !same_account(&current, session) {
                        return Err(StorageError::AccountMismatch);
                    }
                    if current == *session {
                        return Ok(());
                    }
                }
                state.session = Some(session.clone());
                Ok(())
            }
        }
    }

    pub(crate) fn check_account(&self, session: &StoredSession) -> Result<(), StorageError> {
        if let Backend::Shared { account, .. } = &self.backend {
            return account.check(session);
        }
        if let Some(current) = self.load_session()? {
            if !same_account(&current, session) {
                return Err(StorageError::AccountMismatch);
            }
        }
        Ok(())
    }

    pub fn update_state(&self) -> Result<Option<StoredUpdateState>, StorageError> {
        match &self.backend {
            Backend::Redb(db) => read_redb_update_state(db, UPDATE_STATE, ()),
            Backend::Shared { db, account } => {
                read_redb_update_state(db, SHARED_UPDATE_STATE, account.key())
            }
            Backend::Memory(state) => Ok(state.lock().unwrap().update_state),
        }
    }

    pub fn save_update_state(&self, state: StoredUpdateState) -> Result<(), StorageError> {
        self.write_update_state(|existing| {
            if existing.is_some_and(|existing| existing.pts > state.pts) {
                return None;
            }
            let merged = if let Some(existing) = existing {
                StoredUpdateState {
                    pts: state.pts,
                    qts: existing.qts.max(state.qts),
                    date: state.date,
                    seq: state.seq,
                }
            } else {
                state
            };
            (Some(merged) != existing).then_some(merged)
        })
    }

    pub fn advance_update_pts(&self, pts: i32, date: i32) -> Result<(), StorageError> {
        self.write_update_state(|existing| {
            let mut next = existing.unwrap_or(StoredUpdateState {
                pts: 0,
                qts: 0,
                date: 0,
                seq: 0,
            });
            if pts <= next.pts {
                return None;
            }
            next.pts = pts;
            next.date = next.date.max(date);
            Some(next)
        })
    }

    fn write_update_state(
        &self,
        merge: impl FnOnce(Option<StoredUpdateState>) -> Option<StoredUpdateState>,
    ) -> Result<(), StorageError> {
        match &self.backend {
            Backend::Redb(db) => write_redb_update_state(db, UPDATE_STATE, (), merge),
            Backend::Shared { db, account } => {
                write_redb_update_state(db, SHARED_UPDATE_STATE, account.key(), merge)
            }
            Backend::Memory(state) => {
                let mut state = state.lock().unwrap();
                if let Some(next) = merge(state.update_state) {
                    state.update_state = Some(next);
                }
                Ok(())
            }
        }
    }

    pub(crate) fn peer(&self, kind: PeerKind, id: i64) -> Result<Option<i64>, StorageError> {
        match &self.backend {
            Backend::Redb(db) => {
                let read = db.begin_read()?;
                let table = read.open_table(PEERS)?;
                Ok(table.get((kind as u8, id))?.map(|value| value.value()))
            }
            Backend::Shared { db, account } => {
                let read = db.begin_read()?;
                let table = read.open_table(SHARED_PEERS)?;
                Ok(table
                    .get((account.key(), kind as u8, id))?
                    .map(|value| value.value()))
            }
            Backend::Memory(state) => {
                let mut state = state.lock().unwrap();
                let stamp = state.tick();
                if let Some(entry) = state.peers.get_mut(&(kind as u8, id)) {
                    entry.1 = stamp;
                    Ok(Some(entry.0))
                } else {
                    Ok(None)
                }
            }
        }
    }

    pub(crate) fn peer_count(&self) -> Result<usize, StorageError> {
        match &self.backend {
            Backend::Redb(db) => {
                let read = db.begin_read()?;
                let table = read.open_table(PEERS)?;
                Ok(table.len()? as usize)
            }
            Backend::Shared { db, account } => {
                let read = db.begin_read()?;
                let table = read.open_table(SHARED_PEER_COUNTS)?;
                Ok(table
                    .get(account.key())?
                    .map_or(0, |value| value.value() as usize))
            }
            Backend::Memory(state) => Ok(state.lock().unwrap().peers.len()),
        }
    }

    pub(crate) fn user_display_name(&self, user_id: i64) -> Result<Option<String>, StorageError> {
        match &self.backend {
            Backend::Redb(db) => {
                let read = db.begin_read()?;
                let table = read.open_table(USER_NAMES)?;
                Ok(table.get(user_id)?.map(|value| value.value().to_string()))
            }
            Backend::Shared { db, account } => {
                let read = db.begin_read()?;
                let table = read.open_table(SHARED_USER_NAMES)?;
                Ok(table
                    .get((account.key(), user_id))?
                    .map(|value| value.value().to_string()))
            }
            Backend::Memory(state) => {
                let mut state = state.lock().unwrap();
                let stamp = state.tick();
                if let Some(entry) = state.user_names.get_mut(&user_id) {
                    entry.1 = stamp;
                    Ok(Some(entry.0.clone()))
                } else {
                    Ok(None)
                }
            }
        }
    }

    pub(crate) fn save_peers(
        &self,
        peers: impl Iterator<Item = (PeerKind, i64, Option<i64>, Option<String>)>,
    ) -> Result<(), StorageError> {
        let mut peers = peers.peekable();
        if peers.peek().is_none() {
            return Ok(());
        }
        let peers: Vec<_> = peers.collect();
        match &self.backend {
            Backend::Redb(db) => write_redb_peers(
                db,
                PEERS,
                USER_NAMES,
                None,
                peers,
                |kind, id| (kind, id),
                |id| id,
            ),
            Backend::Shared { db, account } => {
                let key = account.key();
                write_redb_peers(
                    db,
                    SHARED_PEERS,
                    SHARED_USER_NAMES,
                    Some(key),
                    peers,
                    |kind, id| (key, kind, id),
                    |id| (key, id),
                )
            }
            Backend::Memory(state) => {
                let mut state = state.lock().unwrap();
                for (kind, id, access_hash, name) in peers {
                    let access_hash = if kind == PeerKind::Group {
                        Some(0)
                    } else {
                        access_hash
                    };
                    let stamp = state.tick();
                    if let Some(access_hash) = access_hash {
                        state.peers.insert((kind as u8, id), (access_hash, stamp));
                    }
                    if let Some(name) = name {
                        state.user_names.insert(id, (name, stamp));
                    }
                }
                state.evict_peers_if_needed();
                state.evict_names_if_needed();
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::{Client, ClientError, ClientParams};
    use std::sync::Arc;

    struct TestDir {
        path: std::path::PathBuf,
    }

    impl TestDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "auragram-redb-test-{}-{:032x}",
                std::process::id(),
                rand::random::<u128>()
            ));
            std::fs::create_dir_all(&path).expect("create test directory");
            Self { path }
        }

        fn db_path(&self) -> std::path::PathBuf {
            self.path.join("session.redb")
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn session(user_id: u64) -> StoredSession {
        StoredSession {
            dc_id: 2,
            api_id: None,
            test_mode: true,
            auth_key: [7; 256],
            user_id,
            is_bot: false,
        }
    }

    #[test]
    fn write_reopen_preserves_session_peers_names_and_state() {
        let dir = TestDir::new();
        {
            let storage = Storage::open(dir.db_path()).unwrap();
            storage.save_session(&session(42)).unwrap();
            storage
                .save_peers(
                    vec![
                        (PeerKind::User, 42, Some(100), Some("Alice".to_string())),
                        (PeerKind::Channel, 42, Some(200), None),
                        (PeerKind::Group, 42, None, None),
                    ]
                    .into_iter(),
                )
                .unwrap();
            storage
                .save_update_state(StoredUpdateState {
                    pts: 10,
                    qts: 7,
                    date: 5,
                    seq: 3,
                })
                .unwrap();
        }
        let storage = Storage::open(dir.db_path()).unwrap();
        let loaded = storage.load_session().unwrap().unwrap();
        assert_eq!(loaded, session(42));
        assert_eq!(loaded.api_id, None);
        assert_eq!(loaded.auth_key, [7; 256]);
        assert_eq!(storage.peer(PeerKind::User, 42).unwrap(), Some(100));
        assert_eq!(storage.peer(PeerKind::Channel, 42).unwrap(), Some(200));
        assert_eq!(storage.peer(PeerKind::Group, 42).unwrap(), Some(0));
        assert_eq!(storage.user_display_name(42).unwrap(), Some("Alice".into()));
        assert_eq!(storage.peer_count().unwrap(), 3);
        assert_eq!(
            storage.update_state().unwrap(),
            Some(StoredUpdateState {
                pts: 10,
                qts: 7,
                date: 5,
                seq: 3,
            })
        );
        drop(storage);
    }

    #[test]
    fn missing_optional_hashes_and_names_do_not_erase_existing_values() {
        let dir = TestDir::new();
        let storage = Storage::open(dir.db_path()).unwrap();
        storage
            .save_peers(
                vec![
                    (PeerKind::User, 42, Some(100), Some("Alice".to_string())),
                    (PeerKind::Channel, 42, Some(200), None),
                ]
                .into_iter(),
            )
            .unwrap();
        storage
            .save_peers(
                vec![
                    (PeerKind::User, 42, None, None),
                    (PeerKind::Channel, 42, None, None),
                ]
                .into_iter(),
            )
            .unwrap();
        assert_eq!(storage.peer(PeerKind::User, 42).unwrap(), Some(100));
        assert_eq!(storage.peer(PeerKind::Channel, 42).unwrap(), Some(200));
        assert_eq!(storage.user_display_name(42).unwrap(), Some("Alice".into()));
    }

    #[test]
    fn same_account_rotation_allowed_and_different_account_refused() {
        let dir = TestDir::new();
        let storage = Storage::open(dir.db_path()).unwrap();
        let original = session(42);
        storage.save_session(&original).unwrap();
        storage
            .save_update_state(StoredUpdateState {
                pts: 10,
                qts: 7,
                date: 5,
                seq: 3,
            })
            .unwrap();
        let rotated = StoredSession {
            dc_id: 4,
            api_id: Some(12345),
            auth_key: [8; 256],
            ..original.clone()
        };
        storage.save_session(&rotated).unwrap();
        assert_eq!(storage.load_session().unwrap(), Some(rotated.clone()));
        let foreign = StoredSession {
            user_id: 43,
            ..original.clone()
        };
        assert!(matches!(
            storage.save_session(&foreign),
            Err(StorageError::AccountMismatch)
        ));
        assert!(matches!(
            storage.check_account(&foreign),
            Err(StorageError::AccountMismatch)
        ));
        assert_eq!(storage.load_session().unwrap(), Some(rotated));
        assert_eq!(
            storage.update_state().unwrap(),
            Some(StoredUpdateState {
                pts: 10,
                qts: 7,
                date: 5,
                seq: 3,
            })
        );
    }

    #[test]
    fn update_state_is_monotonic_and_reopens() {
        let dir = TestDir::new();
        {
            let storage = Storage::open(dir.db_path()).unwrap();
            storage
                .save_update_state(StoredUpdateState {
                    pts: 10,
                    qts: 7,
                    date: 5,
                    seq: 3,
                })
                .unwrap();
            storage
                .save_update_state(StoredUpdateState {
                    pts: 9,
                    qts: 99,
                    date: 9,
                    seq: 9,
                })
                .unwrap();
            assert_eq!(
                storage.update_state().unwrap().unwrap(),
                StoredUpdateState {
                    pts: 10,
                    qts: 7,
                    date: 5,
                    seq: 3,
                }
            );
            storage
                .save_update_state(StoredUpdateState {
                    pts: 11,
                    qts: 4,
                    date: 8,
                    seq: 6,
                })
                .unwrap();
            assert_eq!(
                storage.update_state().unwrap().unwrap(),
                StoredUpdateState {
                    pts: 11,
                    qts: 7,
                    date: 8,
                    seq: 6,
                }
            );
            storage.advance_update_pts(9, 20).unwrap();
            assert_eq!(storage.update_state().unwrap().unwrap().pts, 11);
            storage.advance_update_pts(12, 10).unwrap();
            assert_eq!(
                storage.update_state().unwrap().unwrap(),
                StoredUpdateState {
                    pts: 12,
                    qts: 7,
                    date: 10,
                    seq: 6,
                }
            );
        }
        let storage = Storage::open(dir.db_path()).unwrap();
        assert_eq!(
            storage.update_state().unwrap().unwrap(),
            StoredUpdateState {
                pts: 12,
                qts: 7,
                date: 10,
                seq: 6,
            }
        );
    }

    #[test]
    fn concurrent_high_low_advances_remain_monotonic() {
        let dir = TestDir::new();
        let storage = Arc::new(Storage::open(dir.db_path()).unwrap());
        let low = {
            let storage = storage.clone();
            std::thread::spawn(move || {
                for pts in 1..=50 {
                    storage.advance_update_pts(pts, pts).unwrap();
                }
            })
        };
        let high = {
            let storage = storage.clone();
            std::thread::spawn(move || {
                for pts in 51..=100 {
                    storage.advance_update_pts(pts, pts).unwrap();
                }
            })
        };
        low.join().unwrap();
        high.join().unwrap();
        assert_eq!(storage.update_state().unwrap().unwrap().pts, 100);
    }

    #[test]
    fn invalid_nonempty_file_is_rejected_without_modification() {
        let dir = TestDir::new();
        let path = dir.db_path();
        let original = b"not a redb database".repeat(16);
        std::fs::write(&path, &original).unwrap();
        assert!(Storage::open(&path).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    #[tokio::test]
    async fn resume_without_session_is_missing_before_network() {
        let dir = TestDir::new();
        let storage = Arc::new(Storage::open(dir.db_path()).unwrap());
        let result = Client::resume(storage, ClientParams::default()).await;
        assert!(matches!(
            result,
            Err(ClientError::Storage(StorageError::MissingSession))
        ));
    }

    #[tokio::test]
    async fn connect_mismatched_account_fails_before_network() {
        let dir = TestDir::new();
        let storage = Arc::new(Storage::open(dir.db_path()).unwrap());
        storage.save_session(&session(42)).unwrap();
        let result = Client::connect(storage, session(43), ClientParams::default()).await;
        assert!(matches!(
            result,
            Err(ClientError::Storage(StorageError::AccountMismatch))
        ));
    }

    fn shared_account(user_id: u64, is_bot: bool, test_mode: bool) -> StorageAccount {
        StorageAccount {
            user_id,
            is_bot,
            test_mode,
        }
    }

    #[test]
    fn shared_storage_isolates_account_kinds_and_environments_after_reopen() {
        let dir = TestDir::new();
        let path = dir.db_path();
        let accounts = [
            shared_account(42, false, true),
            shared_account(43, false, true),
            shared_account(42, true, true),
            shared_account(42, false, false),
        ];
        {
            let shared = SharedStorage::open(&path).unwrap();
            for (i, account) in accounts.into_iter().enumerate() {
                let handle = shared.account(account);
                assert_eq!(handle.load_session().unwrap(), None);
                assert_eq!(handle.update_state().unwrap(), None);
                assert_eq!(handle.peer_count().unwrap(), 0);
                assert_eq!(handle.peer(PeerKind::User, 7).unwrap(), None);
                assert_eq!(handle.user_display_name(7).unwrap(), None);
                let expected = StoredSession {
                    is_bot: account.is_bot,
                    test_mode: account.test_mode,
                    ..session(account.user_id)
                };
                handle.save_session(&expected).unwrap();
                handle
                    .save_peers(
                        [
                            (
                                PeerKind::User,
                                7,
                                Some(100 + i as i64),
                                Some(format!("peer {i}")),
                            ),
                            (PeerKind::Group, 7, None, None),
                        ]
                        .into_iter(),
                    )
                    .unwrap();
                handle
                    .save_peers(
                        [
                            (PeerKind::User, 7, None, None),
                            (PeerKind::Group, 7, Some(999), None),
                        ]
                        .into_iter(),
                    )
                    .unwrap();
                handle.advance_update_pts(10 + i as i32, 20).unwrap();
            }
        }
        let shared = SharedStorage::open(&path).unwrap();
        for (i, account) in accounts.into_iter().enumerate() {
            let handle = shared.account(account);
            let expected = StoredSession {
                is_bot: account.is_bot,
                test_mode: account.test_mode,
                ..session(account.user_id)
            };
            assert_eq!(handle.load_session().unwrap(), Some(expected));
            assert_eq!(handle.peer_count().unwrap(), 2);
            assert_eq!(
                handle.peer(PeerKind::User, 7).unwrap(),
                Some(100 + i as i64)
            );
            assert_eq!(handle.peer(PeerKind::Group, 7).unwrap(), Some(0));
            assert_eq!(
                handle.user_display_name(7).unwrap(),
                Some(format!("peer {i}"))
            );
            assert_eq!(handle.update_state().unwrap().unwrap().pts, 10 + i as i32);
        }
    }

    #[test]
    fn shared_slot_rejects_mismatches_before_binding_and_allows_rotation() {
        let dir = TestDir::new();
        let shared = SharedStorage::open(dir.db_path()).unwrap();
        let handle = shared.account(shared_account(42, false, true));
        let valid = session(42);
        for foreign in [
            session(43),
            StoredSession {
                is_bot: true,
                ..valid.clone()
            },
            StoredSession {
                test_mode: false,
                ..valid.clone()
            },
        ] {
            assert!(matches!(
                handle.check_account(&foreign),
                Err(StorageError::AccountMismatch)
            ));
            assert!(matches!(
                handle.save_session(&foreign),
                Err(StorageError::AccountMismatch)
            ));
        }
        assert_eq!(handle.load_session().unwrap(), None);
        handle.save_session(&valid).unwrap();
        let rotated = StoredSession { dc_id: 3, ..valid };
        handle.save_session(&rotated).unwrap();
        assert_eq!(handle.load_session().unwrap(), Some(rotated));
        assert!(matches!(
            handle.save_session(&session(43)),
            Err(StorageError::AccountMismatch)
        ));
    }

    #[test]
    fn shared_and_single_schemas_cannot_open_each_others_files() {
        let single = TestDir::new();
        let path = single.db_path();
        Storage::open(&path)
            .unwrap()
            .save_session(&session(42))
            .unwrap();
        assert!(matches!(
            SharedStorage::open(&path),
            Err(StorageError::Table(
                redb::TableError::TableTypeMismatch { .. }
            ))
        ));
        assert_eq!(
            Storage::open(&path).unwrap().load_session().unwrap(),
            Some(session(42))
        );

        let shared = TestDir::new();
        let path = shared.db_path();
        SharedStorage::open(&path)
            .unwrap()
            .account(shared_account(42, false, true))
            .save_session(&session(42))
            .unwrap();
        assert!(matches!(
            Storage::open(&path),
            Err(StorageError::Table(
                redb::TableError::TableTypeMismatch { .. }
            ))
        ));
        assert_eq!(
            SharedStorage::open(&path)
                .unwrap()
                .account(shared_account(42, false, true))
                .load_session()
                .unwrap(),
            Some(session(42))
        );
    }

    #[test]
    fn concurrent_shared_writes_preserve_checkpoints_and_peer_counts() {
        let dir = TestDir::new();
        let path = dir.db_path();
        let shared = SharedStorage::open_with_cache_size(&path, 2 * 1024 * 1024).unwrap();
        let workers = 8;
        let barrier = std::sync::Barrier::new(workers);
        std::thread::scope(|scope| {
            for worker in 0..workers {
                let handle = shared.account(shared_account(42 + (worker % 2) as u64, false, true));
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    for i in 0..8 {
                        let id = (worker / 2 * 8 + i) as i64;
                        handle.advance_update_pts(id as i32 + 1, 100).unwrap();
                        handle
                            .save_peers(
                                [(PeerKind::User, id, Some((worker % 2) as i64), None)].into_iter(),
                            )
                            .unwrap();
                    }
                    handle.advance_update_pts(1, 0).unwrap();
                    handle
                        .save_peers(
                            [(PeerKind::User, 0, Some((worker % 2) as i64), None)].into_iter(),
                        )
                        .unwrap();
                });
            }
        });
        drop(shared);
        let reopened = SharedStorage::open(&path).unwrap();
        for account in 0..2 {
            let handle = reopened.account(shared_account(42 + account, false, true));
            assert_eq!(handle.peer_count().unwrap(), 32);
            assert_eq!(handle.update_state().unwrap().unwrap().pts, 32);
            for id in 0..32 {
                assert_eq!(
                    handle.peer(PeerKind::User, id).unwrap(),
                    Some(account as i64)
                );
            }
        }
    }
}
