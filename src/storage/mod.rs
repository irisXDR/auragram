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

use crate::session_string::StoredSession;
use redb::{Database, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::{fs::OpenOptions, path::Path};
use thiserror::Error;

const PAGE_CACHE_BYTES: usize = 1024 * 1024;
const SESSION: TableDefinition<(), StoredSessionValue> = TableDefinition::new("session_v1");
type StoredSessionValue = (u8, Option<u32>, bool, &'static [u8; 256], u64, bool);
const UPDATE_STATE: TableDefinition<(), (i32, i32, i32, i32)> =
    TableDefinition::new("update_state_v1");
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
    #[error("storage belongs to a different Telegram account; use a separate database file")]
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
    peers: std::collections::HashMap<(u8, i64), i64>,
    user_names: std::collections::HashMap<i64, String>,
}

enum Backend {
    Redb(Database),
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

fn decode_update_state((pts, qts, date, seq): (i32, i32, i32, i32)) -> StoredUpdateState {
    StoredUpdateState { pts, qts, date, seq }
}

fn update_state_value(state: StoredUpdateState) -> (i32, i32, i32, i32) {
    (state.pts, state.qts, state.date, state.seq)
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
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(path)?;
        let db = Database::builder()
            .set_cache_size(PAGE_CACHE_BYTES)
            .create_file(file)?;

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
            Backend::Redb(db) => {
                let read = db.begin_read()?;
                let table = read.open_table(SESSION)?;
                Ok(table.get(())?.map(|value| decode_session(value.value())))
            }
            Backend::Memory(state) => Ok(state.lock().unwrap().session.clone()),
        }
    }

    pub fn save_session(&self, session: &StoredSession) -> Result<(), StorageError> {
        match &self.backend {
            Backend::Redb(db) => {
                let write = db.begin_write()?;
                {
                    let mut table = write.open_table(SESSION)?;
                    if let Some(current) = table.get(())?.map(|value| decode_session(value.value())) {
                        if !same_account(&current, session) {
                            return Err(StorageError::AccountMismatch);
                        }
                        if current == *session {
                            return Ok(());
                        }
                    }
                    table.insert((), session_value(session))?;
                }
                write.commit()?;
                Ok(())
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
        match &self.backend {
            Backend::Redb(db) => {
                let read = db.begin_read()?;
                let table = read.open_table(SESSION)?;
                if let Some(current) = table.get(())?.map(|value| decode_session(value.value())) {
                    if !same_account(&current, session) {
                        return Err(StorageError::AccountMismatch);
                    }
                }
                Ok(())
            }
            Backend::Memory(state) => {
                if let Some(current) = state.lock().unwrap().session.clone() {
                    if !same_account(&current, session) {
                        return Err(StorageError::AccountMismatch);
                    }
                }
                Ok(())
            }
        }
    }

    pub fn update_state(&self) -> Result<Option<StoredUpdateState>, StorageError> {
        match &self.backend {
            Backend::Redb(db) => {
                let read = db.begin_read()?;
                let table = read.open_table(UPDATE_STATE)?;
                Ok(table.get(())?.map(|value| decode_update_state(value.value())))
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
            Backend::Redb(db) => {
                let write = db.begin_write()?;
                let mut changed = false;
                {
                    let mut table = write.open_table(UPDATE_STATE)?;
                    let existing = table.get(())?.map(|value| decode_update_state(value.value()));
                    if let Some(next) = merge(existing) {
                        table.insert((), update_state_value(next))?;
                        changed = true;
                    }
                }
                if changed {
                    write.commit()?;
                }
                Ok(())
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
            Backend::Memory(state) => Ok(state.lock().unwrap().peers.get(&(kind as u8, id)).copied()),
        }
    }

    pub(crate) fn peer_count(&self) -> Result<usize, StorageError> {
        match &self.backend {
            Backend::Redb(db) => {
                let read = db.begin_read()?;
                let table = read.open_table(PEERS)?;
                Ok(table.len()? as usize)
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
            Backend::Memory(state) => Ok(state.lock().unwrap().user_names.get(&user_id).cloned()),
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
            Backend::Redb(db) => {
                let write = db.begin_write()?;
                let mut changed = false;
                {
                    let mut peer_table = write.open_table(PEERS)?;
                    let mut name_table = write.open_table(USER_NAMES)?;
                    for (kind, id, access_hash, name) in peers {
                        let access_hash = if kind == PeerKind::Group {
                            Some(0)
                        } else {
                            access_hash
                        };
                        if let Some(access_hash) = access_hash {
                            let key = (kind as u8, id);
                            let unchanged = peer_table
                                .get(key)?
                                .is_some_and(|value| value.value() == access_hash);
                            if !unchanged {
                                peer_table.insert(key, access_hash)?;
                                changed = true;
                            }
                        }
                        if let Some(name) = name {
                            let unchanged = name_table
                                .get(id)?
                                .is_some_and(|value| value.value() == name);
                            if !unchanged {
                                name_table.insert(id, name.as_str())?;
                                changed = true;
                            }
                        }
                    }
                }
                if changed {
                    write.commit()?;
                }
                Ok(())
            }
            Backend::Memory(state) => {
                let mut state = state.lock().unwrap();
                for (kind, id, access_hash, name) in peers {
                    let access_hash = if kind == PeerKind::Group {
                        Some(0)
                    } else {
                        access_hash
                    };
                    if let Some(access_hash) = access_hash {
                        state.peers.insert((kind as u8, id), access_hash);
                    }
                    if let Some(name) = name {
                        state.user_names.insert(id, name);
                    }
                }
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
}
