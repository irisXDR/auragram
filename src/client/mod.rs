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

use crate::dc::{production_dc, test_dc};
use crate::session_string::StoredSession;
use crate::storage::{PeerKind, Storage, StorageError, StoredUpdateState};
use crate::mtproto::auth::{AuthKey, create_auth_key, create_auth_key_with_proxy};
use crate::mtproto::mtproto2::auth_key_id;
use crate::mtproto::session::SessionError;
use crate::mtproto::{ProxyConfig, ReliableSession, RetryPolicy, TransportMode};
use crate::tl::generated::{functions, types};
use crate::tl::primitives::TlBytes;
use crate::tl::TlRead;
use crate::transfers::upload_pacer::UploadPacer;
use dashmap::DashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::sync::atomic::AtomicU64;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Mutex;

mod invoke;
mod login;
mod usernames;
pub use login::{PhoneLogin, QrLogin, QrLoginPoll, QrLoginStart};

#[derive(Debug, Error)]
pub enum ClientError {
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error(transparent)]
    Auth(#[from] crate::mtproto::auth::AuthError),
    #[error(transparent)]
    Tl(#[from] crate::tl::TlError),
    #[error(transparent)]
    Password(#[from] crate::password::PasswordError),
    #[error("unknown datacenter {0}")]
    UnknownDc(u8),
    #[error("unknown peer {0}")]
    UnknownPeer(i64),
    #[error("unexpected response type")]
    UnexpectedResponse,
    #[error("invalid argument: {0}")]
    InvalidArgument(&'static str),
    #[error("update recovery required: {0}")]
    UpdateGap(&'static str),
    #[error("update recovery incomplete: {0}")]
    UpdateRecoveryIncomplete(&'static str),
    #[error("update recovery made no checkpoint progress after {attempts} retries: {source}")]
    UpdateRecoveryStalled {
        attempts: u8,
        #[source]
        source: Box<ClientError>,
    },
    #[error("message views recorded, but marking history read failed: {source}")]
    MessageViewsReadFailed {
        #[source]
        source: Box<ClientError>,
    },
    #[error("channel {channel_id} needs update recovery")]
    ChannelUpdateGap { channel_id: i64 },
    #[error("channel {channel_id} update recovery incomplete: {reason}")]
    ChannelRecoveryIncomplete {
        channel_id: i64,
        reason: &'static str,
    },
    #[error("update handler task failed")]
    UpdateHandlerFailed,
    #[error("a dispatcher is already running or recovering for this client")]
    UpdateDispatcherBusy,
    #[error(transparent)]
    Storage(#[from] crate::storage::StorageError),
}

impl ClientError {
    pub fn rpc_error(&self) -> Option<(i32, &str)> {
        match self {
            Self::Session(SessionError::Rpc { code, message }) => Some((*code, message)),
            Self::MessageViewsReadFailed { source } => source.rpc_error(),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ClientParams {
    pub device_model: String,
    pub system_version: String,
    pub app_version: String,
    pub system_lang_code: String,
    pub lang_pack: String,
    pub lang_code: String,
    /// Disable link previews on all messages sent or edited through this
    /// client (pyroblack's `disable_web_page_preview` per-client equivalent).
    pub disable_web_page_preview: bool,
    pub proxy: Option<ProxyConfig>,
}

impl Default for ClientParams {
    fn default() -> Self {
        Self {
            device_model: "auragram".into(),
            system_version: std::env::consts::OS.into(),
            app_version: env!("CARGO_PKG_VERSION").into(),
            system_lang_code: "en".into(),
            lang_pack: String::new(),
            lang_code: "en".into(),
            disable_web_page_preview: false,
            proxy: None,
        }
    }
}

async fn reliable_connect(
    host: &str,
    port: u16,
    key: AuthKey,
    proxy: Option<&ProxyConfig>,
) -> Result<Arc<ReliableSession>, SessionError> {
    if let Some(proxy) = proxy {
        ReliableSession::connect_with_proxy(host, port, key, TransportMode::Abridged, proxy.clone())
            .await
    } else {
        ReliableSession::connect(host, port, key, TransportMode::Abridged).await
    }
}

async fn new_auth_key(
    host: &str,
    port: u16,
    proxy: Option<&ProxyConfig>,
) -> Result<AuthKey, crate::mtproto::auth::AuthError> {
    if let Some(proxy) = proxy {
        create_auth_key_with_proxy(host, port, TransportMode::Abridged, proxy).await
    } else {
        create_auth_key(host, port, TransportMode::Abridged).await
    }
}

fn unix_time() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
struct ConfiguredEndpoint {
    id: i32,
    ip_address: String,
    port: u16,
    media_only: bool,
    cdn: bool,
}

pub struct Client {
    stored: StoredSession,
    params: ClientParams,
    primary: Arc<ReliableSession>,
    media_sessions: DashMap<i32, Arc<ReliableSession>>,
    media_pools: DashMap<i32, Vec<Arc<ReliableSession>>>,
    media_pool_keys: DashMap<i32, AuthKey>,
    media_pool_activity: DashMap<i32, std::time::Instant>,
    cdn_auth_keys: DashMap<i32, AuthKey>,
    media_pool_lock: Mutex<()>,
    pub(crate) update_dispatch_lock: Mutex<()>,
    configured_endpoints: StdMutex<Vec<ConfiguredEndpoint>>,
    flood_wait_until: DashMap<String, i64>,
    pub(crate) bot_upload_pacer: Option<UploadPacer>,
    rpc_flood_wait_seconds: AtomicU64,
    phone_lookup_until: Mutex<Option<tokio::time::Instant>>,
    usernames: usernames::UsernameCache,
    // Username answers are correct only for minutes at a time — a name can
    // change hands at any moment — so serving them from memory is opt-in.
    username_cache_enabled: std::sync::atomic::AtomicBool,
    // Access hashes in front of storage: they are immutable for a given
    // account/peer pair, so a hit never goes stale. redb read transactions
    // are cheap but not free, and input_peer can open three per lookup.
    access_hashes: dashmap::DashMap<(u8, i64), i64>,
    storage: Arc<Storage>,
}

/// Bound on cached access hashes per client. Eviction is wholesale rather
/// than per-entry; the hot set of any real application is far smaller.
const ACCESS_HASH_CACHE_CAP: usize = 8192;

/// Insert an access hash only while the entry is vacant and return whatever
/// the entry holds afterwards. The shard lock makes the check-and-insert
/// atomic, so a concurrent refresh can never be overwritten by an older
/// value a slow lookup read from storage.
fn fill_access_hash_if_vacant(
    cache: &dashmap::DashMap<(u8, i64), i64>,
    key: (u8, i64),
    access_hash: i64,
) -> i64 {
    *cache.entry(key).or_insert(access_hash)
}


/// Expand Telegram's compact private/group message envelopes into the full
/// message update shape consumed by dispatchers. Compact updates do not carry
/// peer access hashes, so this normalization cannot populate peer caches.
pub(crate) fn expand_short_update(envelope: types::Updates, self_id: i64) -> Option<types::Update> {
    let (value, peer_id) = match envelope {
        types::Updates::UpdateShortMessage(value) => {
            let peer = types::ctor::PeerUser {
                user_id: value.user_id,
            }
            .into();
            (
                types::ctor::UpdateShortChatMessage {
                    out: value.out,
                    mentioned: value.mentioned,
                    media_unread: value.media_unread,
                    silent: value.silent,
                    id: value.id,
                    from_id: if value.out { self_id } else { value.user_id },
                    chat_id: 0,
                    message: value.message,
                    pts: value.pts,
                    pts_count: value.pts_count,
                    date: value.date,
                    fwd_from: value.fwd_from,
                    via_bot_id: value.via_bot_id,
                    reply_to: value.reply_to,
                    entities: value.entities,
                    ttl_period: value.ttl_period,
                },
                peer,
            )
        }
        types::Updates::UpdateShortChatMessage(value) => {
            let peer = types::ctor::PeerChat {
                chat_id: value.chat_id,
            }
            .into();
            (value, peer)
        }
        _ => return None,
    };
    let message = types::ctor::Message {
        out: value.out,
        mentioned: value.mentioned,
        media_unread: value.media_unread,
        silent: value.silent,
        id: value.id,
        from_id: (value.from_id != 0).then(|| {
            Box::new(
                types::ctor::PeerUser {
                    user_id: value.from_id,
                }
                .into(),
            )
        }),
        peer_id: Box::new(peer_id),
        fwd_from: value.fwd_from,
        via_bot_id: value.via_bot_id,
        reply_to: value.reply_to,
        date: value.date,
        message: value.message,
        entities: value.entities,
        ttl_period: value.ttl_period,
        post: false,
        from_scheduled: false,
        legacy: false,
        edit_hide: false,
        pinned: false,
        noforwards: false,
        invert_media: false,
        offline: false,
        video_processing_pending: false,
        paid_suggested_post_stars: false,
        paid_suggested_post_ton: false,
        from_boosts_applied: None,
        from_rank: None,
        saved_peer_id: None,
        via_business_bot_id: None,
        guestchat_via_from: None,
        media: None,
        reply_markup: None,
        views: None,
        forwards: None,
        replies: None,
        edit_date: None,
        post_author: None,
        grouped_id: None,
        reactions: None,
        restriction_reason: None,
        quick_reply_shortcut_id: None,
        effect: None,
        factcheck: None,
        report_delivery_until_date: None,
        paid_message_stars: None,
        suggested_post: None,
        schedule_repeat_period: None,
        summary_from_language: None,
        rich_message: None,
    };
    Some(
        types::ctor::UpdateNewMessage {
            message: Box::new(message.into()),
            pts: value.pts,
            pts_count: value.pts_count,
        }
        .into(),
    )
}

impl Client {
    fn with_primary(
        storage: Arc<Storage>,
        stored: StoredSession,
        params: ClientParams,
        primary: Arc<ReliableSession>,
    ) -> Self {
        Self {
            bot_upload_pacer: stored.is_bot.then(UploadPacer::default),
            stored,
            params,
            primary,
            media_sessions: DashMap::new(),
            media_pools: DashMap::new(),
            media_pool_keys: DashMap::new(),
            media_pool_activity: DashMap::new(),
            cdn_auth_keys: DashMap::new(),
            media_pool_lock: Mutex::new(()),
            update_dispatch_lock: Mutex::new(()),
            configured_endpoints: StdMutex::new(Vec::new()),
            flood_wait_until: DashMap::new(),
            rpc_flood_wait_seconds: AtomicU64::new(10),
            phone_lookup_until: Mutex::new(None),
            usernames: usernames::UsernameCache::default(),
            username_cache_enabled: std::sync::atomic::AtomicBool::new(false),
            access_hashes: dashmap::DashMap::new(),
            storage,
        }
    }

    pub async fn connect(
        storage: Arc<Storage>,
        stored: StoredSession,
        params: ClientParams,
    ) -> Result<Arc<Self>, ClientError> {
        storage.check_account(&stored)?;
        let endpoint = if stored.test_mode {
            test_dc(stored.dc_id)
        } else {
            production_dc(stored.dc_id, false)
        }
        .ok_or(ClientError::UnknownDc(stored.dc_id))?;
        let key = AuthKey {
            key: stored.auth_key,
            key_id: auth_key_id(&stored.auth_key),
            server_salt: 0,
            server_time: 0,
        };
        let primary = reliable_connect(endpoint.0, endpoint.1, key, params.proxy.as_ref()).await?;
        let client = Arc::new(Self::with_primary(storage, stored, params, primary));
        client.start_default_media_pool_reaper();
        client.initialize_session(&client.primary).await?;
        client.storage.save_session(client.stored())?;
        Ok(client)
    }

    pub async fn resume(
        storage: Arc<Storage>,
        params: ClientParams,
    ) -> Result<Arc<Self>, ClientError> {
        let stored = storage.load_session()?.ok_or(StorageError::MissingSession)?;
        Self::connect(storage, stored, params).await
    }

    /// Log in a bot token on a freshly created permanent auth key.
    pub async fn connect_bot(
        storage: Arc<Storage>,
        api_id: i32,
        api_hash: String,
        bot_token: String,
        dc_id: u8,
        params: ClientParams,
    ) -> Result<Arc<Self>, ClientError> {
        let mut dc_id = dc_id;
        for _ in 0..5 {
            match Self::connect_bot_once(
                storage.clone(),
                api_id,
                api_hash.clone(),
                bot_token.clone(),
                dc_id,
                params.clone(),
            )
            .await
            {
                Ok(client) => return Ok(client),
                Err(ClientError::Session(SessionError::Rpc { code: 303, message })) => {
                    if let Some(next_dc) = message
                        .strip_prefix("USER_MIGRATE_")
                        .and_then(|value| value.parse::<u8>().ok())
                    {
                        dc_id = next_dc;
                        continue;
                    }
                    return Err(ClientError::Session(SessionError::Rpc {
                        code: 303,
                        message,
                    }));
                }
                Err(err) => return Err(err),
            }
        }
        Err(ClientError::UnexpectedResponse)
    }

    /// Load the sole bot authorization bound to this account storage handle,
    /// or perform the bot authorization flow once. Use a distinct handle for
    /// each account and test/production environment.
    pub async fn connect_bot_cached(
        storage: Arc<Storage>,
        api_id: i32,
        api_hash: String,
        bot_token: String,
        dc_id: u8,
        params: ClientParams,
    ) -> Result<Arc<Self>, ClientError> {
        if let Some(stored) = storage.load_session()? {
            if !stored.is_bot {
                return Err(StorageError::AccountMismatch.into());
            }
            match Self::connect(storage.clone(), stored, params.clone()).await {
                Ok(client) => return Ok(client),
                Err(ClientError::Storage(error)) => return Err(error.into()),
                Err(_) => {
                    // Fall through to a fresh authorization: Telegram may have
                    // invalidated the stored key or migrated the account.
                }
            }
        }
        Self::connect_bot(storage, api_id, api_hash, bot_token, dc_id, params).await
    }

    async fn connect_bot_once(
        storage: Arc<Storage>,
        api_id: i32,
        api_hash: String,
        bot_token: String,
        dc_id: u8,
        params: ClientParams,
    ) -> Result<Arc<Self>, ClientError> {
        let endpoint = production_dc(dc_id, false).ok_or(ClientError::UnknownDc(dc_id))?;
        let key = new_auth_key(endpoint.0, endpoint.1, params.proxy.as_ref()).await?;
        let stored_key = key.key;
        let session = reliable_connect(endpoint.0, endpoint.1, key, params.proxy.as_ref()).await?;

        let bootstrap = StoredSession {
            dc_id,
            api_id: Some(api_id as u32),
            test_mode: false,
            auth_key: stored_key,
            user_id: 0,
            is_bot: true,
        };
        let client = Arc::new(Self::with_primary(storage.clone(), bootstrap, params, session));
        client.start_default_media_pool_reaper();
        client.initialize_session(&client.primary).await?;

        let authorization: types::AuthAuthorization = client
            .primary
            .invoke(
                &functions::AuthImportBotAuthorization {
                    flags: 0,
                    api_id,
                    api_hash,
                    bot_auth_token: bot_token,
                },
                Duration::from_secs(15),
            )
            .await?;
        let user_id = match authorization {
            types::AuthAuthorization::AuthAuthorization(value) => match *value.user {
                types::User::User(user) => user.id as u64,
                types::User::UserEmpty(_) => return Err(ClientError::UnexpectedResponse),
            },
            types::AuthAuthorization::AuthAuthorizationSignUpRequired(_) => {
                return Err(ClientError::UnexpectedResponse);
            }
        };

        let stored = StoredSession {
            user_id,
            ..client.stored.clone()
        };
        let client = Arc::new(Self::with_primary(
            storage,
            stored,
            client.params.clone(),
            client.primary.clone(),
        ));
        client.start_default_media_pool_reaper();
        client.initialize_session(&client.primary).await?;
        client.storage.save_session(client.stored())?;
        Ok(client)
    }

    pub fn params(&self) -> &ClientParams {
        &self.params
    }

    pub fn stored(&self) -> &StoredSession {
        &self.stored
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    pub(crate) fn storage_arc(&self) -> Arc<Storage> {
        Arc::clone(&self.storage)
    }

    pub fn load_stored_update_state(&self) -> Result<Option<StoredUpdateState>, StorageError> {
        self.storage.update_state()
    }

    pub fn save_stored_update_state(&self, state: StoredUpdateState) -> Result<(), StorageError> {
        self.storage.save_update_state(state)
    }

    pub(crate) fn channel_update_pts(&self, channel_id: i64) -> Result<Option<i32>, StorageError> {
        self.storage.channel_update_pts(channel_id)
    }

    pub(crate) fn advance_channel_update_pts(
        &self,
        channel_id: i64,
        pts: i32,
    ) -> Result<(), StorageError> {
        self.storage.advance_channel_update_pts(channel_id, pts)
    }

    pub fn primary(&self) -> Arc<ReliableSession> {
        self.primary.clone()
    }

    pub async fn export_authorization(&self, dc_id: i32) -> Result<(i64, Vec<u8>), ClientError> {
        let response: types::AuthExportedAuthorization = self
            .invoke(
                &functions::AuthExportAuthorization { dc_id },
                Duration::from_secs(15),
            )
            .await?;
        match response {
            types::AuthExportedAuthorization::AuthExportedAuthorization(value) => {
                Ok((value.id, value.bytes.0))
            }
        }
    }

    /// Return an authorized session for a foreign datacenter. The foreign key
    /// is created with DH and then bound to this account using
    /// auth.exportAuthorization/importAuthorization, matching Pyroblack's
    /// media-session semantics.
    pub async fn media_session(&self, dc_id: i32) -> Result<Arc<ReliableSession>, ClientError> {
        if dc_id == self.stored.dc_id as i32 {
            return Ok(self.primary.clone());
        }
        if let Some(existing) = self.media_sessions.get(&dc_id) {
            return Ok(existing.clone());
        }

        let endpoint =
            production_dc(dc_id as u8, true).ok_or(ClientError::UnknownDc(dc_id as u8))?;
        let key = new_auth_key(endpoint.0, endpoint.1, self.params.proxy.as_ref()).await?;
        let session =
            reliable_connect(endpoint.0, endpoint.1, key, self.params.proxy.as_ref()).await?;
        self.initialize_session(&session).await?;

        let (id, bytes) = self.export_authorization(dc_id).await?;
        let imported: types::AuthAuthorization = session
            .invoke(
                &functions::AuthImportAuthorization {
                    id,
                    bytes: TlBytes(bytes),
                },
                Duration::from_secs(15),
            )
            .await?;
        match imported {
            types::AuthAuthorization::AuthAuthorization(_) => {}
            types::AuthAuthorization::AuthAuthorizationSignUpRequired(_) => {
                return Err(ClientError::UnexpectedResponse);
            }
        }

        self.media_sessions.insert(dc_id, session.clone());
        Ok(session)
    }

    fn configured_endpoint(&self, dc_id: i32, media: bool) -> Option<(String, u16)> {
        let endpoints = self.configured_endpoints.lock().ok()?;
        let mut matches = endpoints
            .iter()
            .filter(|option| option.id == dc_id && !option.cdn)
            .filter(|option| media || !option.media_only)
            .collect::<Vec<_>>();
        if media {
            matches.sort_by_key(|option| !option.media_only);
        }
        matches
            .first()
            .map(|option| (option.ip_address.clone(), option.port))
    }

    fn configured_cdn_endpoint(&self, dc_id: i32) -> Option<(String, u16)> {
        let endpoints = self.configured_endpoints.lock().ok()?;
        endpoints
            .iter()
            .find(|option| option.id == dc_id && option.cdn)
            .map(|option| (option.ip_address.clone(), option.port))
    }

    async fn cdn_auth_key(&self, dc_id: i32) -> Result<AuthKey, ClientError> {
        if let Some(key) = self.cdn_auth_keys.get(&dc_id) {
            return Ok(key.clone());
        }
        // CDN auth keys are created through the regular endpoint for the
        // numeric DC, mirroring Pyroblack. CDN edges are then used only for
        // file traffic; some edge frontends do not answer plaintext DH.
        let configured = self.configured_endpoint(dc_id, false);
        let fallback = production_dc(dc_id as u8, false);
        let (host, port) = match (configured, fallback) {
            (Some((host, port)), _) => (host, port),
            (None, Some((host, port))) => (host.to_string(), port),
            (None, None) => return Err(ClientError::UnknownDc(dc_id as u8)),
        };
        let key = new_auth_key(&host, port, self.params.proxy.as_ref()).await?;
        self.cdn_auth_keys.insert(dc_id, key.clone());
        Ok(key)
    }

    /// Create one initialized CDN session. Callers performing parallel CDN
    /// downloads keep one session per worker lane; the expensive CDN auth key
    /// itself is cached and shared by the client.
    pub async fn create_cdn_session(
        &self,
        dc_id: i32,
    ) -> Result<Arc<ReliableSession>, ClientError> {
        let key = self.cdn_auth_key(dc_id).await?;
        let configured = self.configured_cdn_endpoint(dc_id);
        let fallback = production_dc(dc_id as u8, false);
        let (host, port) = match (configured, fallback) {
            (Some((host, port)), _) => (host, port),
            (None, Some((host, port))) => (host.to_string(), port),
            (None, None) => return Err(ClientError::UnknownDc(dc_id as u8)),
        };
        // CDN sessions intentionally skip invokeWithLayer/initConnection,
        // matching Pyroblack: CDN edges serve upload.getCdnFile but need not
        // expose the normal API initialization surface.
        Ok(reliable_connect(&host, port, key, self.params.proxy.as_ref()).await?)
    }

    pub fn input_channel(&self, channel_id: i64) -> Option<types::InputChannel> {
        let channel_id = if channel_id < -1_000_000_000_000 {
            -(channel_id + 1_000_000_000_000)
        } else {
            channel_id
        };
        match self.input_peer_of_kind(PeerKind::Channel, channel_id)? {
            types::InputPeer::InputPeerChannel(value) => Some(types::InputChannel::InputChannel(
                types::ctor::InputChannel {
                    channel_id: value.channel_id,
                    access_hash: value.access_hash,
                },
            )),
            _ => None,
        }
    }

    /// Fetch the first dialog page and persist all user/channel access hashes it
    /// carries. This is the bootstrap used before resolving numeric peer ids.
    pub async fn refresh_dialog_peers(&self, limit: i32) -> Result<usize, ClientError> {
        let response: types::MessagesDialogs = self
            .invoke(
                &functions::MessagesGetDialogs {
                    exclude_pinned: true,
                    folder_id: None,
                    offset_date: 0,
                    offset_id: 0,
                    offset_peer: Box::new(types::InputPeer::InputPeerEmpty(
                        types::ctor::InputPeerEmpty {},
                    )),
                    limit,
                    hash: 0,
                },
                Duration::from_secs(20),
            )
            .await?;
        let (chats, users) = match response {
            types::MessagesDialogs::MessagesDialogs(value) => (value.chats, value.users),
            types::MessagesDialogs::MessagesDialogsSlice(value) => (value.chats, value.users),
            types::MessagesDialogs::MessagesDialogsNotModified(_) => (Vec::new(), Vec::new()),
        };
        Self::persist_chats(&self.storage, &chats)?;
        Self::persist_users(&self.storage, &users)?;
        Ok(self.storage.peer_count()?)
    }

    fn persist_users(storage: &Storage, users: &[types::User]) -> Result<(), StorageError> {
        for chunk in users.chunks(128) {
            storage.save_peers(chunk.iter().filter_map(|user| {
                let types::User::User(value) = user else {
                    return None;
                };
                // A min user can carry a context-bound hash and a partial name.
                if value.min {
                    return None;
                }
                let first = value.first_name.clone().unwrap_or_default();
                let last = value.last_name.clone().unwrap_or_default();
                let display_name = if first.is_empty() {
                    last
                } else if last.is_empty() {
                    first
                } else {
                    format!("{first} {last}")
                };
                let display_name = (!display_name.trim().is_empty()).then_some(display_name);
                let access_hash = value.access_hash;
                if access_hash.is_none() && display_name.is_none() {
                    None
                } else {
                    Some((PeerKind::User, value.id, access_hash, display_name))
                }
            }))?;
        }
        Ok(())
    }

    fn persist_chats(storage: &Storage, chats: &[types::Chat]) -> Result<(), StorageError> {
        for chunk in chats.chunks(128) {
            storage.save_peers(chunk.iter().filter_map(|chat| match chat {
                types::Chat::Channel(value) if !value.min => value
                    .access_hash
                    .map(|access_hash| (PeerKind::Channel, value.id, Some(access_hash), None)),
                types::Chat::ChannelForbidden(value) => Some((
                    PeerKind::Channel,
                    value.id,
                    Some(value.access_hash),
                    None,
                )),
                types::Chat::Chat(value) => Some((PeerKind::Group, value.id, Some(0), None)),
                types::Chat::ChatForbidden(value) => {
                    Some((PeerKind::Group, value.id, Some(0), None))
                }
                _ => None,
            }))?;
        }
        Ok(())
    }

    /// Record a verified access hash in the in-memory cache, applying the
    /// same filtering as storage: a `min` object can carry a context-bound
    /// hash and must never overwrite a verified one. The cache never evicts:
    /// eviction can remove a fresh entry in the exact window a slow lookup
    /// fills, which no insertion ordering can repair. At capacity new fills
    /// are simply skipped — a lookup miss costs one redb read, so the cache
    /// degrades instead of ever serving a stale hash.
    fn note_access_hash(&self, kind: PeerKind, id: i64, access_hash: i64) {
        let key = (kind as u8, id);
        // At capacity only new keys are skipped; a refresh of an entry
        // already held must still overwrite it, or the fresher storage value
        // would be masked by the cache it was meant to repair.
        if self.access_hashes.len() >= ACCESS_HASH_CACHE_CAP && !self.access_hashes.contains_key(&key)
        {
            return;
        }
        self.access_hashes.insert(key, access_hash);
    }

    /// Cache access hashes learned from dialogs, updates and message responses.
    /// Persistence is best effort so an already successful Telegram operation is
    /// never reported as failed because of a local cache error.
    /// Partial (`min`) users do not enter the general-purpose peer cache.
    pub fn cache_users(&self, users: &[types::User]) {
        if let Err(error) = Self::persist_users(&self.storage, users) {
            tracing::warn!(%error, "could not persist users");
        }
        let now = std::time::Instant::now();
        for user in users {
            // A partial user does not reliably carry its username.
            if let types::User::User(value) = user {
                if !value.min {
                    if let Some(access_hash) = value.access_hash {
                        self.note_access_hash(PeerKind::User, value.id, access_hash);
                    }
                    self.usernames
                        .observe(PeerKind::User, value.id, value.username.as_deref(), now);
                }
            }
        }
    }

    /// Answer a username from peers seen in the last few minutes, if the
    /// peer's access hash is also known. Returns `None` when the name has to
    /// be resolved through Telegram.
    pub(crate) fn recent_username_peer(&self, username: &str) -> Option<types::InputPeer> {
        if !self
            .username_cache_enabled
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return None;
        }
        let (kind, id) = self
            .usernames
            .lookup(username, std::time::Instant::now())?;
        self.input_peer_of_kind(kind, id)
    }

    /// Opt in or out of answering username lookups from short-lived memory.
    ///
    /// Off by default: a username can change hands at any time, and a cache
    /// hit skips the server entirely, so nothing would notice the change for
    /// the lifetime of the entry. Enable this only when resolution volume
    /// matters more than the small staleness window — for example in
    /// bulk lookup tooling that re-resolves the same names repeatedly.
    pub fn set_username_cache_enabled(&self, enabled: bool) {
        self.username_cache_enabled
            .store(enabled, std::sync::atomic::Ordering::Relaxed);
    }

    /// Stop trusting a remembered username, for example after Telegram
    /// reports that it is not occupied.
    pub(crate) fn forget_username(&self, username: &str) {
        self.usernames.forget(username);
    }

    /// Best-effort display name for a persisted user.
    pub fn user_display_name(&self, user_id: i64) -> Option<String> {
        self.storage
            .user_display_name(user_id)
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "could not read user display name");
                None
            })
    }

    /// Cache chat access hashes, excluding partial (`min`) channels.
    pub fn cache_chats(&self, chats: &[types::Chat]) {
        if let Err(error) = Self::persist_chats(&self.storage, chats) {
            tracing::warn!(%error, "could not persist chats");
        }
        let now = std::time::Instant::now();
        for chat in chats {
            match chat {
                types::Chat::Channel(value) => {
                    if !value.min {
                        if let Some(access_hash) = value.access_hash {
                            self.note_access_hash(PeerKind::Channel, value.id, access_hash);
                        }
                        self.usernames.observe(
                            PeerKind::Channel,
                            value.id,
                            value.username.as_deref(),
                            now,
                        );
                    }
                }
                types::Chat::ChannelForbidden(value) => {
                    self.note_access_hash(PeerKind::Channel, value.id, value.access_hash);
                }
                _ => {}
            }
        }
    }

    pub(crate) fn input_peer_of_kind(
        &self,
        kind: PeerKind,
        id: i64,
    ) -> Option<types::InputPeer> {
        let key = (kind as u8, id);
        let cached = self.access_hashes.get(&key).map(|value| *value);
        let access_hash = match cached {
            Some(access_hash) => Some(access_hash),
            None => match self.storage.peer(kind, id) {
                Ok(Some(access_hash)) => {
                    // Fill only while the entry is still vacant: a refresh
                    // that lands between this lookup's cache miss and its
                    // storage read must win over the older value read here.
                    // Correctness rests on there being no eviction at all —
                    // a fresh entry, once written, is never removed, so the
                    // vacancy check is the whole race. At capacity the fill
                    // is skipped and the value is used uncached.
                    if self.access_hashes.len() < ACCESS_HASH_CACHE_CAP {
                        Some(fill_access_hash_if_vacant(&self.access_hashes, key, access_hash))
                    } else {
                        Some(access_hash)
                    }
                }
                Ok(None) => None,
                Err(error) => {
                    tracing::warn!(%error, "could not read peer access hash");
                    return None;
                }
            },
        }?;
        match kind {
            PeerKind::User => Some(types::InputPeer::InputPeerUser(
                types::ctor::InputPeerUser {
                    user_id: id,
                    access_hash,
                },
            )),
            PeerKind::Group => Some(types::InputPeer::InputPeerChat(
                types::ctor::InputPeerChat { chat_id: id },
            )),
            PeerKind::Channel => Some(types::InputPeer::InputPeerChannel(
                types::ctor::InputPeerChannel {
                    channel_id: id,
                    access_hash,
                },
            )),
        }
    }

    /// Resolve a persisted peer. Bare non-negative ids are tried as User, then
    /// Group, then Channel. Bot-API style `-100...` ids read only Channel;
    /// other negative ids read only Group.
    pub fn input_peer(&self, peer_id: i64) -> Option<types::InputPeer> {
        if peer_id >= 0 {
            return self
                .input_peer_of_kind(PeerKind::User, peer_id)
                .or_else(|| self.input_peer_of_kind(PeerKind::Group, peer_id))
                .or_else(|| self.input_peer_of_kind(PeerKind::Channel, peer_id));
        }
        if peer_id < -1_000_000_000_000 {
            let channel_id = -(peer_id + 1_000_000_000_000);
            return self.input_peer_of_kind(PeerKind::Channel, channel_id);
        }
        let group_id = peer_id.checked_neg()?;
        self.input_peer_of_kind(PeerKind::Group, group_id)
    }

    /// Wake the server-side update delivery machine for this session.
    /// Telegram may otherwise keep a freshly connected MTProto session idle
    /// until updates.getState is invoked once.
    pub async fn enable_updates(&self) -> Result<(), ClientError> {
        let _: types::UpdatesState = self
            .invoke(&functions::UpdatesGetState {}, Duration::from_secs(15))
            .await?;
        Ok(())
    }

    /// Subscribe to raw TL update objects received on the primary session.
    /// Bytes contain one complete TL object and can be decoded with
    /// [`Client::decode_update`]. Applications that need custom filtering or
    /// backpressure can consume the broadcast receiver directly.
    pub async fn subscribe_updates(
        &self,
    ) -> Result<tokio::sync::broadcast::Receiver<Vec<u8>>, ClientError> {
        Ok(self.primary.session().await?.subscribe_updates())
    }

    /// Decode the next individual update from a raw receiver, skipping lagged
    /// broadcast notifications. This lossy low-level convenience API does not
    /// perform gap recovery; [`Dispatcher`](crate::Dispatcher) uses the raw
    /// receiver directly for that reason.
    pub async fn next_update(
        &self,
        receiver: &mut tokio::sync::broadcast::Receiver<Vec<u8>>,
    ) -> Result<types::Update, ClientError> {
        loop {
            match receiver.recv().await {
                Ok(body) => return Self::decode_update(&body),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    return Err(ClientError::Session(SessionError::Closed));
                }
            }
        }
    }

    /// Decode the next updates envelope from a raw receiver, skipping lagged
    /// broadcast notifications. This lossy low-level convenience API does not
    /// perform gap recovery; [`Dispatcher`](crate::Dispatcher) uses the raw
    /// receiver directly for that reason.
    pub async fn next_updates(
        &self,
        receiver: &mut tokio::sync::broadcast::Receiver<Vec<u8>>,
    ) -> Result<Vec<types::Update>, ClientError> {
        loop {
            match receiver.recv().await {
                Ok(body) => return self.decode_updates(&body),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    return Err(ClientError::Session(SessionError::Closed));
                }
            }
        }
    }

    pub(crate) fn decode_update_envelope(&self, body: &[u8]) -> Result<types::Updates, ClientError> {
        let mut cur = body;
        let envelope = types::Updates::read_body(&mut cur)?;
        match &envelope {
            types::Updates::Updates(value) => {
                self.cache_users(&value.users);
                self.cache_chats(&value.chats);
            }
            types::Updates::UpdatesCombined(value) => {
                self.cache_users(&value.users);
                self.cache_chats(&value.chats);
            }
            _ => {}
        }
        Ok(envelope)
    }

    /// Decode a complete incoming updates envelope, cache its access hashes,
    /// and return the contained individual updates.
    pub fn decode_updates(&self, body: &[u8]) -> Result<Vec<types::Update>, ClientError> {
        match self.decode_update_envelope(body)? {
            types::Updates::Updates(value) => Ok(value.updates),
            types::Updates::UpdatesCombined(value) => Ok(value.updates),
            types::Updates::UpdateShort(value) => Ok(vec![*value.update]),
            value => Ok(expand_short_update(value, self.stored.user_id as i64)
                .into_iter()
                .collect()),
        }
    }

    pub fn decode_update(body: &[u8]) -> Result<types::Update, ClientError> {
        let mut cur = body;
        Ok(types::Update::read_body(&mut cur)?)
    }

    /// Return a persistent pool of same-key TCP lanes for transfer traffic.
    ///
    /// Telegram shapes traffic per connection, so high-throughput uploads use
    /// a small number of independent TCP sessions sharing one authorization
    /// key. Foreign datacenter keys are bound once with export/import auth and
    /// then cloned onto additional connections, matching Pyroblack's pool model.
    pub async fn media_session_pool(
        &self,
        dc_id: i32,
        size: usize,
    ) -> Result<Vec<Arc<ReliableSession>>, ClientError> {
        let size = size.max(1);
        if let Some(existing) = self.media_pools.get(&dc_id) {
            if existing.len() >= size {
                self.media_pool_activity
                    .insert(dc_id, std::time::Instant::now());
                return Ok(existing[..size].to_vec());
            }
        }

        let _serialize = self.media_pool_lock.lock().await;
        let mut pool = self
            .media_pools
            .get(&dc_id)
            .map(|existing| existing.clone())
            .unwrap_or_default();
        if pool.len() >= size {
            self.media_pool_activity
                .insert(dc_id, std::time::Instant::now());
            return Ok(pool[..size].to_vec());
        }

        let home = dc_id == self.stored.dc_id as i32;
        let endpoint = self
            .configured_endpoint(dc_id, true)
            .or_else(|| {
                let fallback = if home {
                    if self.stored.test_mode {
                        test_dc(self.stored.dc_id)
                    } else {
                        production_dc(self.stored.dc_id, true)
                    }
                } else {
                    production_dc(dc_id as u8, true)
                };
                fallback.map(|(host, port)| (host.to_string(), port))
            })
            .ok_or(ClientError::UnknownDc(dc_id as u8))?;

        let fresh_key = !self.media_pool_keys.contains_key(&dc_id);
        tracing::debug!(
            dc_id,
            size,
            home,
            fresh_key,
            "media session pool expansion started"
        );
        let key = if let Some(existing) = self.media_pool_keys.get(&dc_id) {
            existing.clone()
        } else if home {
            AuthKey {
                key: self.stored.auth_key,
                key_id: auth_key_id(&self.stored.auth_key),
                server_salt: 0,
                server_time: 0,
            }
        } else {
            // Media-only frontends serve file traffic but do not reliably
            // answer the plaintext DH handshake. Pyroblack performs foreign-DC
            // key creation against the regular DC endpoint, then clones that
            // authorized key onto media-only edge connections.
            let auth_endpoint = self
                .configured_endpoint(dc_id, false)
                .or_else(|| {
                    production_dc(dc_id as u8, false).map(|(host, port)| (host.to_string(), port))
                })
                .unwrap_or_else(|| endpoint.clone());
            tracing::debug!(
                dc_id,
                auth_endpoint = auth_endpoint.0,
                media_endpoint = endpoint.0,
                "creating foreign media auth key"
            );
            new_auth_key(
                &auth_endpoint.0,
                auth_endpoint.1,
                self.params.proxy.as_ref(),
            )
            .await?
        };

        let needed = size - pool.len();
        let proxy = self.params.proxy.clone();
        let connections = futures::future::join_all((0..needed).map(|_| {
            let key = key.clone();
            let proxy = proxy.clone();
            let host = endpoint.0.clone();
            let port = endpoint.1;
            async move { reliable_connect(&host, port, key, proxy.as_ref()).await }
        }))
        .await;
        let mut new_sessions = Vec::with_capacity(needed);
        let mut first_error = None;
        for connection in connections {
            match connection {
                Ok(session) => new_sessions.push(session),
                Err(err) => {
                    first_error.get_or_insert(err);
                }
            }
        }
        if new_sessions.is_empty() && pool.is_empty() {
            return Err(first_error.unwrap_or(SessionError::ConnectionLost).into());
        }
        let first_new = pool.len();
        pool.extend(new_sessions);

        // Telegram expects every MTProto connection to complete
        // invokeWithLayer/initConnection, including cloned pool lanes. Some
        // media edges tolerate uninitialized clones for a while and then
        // silently discard file requests; initialize all new lanes up front.
        let initializations = futures::future::join_all(
            pool[first_new..]
                .iter()
                .map(|session| self.initialize_session(session)),
        )
        .await;
        for result in initializations {
            result?;
        }

        if fresh_key && !home && !pool.is_empty() {
            tracing::debug!(
                dc_id,
                "foreign media session initialized; importing authorization"
            );
            let (id, bytes) = self.export_authorization(dc_id).await?;
            let imported: types::AuthAuthorization = pool[0]
                .invoke(
                    &functions::AuthImportAuthorization {
                        id,
                        bytes: TlBytes(bytes),
                    },
                    Duration::from_secs(15),
                )
                .await?;
            match imported {
                types::AuthAuthorization::AuthAuthorization(_) => {
                    tracing::debug!(dc_id, "foreign media authorization imported")
                }
                types::AuthAuthorization::AuthAuthorizationSignUpRequired(_) => {
                    return Err(ClientError::UnexpectedResponse);
                }
            }
        }

        self.media_pool_keys.insert(dc_id, key);
        self.media_pool_activity
            .insert(dc_id, std::time::Instant::now());
        self.media_pools.insert(dc_id, pool.clone());
        Ok(pool[..pool.len().min(size)].to_vec())
    }

    /// Drop media pools that have not been acquired recently. In-flight
    /// transfers keep their own Arcs and are unaffected; this only prevents
    /// idle TCP/session tasks from accumulating forever across every DC.
    pub async fn reap_idle_media_pools(&self, max_idle: Duration) -> usize {
        let _serialize = self.media_pool_lock.lock().await;
        let now = std::time::Instant::now();
        let stale = self
            .media_pool_activity
            .iter()
            .filter_map(|entry| {
                (now.duration_since(*entry.value()) >= max_idle).then_some(*entry.key())
            })
            .collect::<Vec<_>>();
        let count = stale.len();
        for dc_id in stale {
            self.media_pools.remove(&dc_id);
            self.media_pool_keys.remove(&dc_id);
            self.media_pool_activity.remove(&dc_id);
            self.media_sessions.remove(&dc_id);
        }
        count
    }

    /// Start the automatic idle-media-pool reaper with library defaults.
    /// Every connected client gets one: pooled lanes that go unused for ten
    /// minutes are dropped instead of pinging Telegram forever. In-flight
    /// transfers are unaffected — workers hold their own session references.
    pub(crate) fn start_default_media_pool_reaper(self: &Arc<Self>) {
        self.start_media_pool_reaper(Duration::from_secs(600), Duration::from_secs(60));
    }

    /// Starts a detached idle-media-pool reaper. The task exits automatically
    /// after the client is dropped because it retains only a weak reference.
    pub fn start_media_pool_reaper(
        self: &Arc<Self>,
        max_idle: Duration,
        interval: Duration,
    ) -> tokio::task::JoinHandle<()> {
        let client = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(interval);
            loop {
                interval.tick().await;
                let Some(client) = client.upgrade() else {
                    break;
                };
                let reaped = client.reap_idle_media_pools(max_idle).await;
                if reaped > 0 {
                    tracing::debug!(reaped, "reaped idle media session pools");
                }
            }
        })
    }

    pub fn note_flood_wait(&self, method: &str, seconds: u64) {
        let until = unix_time() + seconds as i64;
        self.flood_wait_until
            .entry(method.to_string())
            .and_modify(|current| *current = (*current).max(until))
            .or_insert(until);
    }

    pub async fn wait_flood_backoff(&self, method: &str) {
        let wait = self
            .flood_wait_until
            .get(method)
            .map(|until| *until - unix_time())
            .unwrap_or(0);
        if wait > 0 {
            tokio::time::sleep(Duration::from_secs((wait as u64).min(300))).await;
        }
    }

    /// Rebuild a foreign media pool after Telegram invalidates its cloned key.
    /// Home-DC keys cannot be recovered independently because they are the
    /// primary account authorization key.
    pub async fn recover_media_pool(
        &self,
        dc_id: i32,
        size: usize,
    ) -> Result<Vec<Arc<ReliableSession>>, ClientError> {
        if dc_id == self.stored.dc_id as i32 {
            return Err(ClientError::Session(SessionError::AuthKeyUnregistered));
        }
        self.invalidate_media_pool(dc_id);
        self.media_session_pool(dc_id, size).await
    }

    /// Drop cached media lanes and foreign-key material for a datacenter.
    /// Transfers can call this after AUTH_KEY_UNREGISTERED and rebuild the pool
    /// with a fresh key rather than repeatedly reconnecting dead clones.
    pub fn invalidate_media_pool(&self, dc_id: i32) {
        self.media_pools.remove(&dc_id);
        self.media_pool_keys.remove(&dc_id);
        self.media_pool_activity.remove(&dc_id);
        self.media_sessions.remove(&dc_id);
    }

    async fn initialize_session(
        &self,
        session: &Arc<ReliableSession>,
    ) -> Result<types::Config, ClientError> {
        let query = functions::InvokeWithLayer {
            layer: crate::mtproto::session::LAYER,
            query: functions::InitConnection {
                api_id: self.stored.api_id.unwrap_or(0) as i32,
                device_model: self.params.device_model.clone(),
                system_version: self.params.system_version.clone(),
                app_version: self.params.app_version.clone(),
                system_lang_code: self.params.system_lang_code.clone(),
                lang_pack: self.params.lang_pack.clone(),
                lang_code: self.params.lang_code.clone(),
                proxy: None,
                params: None,
                query: functions::HelpGetConfig {},
            },
        };
        let config = session
            .invoke_with_retry::<_, types::Config>(
                &query,
                Duration::from_secs(15),
                RetryPolicy::RetrySafe,
            )
            .await?;
        let types::Config::Config(value) = &config;
        let endpoints = value
            .dc_options
            .iter()
            .filter_map(|option| {
                let types::DcOption::DcOption(option) = option;
                (!option.ipv6 && !option.tcpo_only).then(|| ConfiguredEndpoint {
                    id: option.id,
                    ip_address: option.ip_address.clone(),
                    port: option.port.max(0) as u16,
                    media_only: option.media_only,
                    cdn: option.cdn,
                })
            })
            .collect::<Vec<_>>();
        if let Ok(mut stored) = self.configured_endpoints.lock() {
            *stored = endpoints;
        }
        Ok(config)
    }

    pub async fn close(&self) {
        self.primary.close().await;
        // Snapshot the session Arcs before awaiting: iterating a DashMap
        // holds a shard read guard, and holding it across .await can block
        // a writer (the idle-pool reaper) on a worker thread this task is
        // suspended on — a deadlock.
        let sessions = self
            .media_sessions
            .iter()
            .map(|item| item.value().clone())
            .collect::<Vec<_>>();
        let pooled = self
            .media_pools
            .iter()
            .flat_map(|item| item.value().clone())
            .collect::<Vec<_>>();
        for session in sessions.into_iter().chain(pooled) {
            session.close().await;
        }
    }
}

impl Client {
    pub async fn updates_state(&self) -> Result<types::UpdatesState, ClientError> {
        self.invoke(&functions::UpdatesGetState {}, Duration::from_secs(15))
            .await
    }

    pub async fn updates_difference(
        &self,
        pts: i32,
        qts: i32,
        date: i32,
        limit: i32,
    ) -> Result<types::UpdatesDifference, ClientError> {
        self.invoke(
            &functions::UpdatesGetDifference {
                pts,
                pts_limit: Some(limit),
                pts_total_limit: None,
                date,
                qts,
                qts_limit: Some(limit),
            },
            Duration::from_secs(60),
        )
        .await
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::tl::TlWrite;

    fn peer_user(id: i64, hash: i64, name: &str, min: bool) -> types::User {
        let flags = 0b11u32 | (u32::from(min) << 20); // access_hash, first_name, min
        let mut body = Vec::new();
        flags.write_body(&mut body);
        0u32.write_body(&mut body); // flags2
        id.write_body(&mut body);
        hash.write_body(&mut body);
        name.to_owned().write_body(&mut body);
        types::User::User(types::ctor::User::read_body(&mut body.as_slice()).unwrap())
    }

    fn peer_channel(id: i64, hash: i64, min: bool) -> types::Chat {
        let flags = (1u32 << 13) | (u32::from(min) << 12); // access_hash, min
        let mut body = Vec::new();
        flags.write_body(&mut body);
        0u32.write_body(&mut body); // flags2
        id.write_body(&mut body);
        hash.write_body(&mut body);
        "Channel".to_owned().write_body(&mut body);
        types::ChatPhoto::ChatPhotoEmpty(types::ctor::ChatPhotoEmpty {}).write_body(&mut body);
        0i32.write_body(&mut body); // date
        types::Chat::Channel(types::ctor::Channel::read_body(&mut body.as_slice()).unwrap())
    }

    #[test]
    fn partial_users_cannot_replace_or_create_cache_entries() {
        let storage = Storage::in_memory().unwrap();
        Client::persist_users(&storage, &[peer_user(42, 100, "Full Name", false)]).unwrap();
        Client::persist_users(&storage, &[
            peer_user(42, 999, "Partial", true),
            peer_user(43, 888, "Only Partial", true),
        ]).unwrap();
        assert_eq!(storage.peer(PeerKind::User, 42).unwrap(), Some(100));
        assert_eq!(storage.user_display_name(42).unwrap().as_deref(), Some("Full Name"));
        assert_eq!(storage.peer(PeerKind::User, 43).unwrap(), None);
        assert_eq!(storage.user_display_name(43).unwrap(), None);
        Client::persist_users(&storage, &[peer_user(42, 200, "Updated Name", false)]).unwrap();
        assert_eq!(storage.peer(PeerKind::User, 42).unwrap(), Some(200));
        assert_eq!(storage.user_display_name(42).unwrap().as_deref(), Some("Updated Name"));
    }

    #[test]
    fn partial_channels_cannot_replace_or_create_cache_entries() {
        let storage = Storage::in_memory().unwrap();
        Client::persist_chats(&storage, &[
            peer_channel(42, 100, false),
            types::Chat::ChatForbidden(types::ctor::ChatForbidden { id: 42, title: "Group".into() }),
        ]).unwrap();
        Client::persist_chats(&storage, &[
            peer_channel(42, 999, true),
            peer_channel(43, 888, true),
        ]).unwrap();
        assert_eq!(storage.peer(PeerKind::Channel, 42).unwrap(), Some(100));
        assert_eq!(storage.peer(PeerKind::Channel, 43).unwrap(), None);
        assert_eq!(storage.peer(PeerKind::Group, 42).unwrap(), Some(0));
        Client::persist_chats(&storage, &[peer_channel(43, 300, false)]).unwrap();
        assert_eq!(storage.peer(PeerKind::Channel, 43).unwrap(), Some(300));
    }

    #[test]
    fn access_hash_fill_never_overwrites_a_concurrent_refresh() {
        let cache = dashmap::DashMap::new();
        let key = (PeerKind::User as u8, 42);
        // Vacant entry: the lookup's value lands.
        assert_eq!(fill_access_hash_if_vacant(&cache, key, 100), 100);
        // Occupied entry: a late lookup holding an older storage value must
        // not replace it, and observes the refreshed hash instead.
        assert_eq!(fill_access_hash_if_vacant(&cache, key, 100), 100);
        cache.insert(key, 200);
        assert_eq!(fill_access_hash_if_vacant(&cache, key, 100), 200);
        assert_eq!(*cache.get(&key).unwrap(), 200);
    }

    #[test]
    fn access_hash_refresh_wins_over_a_slow_lookup_in_every_ordering() {
        // The race this cache must never lose: a slow lookup carries an old
        // storage value while a refresh writes the new one. With no eviction
        // anywhere, both interleavings converge on the fresh value — either
        // the refresh occupies the entry before the fill, or it overwrites
        // the fill afterwards.
        let cache = dashmap::DashMap::new();
        let key = (PeerKind::User as u8, 42);
        // Refresh first, fill second.
        cache.insert(key, 200);
        assert_eq!(fill_access_hash_if_vacant(&cache, key, 100), 200);
        // Fill first, refresh second: plain insertion replaces.
        let cache = dashmap::DashMap::new();
        assert_eq!(fill_access_hash_if_vacant(&cache, key, 100), 100);
        cache.insert(key, 200);
        assert_eq!(*cache.get(&key).unwrap(), 200);
    }

    #[test]
    fn access_hash_fill_under_concurrency_keeps_exactly_one_writer() {
        let cache = std::sync::Arc::new(dashmap::DashMap::new());
        let key = (PeerKind::Channel as u8, 7);
        let mut threads = Vec::new();
        for hash in 1..=64i64 {
            let cache = cache.clone();
            threads.push(std::thread::spawn(move || {
                fill_access_hash_if_vacant(&cache, key, hash)
            }));
        }
        let results = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>();
        // Every thread observes the same single winner — the first insertion.
        assert!(results.iter().all(|value| *value == results[0]));
        assert_eq!(*cache.get(&key).unwrap(), results[0]);
    }

    fn round_trip(envelope: types::Updates) -> types::Updates {
        let bytes = envelope.write_vec();
        let mut cursor = &bytes[..];
        types::Updates::read_body(&mut cursor).expect("updates envelope round trip")
    }

    fn private_short(out: bool) -> types::Updates {
        types::Updates::UpdateShortMessage(types::ctor::UpdateShortMessage {
            out,
            mentioned: true,
            media_unread: false,
            silent: true,
            id: 42,
            user_id: 777,
            message: "compact hello".into(),
            pts: 91,
            pts_count: 1,
            date: 1_700_000_000,
            fwd_from: None,
            via_bot_id: Some(555),
            reply_to: None,
            entities: Some(vec![types::MessageEntity::MessageEntityBold(
                types::ctor::MessageEntityBold {
                    offset: 0,
                    length: 7,
                },
            )]),
            ttl_period: Some(60),
        })
    }

    fn expanded_message(
        update: types::Update,
    ) -> (types::ctor::UpdateNewMessage, Box<types::ctor::Message>) {
        let types::Update::UpdateNewMessage(update) = update else {
            panic!("short update did not normalize to UpdateNewMessage");
        };
        let types::Message::Message(message) = *update.message.clone() else {
            panic!("normalized update did not contain a full message");
        };
        (update, Box::new(message))
    }

    #[test]
    fn incoming_private_short_round_trip_expands() {
        let envelope = round_trip(private_short(false));
        let expanded = expand_short_update(envelope, 123).expect("private short expands");
        let (update, message) = expanded_message(expanded);
        assert_eq!(update.pts, 91);
        assert_eq!(update.pts_count, 1);
        assert_eq!(message.id, 42);
        assert_eq!(message.message, "compact hello");
        assert!(message.mentioned);
        assert!(message.silent);
        assert!(!message.out);
        assert_eq!(message.via_bot_id, Some(555));
        assert_eq!(message.ttl_period, Some(60));
        assert_eq!(message.entities.as_ref().map(Vec::len), Some(1));
        assert!(matches!(
            message.peer_id.as_ref(),
            types::Peer::PeerUser(peer) if peer.user_id == 777
        ));
        assert!(matches!(
            message.from_id.as_deref(),
            Some(types::Peer::PeerUser(peer)) if peer.user_id == 777
        ));
    }

    #[test]
    fn outgoing_private_short_round_trip_expands_self_sender() {
        let envelope = round_trip(private_short(true));
        let expanded = expand_short_update(envelope, 123).expect("private short expands");
        let (update, message) = expanded_message(expanded);
        assert!(message.out);
        assert_eq!(update.pts, 91);
        assert_eq!(update.pts_count, 1);
        assert_eq!(message.message, "compact hello");
        assert!(message.mentioned);
        assert!(message.silent);
        assert_eq!(message.entities.as_ref().map(Vec::len), Some(1));
        assert_eq!(message.ttl_period, Some(60));
        assert!(matches!(
            message.peer_id.as_ref(),
            types::Peer::PeerUser(peer) if peer.user_id == 777
        ));
        assert!(matches!(
            message.from_id.as_deref(),
            Some(types::Peer::PeerUser(peer)) if peer.user_id == 123
        ));
    }

    #[test]
    fn group_short_round_trip_expands_chat_and_explicit_sender() {
        let envelope = round_trip(types::Updates::UpdateShortChatMessage(
            types::ctor::UpdateShortChatMessage {
                out: false,
                mentioned: false,
                media_unread: true,
                silent: false,
                id: 84,
                from_id: 888,
                chat_id: 444,
                message: "group compact".into(),
                pts: 92,
                pts_count: 2,
                date: 1_700_000_100,
                fwd_from: None,
                via_bot_id: None,
                reply_to: None,
                entities: None,
                ttl_period: None,
            },
        ));
        let expanded = expand_short_update(envelope, 123).expect("group short expands");
        let (update, message) = expanded_message(expanded);
        assert_eq!(update.pts, 92);
        assert_eq!(update.pts_count, 2);
        assert_eq!(message.message, "group compact");
        assert!(message.media_unread);
        assert!(matches!(
            message.peer_id.as_ref(),
            types::Peer::PeerChat(peer) if peer.chat_id == 444
        ));
        assert!(matches!(
            message.from_id.as_deref(),
            Some(types::Peer::PeerUser(peer)) if peer.user_id == 888
        ));
    }

    #[test]
    fn non_short_envelope_is_not_normalized() {
        let envelope = round_trip(types::Updates::UpdatesTooLong(
            types::ctor::UpdatesTooLong {},
        ));
        assert!(expand_short_update(envelope, 123).is_none());
    }

    #[test]
    fn rpc_error_exposes_session_rpc_details() {
        let err = ClientError::Session(SessionError::Rpc {
            code: 403,
            message: "CHAT_WRITE_FORBIDDEN".into(),
        });
        assert_eq!(err.rpc_error(), Some((403, "CHAT_WRITE_FORBIDDEN")));
        assert_eq!(ClientError::UnexpectedResponse.rpc_error(), None);
    }
}
