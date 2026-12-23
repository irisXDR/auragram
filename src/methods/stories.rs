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

pub async fn send_story(
    client: Arc<Client>,
    peer: types::InputPeer,
    media: types::InputMedia,
    caption: Option<String>,
    entities: Option<Vec<types::MessageEntity>>,
    privacy_rules: Vec<types::InputPrivacyRule>,
    pinned: bool,
    period: Option<i32>,
) -> Result<types::Updates, ClientError> {
    client
        .invoke(
            &functions::StoriesSendStory {
                pinned,
                noforwards: false,
                fwd_modified: false,
                peer: Box::new(peer),
                media: Box::new(media),
                media_areas: None,
                caption,
                entities,
                privacy_rules,
                random_id: rand::random(),
                period,
                fwd_from_id: None,
                fwd_from_story: None,
                albums: None,
                music: None,
            },
            Duration::from_secs(30),
        )
        .await
}

pub async fn edit_story(
    client: Arc<Client>,
    peer: types::InputPeer,
    id: i32,
    media: Option<types::InputMedia>,
    caption: Option<String>,
    entities: Option<Vec<types::MessageEntity>>,
    privacy_rules: Option<Vec<types::InputPrivacyRule>>,
) -> Result<types::Updates, ClientError> {
    let request = edit_story_request(peer, id, media, caption, entities, privacy_rules)?;
    client.invoke(&request, Duration::from_secs(30)).await
}

fn edit_story_request(
    peer: types::InputPeer,
    id: i32,
    media: Option<types::InputMedia>,
    caption: Option<String>,
    entities: Option<Vec<types::MessageEntity>>,
    privacy_rules: Option<Vec<types::InputPrivacyRule>>,
) -> Result<functions::StoriesEditStory, ClientError> {
    // TL puts caption and entities under the same flag: send both or neither.
    let entities = match (&caption, entities) {
        (Some(_), entities) => Some(entities.unwrap_or_default()),
        (None, None) => None,
        (None, Some(_)) => {
            return Err(ClientError::InvalidArgument(
                "story entities require a caption",
            ));
        }
    };
    Ok(functions::StoriesEditStory {
        peer: Box::new(peer),
        id,
        media: media.map(Box::new),
        media_areas: None,
        caption,
        entities,
        privacy_rules,
        music: None,
    })
}

pub async fn delete_stories(
    client: Arc<Client>,
    peer: types::InputPeer,
    ids: Vec<i32>,
) -> Result<Vec<i32>, ClientError> {
    client
        .invoke(
            &functions::StoriesDeleteStories {
                peer: Box::new(peer),
                id: ids,
            },
            Duration::from_secs(20),
        )
        .await
}

pub async fn get_stories_by_id(
    client: Arc<Client>,
    peer: types::InputPeer,
    ids: Vec<i32>,
) -> Result<types::StoriesStories, ClientError> {
    let page = client
        .invoke(
            &functions::StoriesGetStoriesByID {
                peer: Box::new(peer),
                id: ids,
            },
            Duration::from_secs(20),
        )
        .await?;
    cache_story_page(&client, &page);
    Ok(page)
}

pub async fn get_peer_stories(
    client: Arc<Client>,
    peer: types::InputPeer,
) -> Result<types::StoriesPeerStories, ClientError> {
    client
        .invoke(
            &functions::StoriesGetPeerStories {
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await
}

/// Return the number of stories the account can still post as `peer`.
pub async fn can_post_stories(
    client: Arc<Client>,
    peer: types::InputPeer,
) -> Result<i32, ClientError> {
    let types::StoriesCanSendStoryCount::StoriesCanSendStoryCount(count) = client
        .invoke(
            &functions::StoriesCanSendStory {
                peer: Box::new(peer),
            },
            Duration::from_secs(20),
        )
        .await?;
    Ok(count.count_remains)
}

/// Fetch one page of pinned stories. Use `offset_id = 0` for the first page.
pub async fn get_pinned_stories(
    client: Arc<Client>,
    peer: types::InputPeer,
    offset_id: i32,
    limit: i32,
) -> Result<types::StoriesStories, ClientError> {
    let page = client
        .invoke(
            &functions::StoriesGetPinnedStories {
                peer: Box::new(peer),
                offset_id,
                limit: limit.clamp(1, 100),
            },
            Duration::from_secs(20),
        )
        .await?;
    cache_story_page(&client, &page);
    Ok(page)
}

/// Fetch one page of archived stories. Use `offset_id = 0` for the first page.
pub async fn get_archived_stories(
    client: Arc<Client>,
    peer: types::InputPeer,
    offset_id: i32,
    limit: i32,
) -> Result<types::StoriesStories, ClientError> {
    let page = client
        .invoke(
            &functions::StoriesGetStoriesArchive {
                peer: Box::new(peer),
                offset_id,
                limit: limit.clamp(1, 100),
            },
            Duration::from_secs(20),
        )
        .await?;
    cache_story_page(&client, &page);
    Ok(page)
}

fn cache_story_page(client: &Client, page: &types::StoriesStories) {
    let types::StoriesStories::StoriesStories(page) = page;
    client.cache_users(&page.users);
    client.cache_chats(&page.chats);
}

/// Mark stories as read through `max_id`, or mark all as read with `None`.
pub async fn read_stories(
    client: Arc<Client>,
    peer: types::InputPeer,
    max_id: Option<i32>,
) -> Result<Vec<i32>, ClientError> {
    client
        .invoke(
            &functions::StoriesReadStories {
                peer: Box::new(peer),
                max_id: max_id.filter(|&id| id != 0).unwrap_or(i32::MAX),
            },
            Duration::from_secs(20),
        )
        .await
}

/// Pin or unpin stories on the peer's profile.
pub async fn set_stories_pinned(
    client: Arc<Client>,
    peer: types::InputPeer,
    ids: Vec<i32>,
    pinned: bool,
) -> Result<Vec<i32>, ClientError> {
    client
        .invoke(
            &functions::StoriesTogglePinned {
                peer: Box::new(peer),
                id: ids,
                pinned,
            },
            Duration::from_secs(20),
        )
        .await
}

/// Hide or show a peer's stories in the stories bar.
pub async fn set_peer_stories_hidden(
    client: Arc<Client>,
    peer: types::InputPeer,
    hidden: bool,
) -> Result<bool, ClientError> {
    client
        .invoke(
            &functions::StoriesTogglePeerStoriesHidden {
                peer: Box::new(peer),
                hidden,
            },
            Duration::from_secs(20),
        )
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tl::{TlRead, TlWrite};

    fn entity() -> types::MessageEntity {
        types::ctor::MessageEntityBold {
            offset: 0,
            length: 4,
        }
        .into()
    }

    fn self_peer() -> types::InputPeer {
        types::ctor::InputPeerSelf {}.into()
    }

    fn round_trip(
        caption: Option<String>,
        entities: Option<Vec<types::MessageEntity>>,
    ) -> functions::StoriesEditStory {
        let request = edit_story_request(self_peer(), 97, None, caption, entities, None)
            .expect("valid edit-story request");
        let bytes = request.write_vec();
        let mut cursor = bytes.as_slice();
        let decoded = functions::StoriesEditStory::read_body(&mut cursor).expect("decode request");
        assert!(cursor.is_empty(), "all serialized bytes must be consumed");
        decoded
    }

    #[test]
    fn edit_story_request_round_trips_caption_and_entities_together() {
        let decoded = round_trip(Some("test caption".into()), Some(vec![entity()]));
        assert_eq!(decoded.id, 97);
        assert!(matches!(
            decoded.peer.as_ref(),
            types::InputPeer::InputPeerSelf(_)
        ));
        assert_eq!(decoded.caption.as_deref(), Some("test caption"));
        let entities = decoded.entities.expect("entities share caption flag");
        assert_eq!(entities.len(), 1);
        assert!(matches!(
            entities[0],
            types::MessageEntity::MessageEntityBold(_)
        ));
    }

    #[test]
    fn edit_story_request_defaults_missing_entities_when_caption_is_present() {
        for caption in ["caption", ""] {
            let decoded = round_trip(Some(caption.into()), None);
            assert_eq!(decoded.caption.as_deref(), Some(caption));
            assert_eq!(decoded.entities, Some(Vec::new()));
        }
    }

    #[test]
    fn edit_story_request_omits_caption_fields_when_caption_is_absent() {
        let decoded = round_trip(None, None);
        assert_eq!(decoded.caption, None);
        assert_eq!(decoded.entities, None);
    }

    #[test]
    fn edit_story_request_rejects_orphan_entities() {
        let err = edit_story_request(self_peer(), 97, None, None, Some(vec![entity()]), None)
            .expect_err("entities without caption must be rejected");
        assert!(matches!(
            err,
            ClientError::InvalidArgument("story entities require a caption")
        ));
    }
}
