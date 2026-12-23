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

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum SessionStringError {
    #[error("invalid session-string base64")]
    InvalidBase64,
    #[error("invalid session-string length")]
    InvalidLength,
}

#[derive(Clone, PartialEq, Eq)]
pub struct StoredSession {
    pub dc_id: u8,
    pub api_id: Option<u32>,
    pub test_mode: bool,
    pub auth_key: [u8; 256],
    pub user_id: u64,
    pub is_bot: bool,
}

impl std::fmt::Debug for StoredSession {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StoredSession")
            .field("dc_id", &self.dc_id)
            .field("api_id", &self.api_id)
            .field("test_mode", &self.test_mode)
            .field("user_id", &self.user_id)
            .field("is_bot", &self.is_bot)
            .finish_non_exhaustive()
    }
}

impl StoredSession {
    pub fn parse(input: &str) -> Result<Self, SessionStringError> {
        let input = input.trim();
        let mut padded = input.to_string();
        while padded.len() % 4 != 0 {
            padded.push('=');
        }
        let decoded = URL_SAFE
            .decode(padded)
            .map_err(|_| SessionStringError::InvalidBase64)?;
        match decoded.len() {
            // >B?256sI? — historical 32-bit user id, no api_id
            263 => Self::parse_legacy(&decoded, false, None),
            // >B?256sQ? — historical 64-bit user id, no api_id
            267 => Self::parse_legacy(&decoded, true, None),
            // >BI?256sQ? — current Pyroblack/Pyrogram format
            271 => Self::parse_current(&decoded),
            _ => Err(SessionStringError::InvalidLength),
        }
    }

    fn parse_legacy(
        data: &[u8],
        user_id64: bool,
        api_id: Option<u32>,
    ) -> Result<Self, SessionStringError> {
        let dc_id = data[0];
        let test_mode = data[1] != 0;
        let auth_key: [u8; 256] = data[2..258]
            .try_into()
            .map_err(|_| SessionStringError::InvalidLength)?;
        let (user_id, is_bot_index) = if user_id64 {
            (u64::from_be_bytes(data[258..266].try_into().unwrap()), 266)
        } else {
            (
                u32::from_be_bytes(data[258..262].try_into().unwrap()) as u64,
                262,
            )
        };
        Ok(Self {
            dc_id,
            api_id,
            test_mode,
            auth_key,
            user_id,
            is_bot: data[is_bot_index] != 0,
        })
    }

    fn parse_current(data: &[u8]) -> Result<Self, SessionStringError> {
        let dc_id = data[0];
        let api_id = u32::from_be_bytes(data[1..5].try_into().unwrap());
        let test_mode = data[5] != 0;
        let auth_key: [u8; 256] = data[6..262]
            .try_into()
            .map_err(|_| SessionStringError::InvalidLength)?;
        let user_id = u64::from_be_bytes(data[262..270].try_into().unwrap());
        let is_bot = data[270] != 0;
        Ok(Self {
            dc_id,
            api_id: Some(api_id),
            test_mode,
            auth_key,
            user_id,
            is_bot,
        })
    }

    pub fn export(&self) -> String {
        let mut out = Vec::with_capacity(271);
        out.push(self.dc_id);
        out.extend_from_slice(&self.api_id.unwrap_or(0).to_be_bytes());
        out.push(u8::from(self.test_mode));
        out.extend_from_slice(&self.auth_key);
        out.extend_from_slice(&self.user_id.to_be_bytes());
        out.push(u8::from(self.is_bot));
        URL_SAFE.encode(out).trim_end_matches('=').to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let session = StoredSession {
            dc_id: 2,
            api_id: Some(12345),
            test_mode: false,
            auth_key: [7u8; 256],
            user_id: 123456789,
            is_bot: false,
        };
        assert_eq!(StoredSession::parse(&session.export()).unwrap(), session);
    }

    #[test]
    fn debug_redacts_auth_key() {
        let session = StoredSession {
            dc_id: 2,
            api_id: Some(12345),
            test_mode: false,
            auth_key: [210u8; 256],
            user_id: 123456789,
            is_bot: false,
        };
        let debug = format!("{session:?}");
        assert!(debug.contains("dc_id: 2"));
        assert!(!debug.contains("auth_key"));
        assert!(!debug.contains("210, 210"));
    }

    #[test]
    fn pyroblack_current_fixture_roundtrip() {
        const PYROBLACK_CURRENT_FIXTURE: &str = concat!(
            "BAAAMDkBAAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-P0BB",
            "QkNERUZHSElKS0xNTk9QUVJTVFVWV1hZWltcXV5fYGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3eHl6e3x9fn-AgYKDhIWGh4iJ",
            "iouMjY6PkJGSk5SVlpeYmZqbnJ2en6ChoqOkpaanqKmqq6ytrq-wsbKztLW2t7i5uru8vb6_wMHCw8TFxsfIycrLzM3Oz9DR",
            "0tPU1dbX2Nna29zd3t_g4eLj5OXm5-jp6uvs7e7v8PHy8_T19vf4-fr7_P3-_wECAwQFBgcIAA",
        );
        let expected = StoredSession {
            dc_id: 4,
            api_id: Some(12345),
            test_mode: true,
            auth_key: std::array::from_fn(|index| index as u8),
            user_id: 0x0102030405060708,
            is_bot: false,
        };
        assert_eq!(
            StoredSession::parse(PYROBLACK_CURRENT_FIXTURE).unwrap(),
            expected
        );
        assert_eq!(expected.export(), PYROBLACK_CURRENT_FIXTURE);
    }
}
