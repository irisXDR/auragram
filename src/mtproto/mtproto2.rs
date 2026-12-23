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

use super::crypto::{CryptoError, ige256_decrypt_inplace, ige256_encrypt_inplace, sha256};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MtprotoError {
    #[error(transparent)]
    Crypto(#[from] CryptoError),
    #[error("invalid packet length")]
    InvalidLength,
    #[error("auth key id mismatch")]
    AuthKeyIdMismatch,
    #[error("session id mismatch")]
    SessionIdMismatch,
    #[error("message key mismatch")]
    MsgKeyMismatch,
    #[error("invalid message padding")]
    InvalidPadding,
}

pub fn auth_key_id(auth_key: &[u8; 256]) -> [u8; 8] {
    use sha1::{Digest, Sha1};
    let digest = Sha1::digest(auth_key);
    let mut out = [0u8; 8];
    out.copy_from_slice(&digest[12..20]);
    out
}

pub fn kdf(auth_key: &[u8; 256], msg_key: &[u8; 16], outgoing: bool) -> ([u8; 32], [u8; 32]) {
    let x = if outgoing { 0 } else { 8 };
    let sha256_a = sha256(&[msg_key, &auth_key[x..x + 36]]);
    let sha256_b = sha256(&[&auth_key[x + 40..x + 76], msg_key]);

    let mut aes_key = [0u8; 32];
    aes_key[..8].copy_from_slice(&sha256_a[..8]);
    aes_key[8..24].copy_from_slice(&sha256_b[8..24]);
    aes_key[24..].copy_from_slice(&sha256_a[24..]);

    let mut aes_iv = [0u8; 32];
    aes_iv[..8].copy_from_slice(&sha256_b[..8]);
    aes_iv[8..24].copy_from_slice(&sha256_a[8..24]);
    aes_iv[24..].copy_from_slice(&sha256_b[24..]);
    (aes_key, aes_iv)
}

pub fn pack_serialized(
    msg_id: i64,
    seq_no: i32,
    body: &[u8],
    salt: i64,
    session_id: &[u8; 8],
    auth_key: &[u8; 256],
    auth_key_id: &[u8; 8],
) -> Result<Vec<u8>, MtprotoError> {
    let plaintext_len_without_padding = 32 + body.len();
    let padding_len = (16 - ((plaintext_len_without_padding + 12) % 16)) % 16 + 12;
    let plaintext_len = plaintext_len_without_padding + padding_len;
    let mut packet = Vec::with_capacity(24 + plaintext_len);
    packet.resize(24, 0);
    packet.extend_from_slice(&salt.to_le_bytes());
    packet.extend_from_slice(session_id);
    packet.extend_from_slice(&msg_id.to_le_bytes());
    packet.extend_from_slice(&seq_no.to_le_bytes());
    packet.extend_from_slice(&(body.len() as i32).to_le_bytes());
    packet.extend_from_slice(body);
    let padding_start = packet.len();
    packet.resize(padding_start + padding_len, 0);
    rand::RngCore::fill_bytes(&mut rand::rng(), &mut packet[padding_start..]);

    let digest = sha256(&[&auth_key[88..120], &packet[24..]]);
    let mut msg_key = [0u8; 16];
    msg_key.copy_from_slice(&digest[8..24]);
    let (aes_key, aes_iv) = kdf(auth_key, &msg_key, true);
    ige256_encrypt_inplace(&mut packet[24..], &aes_key, &aes_iv)?;
    packet[..8].copy_from_slice(auth_key_id);
    packet[8..24].copy_from_slice(&msg_key);
    Ok(packet)
}

#[derive(Debug, Clone)]
pub struct PlainMessage {
    pub msg_id: i64,
    pub seq_no: i32,
    pub body: Vec<u8>,
}

pub fn unpack(
    mut packet: Vec<u8>,
    session_id: &[u8; 8],
    auth_key: &[u8; 256],
    auth_key_id: &[u8; 8],
) -> Result<PlainMessage, MtprotoError> {
    if packet.len() < 24 + 32 || (packet.len() - 24) % 16 != 0 {
        return Err(MtprotoError::InvalidLength);
    }
    if &packet[..8] != auth_key_id {
        return Err(MtprotoError::AuthKeyIdMismatch);
    }
    let mut msg_key = [0u8; 16];
    msg_key.copy_from_slice(&packet[8..24]);
    let (aes_key, aes_iv) = kdf(auth_key, &msg_key, false);
    ige256_decrypt_inplace(&mut packet[24..], &aes_key, &aes_iv)?;
    let mut data = packet;
    data.drain(..24);
    if data.len() < 32 + 12 {
        return Err(MtprotoError::InvalidLength);
    }
    if &data[8..16] != session_id {
        return Err(MtprotoError::SessionIdMismatch);
    }
    let digest = sha256(&[&auth_key[96..128], &data]);
    if digest[8..24] != msg_key {
        return Err(MtprotoError::MsgKeyMismatch);
    }

    let msg_id = i64::from_le_bytes(data[16..24].try_into().unwrap());
    let seq_no = i32::from_le_bytes(data[24..28].try_into().unwrap());
    let length = i32::from_le_bytes(data[28..32].try_into().unwrap()) as usize;
    let payload = &data[32..];
    if length > payload.len() {
        return Err(MtprotoError::InvalidLength);
    }
    let padding_len = payload.len() - length;
    if !(12..=1024).contains(&padding_len) || payload.len() % 4 != 0 {
        return Err(MtprotoError::InvalidPadding);
    }
    let body_start = 32usize;
    let body_end = body_start + length;
    data.truncate(body_end);
    data.drain(..body_start);
    Ok(PlainMessage {
        msg_id,
        seq_no,
        body: data,
    })
}

pub fn plaintext_message(msg_id: i64, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(20 + body.len());
    out.extend_from_slice(&0i64.to_le_bytes());
    out.extend_from_slice(&msg_id.to_le_bytes());
    out.extend_from_slice(&(body.len() as i32).to_le_bytes());
    out.extend_from_slice(body);
    out
}

pub fn parse_plaintext_message(packet: &[u8]) -> Result<(i64, Vec<u8>), MtprotoError> {
    if packet.len() < 20 || packet[..8] != [0u8; 8] {
        return Err(MtprotoError::InvalidLength);
    }
    let msg_id = i64::from_le_bytes(packet[8..16].try_into().unwrap());
    let len = i32::from_le_bytes(packet[16..20].try_into().unwrap()) as usize;
    if packet.len() != 20 + len {
        return Err(MtprotoError::InvalidLength);
    }
    Ok((msg_id, packet[20..].to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encrypted_roundtrip() {
        use super::super::crypto::random_bytes;
        let auth_key = random_bytes::<256>();
        let id = auth_key_id(&auth_key);
        let session = random_bytes::<8>();
        let body = b"test-body".repeat(100);

        // Build a server-direction packet: msg_key uses auth_key[96..128] and
        // the x=8 KDF half. This is what unpack() expects to receive.
        let mut data = Vec::new();
        data.extend_from_slice(&99i64.to_le_bytes());
        data.extend_from_slice(&session);
        data.extend_from_slice(&12345i64.to_le_bytes());
        data.extend_from_slice(&2i32.to_le_bytes());
        data.extend_from_slice(&(body.len() as i32).to_le_bytes());
        data.extend_from_slice(&body);
        let padding_len = (16 - ((data.len() + 12) % 16)) % 16 + 12;
        data.extend_from_slice(&vec![7u8; padding_len]);
        let digest = sha256(&[&auth_key[96..128], &data]);
        let mut msg_key = [0u8; 16];
        msg_key.copy_from_slice(&digest[8..24]);
        let (key, iv) = kdf(&auth_key, &msg_key, false);
        let mut encrypted = data.clone();
        super::super::crypto::ige256_encrypt_inplace(&mut encrypted, &key, &iv).unwrap();
        let mut packet = Vec::new();
        packet.extend_from_slice(&id);
        packet.extend_from_slice(&msg_key);
        packet.extend_from_slice(&encrypted);

        let msg = unpack(packet.clone(), &session, &auth_key, &id).unwrap();
        assert_eq!(msg.msg_id, 12345);
        assert_eq!(msg.seq_no, 2);
        assert_eq!(msg.body, body);
    }

    #[test]
    fn plaintext_roundtrip() {
        let packet = plaintext_message(42, b"abc");
        let (id, body) = parse_plaintext_message(&packet).unwrap();
        assert_eq!(id, 42);
        assert_eq!(body, b"abc");
    }
}
