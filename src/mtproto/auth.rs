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

use super::crypto::{
    CryptoError, bigint_to_256_be, factor_pq, ige256_decrypt, ige256_encrypt, random_bytes,
    rsa_encrypt_unpadded,
};
use super::msg_id::{next_msg_id, sync_time};
use super::mtproto2::{MtprotoError, parse_plaintext_message, plaintext_message};
use super::transport::{ProxyConfig, TcpTransport, TransportError, TransportMode};
use crate::tl::generated::{functions, types};
use crate::tl::primitives::TlBytes;
use crate::tl::{TlObject, TlRead};
use num_bigint::BigUint;
use num_traits::{Num, One};
use sha1::{Digest, Sha1};
use thiserror::Error;

pub const CURRENT_DH_PRIME_HEX: &str = concat!(
    "C71CAEB9C6B1C9048E6C522F70F13F73980D40238E3E21C14934D037563D930F",
    "48198A0AA7C14058229493D22530F4DBFA336F6E0AC925139543AED44CCE7C37",
    "20FD51F69458705AC68CD4FE6B6B13ABDC9746512969328454F18FAF8C595F64",
    "2477FE96BB2A941D5BCD1D4AC8CC49880708FA9B378E3C4F3A9060BEE67CF9A4",
    "A4A695811051907E162753B56B0F6B410DBA74D8A84B2A14B3144E0EF1284754",
    "FD17ED950D5965B4B9DD46582DB1178D169C6BC465B0D6FF9CA3928FEF5B9AE4",
    "E418FC15E83EBEA0F87FA9FF5EED70050DED2849F47BF959D956850CE929851F",
    "0D8115F635B105EE2E4E15D04B2454BF6F4FADF034B10403119CD8E3B92FCC5B"
);

#[derive(Debug, Error)]
pub enum AuthError {
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Mtproto(#[from] MtprotoError),
    #[error(transparent)]
    Crypto(#[from] CryptoError),
    #[error(transparent)]
    Tl(#[from] crate::tl::TlError),
    #[error("security check failed: {0}")]
    Security(&'static str),
    #[error("unknown server RSA fingerprints")]
    UnknownFingerprints,
    #[error("server rejected DH parameters")]
    ServerDhParamsFail,
    #[error("DH generation requires retry")]
    DhGenRetry,
    #[error("DH generation failed")]
    DhGenFail,
    #[error("invalid integer encoding")]
    InvalidInteger,
}

#[derive(Clone)]
pub struct AuthKey {
    pub key: [u8; 256],
    pub key_id: [u8; 8],
    pub server_salt: i64,
    pub server_time: i64,
}

impl std::fmt::Debug for AuthKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AuthKey")
            .field("key_id", &self.key_id)
            .field("server_time", &self.server_time)
            .finish_non_exhaustive()
    }
}

fn sha1(parts: &[&[u8]]) -> [u8; 20] {
    let mut h = Sha1::new();
    for part in parts {
        h.update(part);
    }
    h.finalize().into()
}

async fn invoke_plain<T: TlObject>(
    transport: &mut TcpTransport,
    query: &T,
) -> Result<Vec<u8>, AuthError> {
    let body = query.object_vec();
    transport
        .send(&plaintext_message(next_msg_id(), &body))
        .await?;
    let packet = transport.recv().await?;
    let (_, response) = parse_plaintext_message(&packet)?;
    Ok(response)
}

fn read_response<T: TlRead>(bytes: &[u8]) -> Result<T, AuthError> {
    let mut cur = bytes;
    Ok(T::read_body(&mut cur)?)
}

pub async fn create_auth_key(
    host: &str,
    port: u16,
    mode: TransportMode,
) -> Result<AuthKey, AuthError> {
    create_auth_key_optional_proxy(host, port, mode, None).await
}

pub async fn create_auth_key_with_proxy(
    host: &str,
    port: u16,
    mode: TransportMode,
    proxy: &ProxyConfig,
) -> Result<AuthKey, AuthError> {
    create_auth_key_optional_proxy(host, port, mode, Some(proxy)).await
}

async fn create_auth_key_optional_proxy(
    host: &str,
    port: u16,
    mode: TransportMode,
    proxy: Option<&ProxyConfig>,
) -> Result<AuthKey, AuthError> {
    let mut last_error = None;
    for _ in 0..5 {
        match create_auth_key_once(host, port, mode, proxy).await {
            Ok(key) => return Ok(key),
            Err(err @ AuthError::Security(_)) => return Err(err),
            Err(err) => last_error = Some(err),
        }
    }
    Err(last_error.expect("retry loop always records an error"))
}

async fn create_auth_key_once(
    host: &str,
    port: u16,
    mode: TransportMode,
    proxy: Option<&ProxyConfig>,
) -> Result<AuthKey, AuthError> {
    let mut transport = if let Some(proxy) = proxy {
        TcpTransport::connect_with_proxy(host, port, mode, proxy).await?
    } else {
        TcpTransport::connect(host, port, mode).await?
    };

    let nonce = random_bytes::<16>();
    let res_pq_bytes = invoke_plain(&mut transport, &functions::ReqPqMulti { nonce }).await?;
    let res_pq = match read_response::<types::ResPQ>(&res_pq_bytes)? {
        types::ResPQ::ResPQ(value) => value,
    };
    if res_pq.nonce != nonce {
        return Err(AuthError::Security("res_pq nonce mismatch"));
    }

    let fingerprint = res_pq
        .server_public_key_fingerprints
        .iter()
        .copied()
        .find(|fp| super::crypto::server_public_key(*fp).is_some())
        .ok_or(AuthError::UnknownFingerprints)?;

    let pq_int = u64::from_be_bytes(
        res_pq
            .pq
            .0
            .as_slice()
            .try_into()
            .map_err(|_| AuthError::InvalidInteger)?,
    );
    let (p, q) = factor_pq(pq_int);
    if p == 1 || q == 1 || p == q || p.checked_mul(q) != Some(pq_int) {
        return Err(AuthError::Security("invalid pq factorization"));
    }

    let new_nonce = random_bytes::<32>();
    let inner = types::ctor::PQInnerData {
        pq: res_pq.pq.clone(),
        p: TlBytes((p as u32).to_be_bytes().to_vec()),
        q: TlBytes((q as u32).to_be_bytes().to_vec()),
        nonce,
        server_nonce: res_pq.server_nonce,
        new_nonce,
    };
    let inner_bytes = inner.object_vec();
    let hash = sha1(&[&inner_bytes]);
    let padding_len = (255 - ((inner_bytes.len() + 20) % 255)) % 255;
    let mut rsa_plain = Vec::with_capacity(20 + inner_bytes.len() + padding_len);
    rsa_plain.extend_from_slice(&hash);
    rsa_plain.extend_from_slice(&inner_bytes);
    if padding_len != 0 {
        let mut padding = vec![0u8; padding_len];
        rand::RngCore::fill_bytes(&mut rand::rng(), &mut padding);
        rsa_plain.extend_from_slice(&padding);
    }
    let encrypted_data = rsa_encrypt_unpadded(&rsa_plain, fingerprint)?;

    let dh_params_bytes = invoke_plain(
        &mut transport,
        &functions::ReqDHParams {
            nonce,
            server_nonce: res_pq.server_nonce,
            p: TlBytes((p as u32).to_be_bytes().to_vec()),
            q: TlBytes((q as u32).to_be_bytes().to_vec()),
            public_key_fingerprint: fingerprint,
            encrypted_data: TlBytes(encrypted_data.to_vec()),
        },
    )
    .await?;
    let dh_params = match read_response::<types::ServerDHParams>(&dh_params_bytes)? {
        types::ServerDHParams::ServerDHParamsOk(value) => value,
        types::ServerDHParams::ServerDHParamsFail(_) => return Err(AuthError::ServerDhParamsFail),
    };
    if dh_params.nonce != nonce || dh_params.server_nonce != res_pq.server_nonce {
        return Err(AuthError::Security("server_dh_params nonce mismatch"));
    }

    let server_nonce = res_pq.server_nonce;
    let key1 = sha1(&[&new_nonce, &server_nonce]);
    let key2 = sha1(&[&server_nonce, &new_nonce]);
    let mut tmp_key = [0u8; 32];
    tmp_key[..20].copy_from_slice(&key1);
    tmp_key[20..].copy_from_slice(&key2[..12]);

    let mut tmp_iv = [0u8; 32];
    tmp_iv[..8].copy_from_slice(&key2[12..]);
    tmp_iv[8..28].copy_from_slice(&sha1(&[&new_nonce, &new_nonce]));
    tmp_iv[28..].copy_from_slice(&new_nonce[..4]);

    let answer_with_hash = ige256_decrypt(&dh_params.encrypted_answer.0, &tmp_key, &tmp_iv)?;
    if answer_with_hash.len() < 20 {
        return Err(AuthError::Security("short decrypted DH answer"));
    }
    let mut answer_cur = &answer_with_hash[20..];
    let server_inner = match types::ServerDHInnerData::read_body(&mut answer_cur)? {
        types::ServerDHInnerData::ServerDHInnerData(value) => value,
    };
    if server_inner.nonce != nonce || server_inner.server_nonce != server_nonce {
        return Err(AuthError::Security("server_dh_inner_data nonce mismatch"));
    }
    let server_inner_bytes = server_inner.object_vec();
    if answer_with_hash[..20] != sha1(&[&server_inner_bytes]) {
        return Err(AuthError::Security("server_dh_inner_data sha1 mismatch"));
    }

    let dh_prime = BigUint::from_bytes_be(&server_inner.dh_prime.0);
    let expected_prime =
        BigUint::from_str_radix(CURRENT_DH_PRIME_HEX, 16).map_err(|_| AuthError::InvalidInteger)?;
    if dh_prime != expected_prime {
        return Err(AuthError::Security("unexpected DH prime"));
    }
    let g = BigUint::from(server_inner.g as u64);
    let g_a = BigUint::from_bytes_be(&server_inner.g_a.0);
    validate_dh_value(&g_a, &dh_prime)?;
    if g <= BigUint::one() || g >= &dh_prime - BigUint::one() {
        return Err(AuthError::Security("invalid DH generator"));
    }

    sync_time(server_inner.server_time as i64);

    let b_bytes = random_bytes::<256>();
    let b = BigUint::from_bytes_be(&b_bytes);
    let g_b_int = g.modpow(&b, &dh_prime);
    validate_dh_value(&g_b_int, &dh_prime)?;
    let g_b = bigint_to_256_be(&g_b_int).to_vec();

    let client_inner = types::ctor::ClientDHInnerData {
        nonce,
        server_nonce,
        retry_id: 0,
        g_b: TlBytes(g_b),
    };
    let client_inner_bytes = client_inner.object_vec();
    let client_hash = sha1(&[&client_inner_bytes]);
    let padding_len = (16 - ((client_inner_bytes.len() + 20) % 16)) % 16;
    let mut encrypted_plain = Vec::with_capacity(20 + client_inner_bytes.len() + padding_len);
    encrypted_plain.extend_from_slice(&client_hash);
    encrypted_plain.extend_from_slice(&client_inner_bytes);
    if padding_len != 0 {
        let mut padding = vec![0u8; padding_len];
        rand::RngCore::fill_bytes(&mut rand::rng(), &mut padding);
        encrypted_plain.extend_from_slice(&padding);
    }
    let encrypted_client = ige256_encrypt(&encrypted_plain, &tmp_key, &tmp_iv)?;

    let answer_bytes = invoke_plain(
        &mut transport,
        &functions::SetClientDHParams {
            nonce,
            server_nonce,
            encrypted_data: TlBytes(encrypted_client),
        },
    )
    .await?;
    let answer = read_response::<types::SetClientDHParamsAnswer>(&answer_bytes)?;

    let auth_key = bigint_to_256_be(&g_a.modpow(&b, &dh_prime));
    let answer_fields = match answer {
        types::SetClientDHParamsAnswer::DhGenOk(value) => value,
        types::SetClientDHParamsAnswer::DhGenRetry(_) => return Err(AuthError::DhGenRetry),
        types::SetClientDHParamsAnswer::DhGenFail(_) => return Err(AuthError::DhGenFail),
    };
    if answer_fields.nonce != nonce || answer_fields.server_nonce != server_nonce {
        return Err(AuthError::Security("dh_gen_ok nonce mismatch"));
    }
    let auth_key_aux_hash = sha1(&[&auth_key]);
    let expected_hash = sha1(&[&new_nonce, &[1u8], &auth_key_aux_hash[..8]]);
    if answer_fields.new_nonce_hash1 != expected_hash[4..20] {
        return Err(AuthError::Security("new_nonce_hash1 mismatch"));
    }

    let mut salt_bytes = [0u8; 8];
    for i in 0..8 {
        salt_bytes[i] = new_nonce[i] ^ server_nonce[i];
    }
    let server_salt = i64::from_le_bytes(salt_bytes);
    Ok(AuthKey {
        key: auth_key,
        key_id: super::mtproto2::auth_key_id(&auth_key),
        server_salt,
        server_time: server_inner.server_time as i64,
    })
}

fn validate_dh_value(value: &BigUint, prime: &BigUint) -> Result<(), AuthError> {
    let one = BigUint::one();
    let lower = BigUint::one() << (2048 - 64);
    if value <= &one || value >= &(prime - &one) {
        return Err(AuthError::Security("DH value outside basic range"));
    }
    if value <= &lower || value >= &(prime - lower) {
        return Err(AuthError::Security("DH value outside hardened range"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_key_debug_redacts_key_material() {
        let key = AuthKey {
            key: [211u8; 256],
            key_id: [1u8; 8],
            server_salt: 2,
            server_time: 3,
        };
        let debug = format!("{key:?}");
        assert!(debug.contains("key_id"));
        assert!(!debug.contains("211, 211"));
    }
}
