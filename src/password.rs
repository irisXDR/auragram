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

use crate::tl::generated::types;
use crate::tl::primitives::TlBytes;
use num_bigint::BigUint;
use num_traits::Zero;
use rand::RngCore;
use sha2::{Digest, Sha256};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PasswordError {
    #[error("unsupported password KDF algorithm")]
    UnsupportedAlgorithm,
    #[error("password SRP fields are missing")]
    MissingSrpFields,
}

fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut h = Sha256::new();
    for part in parts {
        h.update(part);
    }
    h.finalize().into()
}

fn xor(a: [u8; 32], b: [u8; 32]) -> [u8; 32] {
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = a[i] ^ b[i];
    }
    out
}

fn bigint(bytes: &[u8]) -> BigUint {
    BigUint::from_bytes_be(bytes)
}

fn bytes(value: &BigUint) -> Vec<u8> {
    value.to_bytes_be()
}

/// SRP values are fixed-width 256-byte big-endian in Telegram's protocol
/// (pyroblack's itob is `i.to_bytes(256, "big")` — k, the M1 inputs and the
/// transmitted A all use the padded form; minimal-length encoding makes the
/// server compute a different M1 and reject correct passwords).
fn bytes256(value: &BigUint) -> Vec<u8> {
    let raw = value.to_bytes_be();
    if raw.len() >= 256 {
        return raw;
    }
    let mut padded = vec![0u8; 256 - raw.len()];
    padded.extend_from_slice(&raw);
    padded
}

fn password_hash(
    algo: &types::ctor::PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow,
    password: &str,
) -> [u8; 32] {
    let hash1 = sha256(&[&algo.salt1.0, password.as_bytes(), &algo.salt1.0]);
    let hash2 = sha256(&[&algo.salt2.0, &hash1, &algo.salt2.0]);
    let mut hash3 = [0u8; 64];
    pbkdf2::pbkdf2_hmac::<sha2::Sha512>(&hash2, &algo.salt1.0, 100_000, &mut hash3);
    sha256(&[&algo.salt2.0, &hash3, &algo.salt2.0])
}

pub fn compute_password_check(
    password_state: &types::ctor::AccountPassword,
    password: &str,
) -> Result<types::InputCheckPasswordSRP, PasswordError> {
    let Some(algo) = password_state.current_algo.as_deref() else {
        return Err(PasswordError::MissingSrpFields);
    };
    let types::PasswordKdfAlgo::PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow(
        algo,
    ) = algo
    else {
        return Err(PasswordError::UnsupportedAlgorithm);
    };
    let (Some(srp_b), Some(srp_id)) = (&password_state.srp__b, password_state.srp_id) else {
        return Err(PasswordError::MissingSrpFields);
    };

    let p_bytes = algo.p.0.clone();
    let p = bigint(&p_bytes);
    let g = BigUint::from(algo.g as u32);
    let g_bytes = bytes256(&g);
    let b_bytes = srp_b.0.clone();
    let b = bigint(&b_bytes);
    let x_bytes = password_hash(algo, password);
    let x = bigint(&x_bytes);
    let g_x = g.modpow(&x, &p);
    let k = bigint(&sha256(&[&p_bytes, &g_bytes]));
    let kg_x = (k * g_x) % &p;

    let (a_bytes, a_random, u) = loop {
        let mut random = [0u8; 256];
        rand::rng().fill_bytes(&mut random);
        let a = bigint(&random);
        let a_pub = g.modpow(&a, &p);
        let a_pub_bytes = bytes256(&a_pub);
        let u = bigint(&sha256(&[&a_pub_bytes, &b_bytes]));
        if !u.is_zero() {
            break (a_pub_bytes, a, u);
        }
    };

    let g_b = if b >= kg_x {
        (b - kg_x) % &p
    } else {
        (&p + b - kg_x) % &p
    };
    let ux = u * x;
    let exponent = a_random + ux;
    let s = g_b.modpow(&exponent, &p);
    let s_bytes = bytes256(&s);
    let k_bytes = sha256(&[&s_bytes]);
    let m1 = sha256(&[
        &xor(sha256(&[&p_bytes]), sha256(&[&g_bytes])),
        &sha256(&[&algo.salt1.0]),
        &sha256(&[&algo.salt2.0]),
        &a_bytes,
        &b_bytes,
        &k_bytes,
    ]);

    Ok(types::InputCheckPasswordSRP::InputCheckPasswordSRP(
        types::ctor::InputCheckPasswordSRP {
            srp_id,
            a: TlBytes(a_bytes),
            m1: TlBytes(m1.to_vec()),
        },
    ))
}

/// The empty-password check for accounts without 2FA yet.
pub fn empty_password_check() -> types::InputCheckPasswordSRP {
    types::InputCheckPasswordSRP::InputCheckPasswordEmpty(types::ctor::InputCheckPasswordEmpty {})
}

/// Build `account.PasswordInputSettings` for setting/removing 2FA.
/// `current_algo` must come from the live `account.Password` state — the
/// group constants (g, p) are per-account. `new_password: None` removes 2FA.
pub fn build_new_settings(
    current_algo: Option<&types::PasswordKdfAlgo>,
    new_password: Option<&str>,
    hint: &str,
) -> Result<types::AccountPasswordInputSettings, PasswordError> {
    use rand::RngCore;

    let (new_algo, new_hash) = match new_password {
        Some(password) => {
            let types::PasswordKdfAlgo::PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow(
                current,
            ) = current_algo.ok_or(PasswordError::MissingSrpFields)?
            else {
                return Err(PasswordError::UnsupportedAlgorithm);
            };
            let mut salt1 = vec![0u8; 32];
            let mut salt2 = vec![0u8; 32];
            rand::rng().fill_bytes(&mut salt1);
            rand::rng().fill_bytes(&mut salt2);
            let algo = types::ctor::PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow {
                salt1: TlBytes(salt1),
                salt2: TlBytes(salt2),
                g: current.g,
                p: current.p.clone(),
            };
            let hash = password_hash(&algo, password);
            (
                Some(types::PasswordKdfAlgo::PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow(
                    algo,
                )),
                Some(TlBytes(hash.to_vec())),
            )
        }
        None => (None, None),
    };
    Ok(types::AccountPasswordInputSettings::AccountPasswordInputSettings(
        types::ctor::AccountPasswordInputSettings {
            new_algo: new_algo.map(Box::new),
            new_password_hash: new_hash,
            hint: Some(hint.to_string()),
            email: None,
            new_secure_settings: None,
        },
    ))
}
