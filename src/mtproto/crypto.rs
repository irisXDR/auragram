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

use aes::Aes256;
use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit, generic_array::GenericArray};
use num_bigint::BigUint;
use num_traits::{Num, One, Zero};
use rand::RngCore;
use sha2::{Digest, Sha256};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CryptoError {
    #[error("invalid key/iv/data length")]
    InvalidLength,
    #[error("unknown RSA public key fingerprint {0}")]
    UnknownFingerprint(i64),
    #[error("invalid RSA input")]
    InvalidRsaInput,
}

pub fn xor_into(a: &mut [u8], b: &[u8]) {
    debug_assert_eq!(a.len(), b.len());
    for (x, y) in a.iter_mut().zip(b) {
        *x ^= *y;
    }
}

pub fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut h = Sha256::new();
    for part in parts {
        h.update(part);
    }
    h.finalize().into()
}

/// AES-256 IGE encryption as specified by MTProto.
pub fn ige256_encrypt(data: &[u8], key: &[u8; 32], iv: &[u8; 32]) -> Result<Vec<u8>, CryptoError> {
    if data.len() % 16 != 0 {
        return Err(CryptoError::InvalidLength);
    }
    let cipher = Aes256::new_from_slice(key).map_err(|_| CryptoError::InvalidLength)?;
    let mut out = Vec::with_capacity(data.len());
    let mut iv1 = [0u8; 16];
    let mut iv2 = [0u8; 16];
    iv1.copy_from_slice(&iv[..16]);
    iv2.copy_from_slice(&iv[16..]);

    for chunk in data.chunks_exact(16) {
        let mut x = [0u8; 16];
        x.copy_from_slice(chunk);
        xor_into(&mut x, &iv1);
        let mut block = GenericArray::clone_from_slice(&x);
        cipher.encrypt_block(&mut block);
        let mut encrypted = [0u8; 16];
        encrypted.copy_from_slice(&block);
        xor_into(&mut encrypted, &iv2);
        iv1 = encrypted;
        iv2.copy_from_slice(chunk);
        out.extend_from_slice(&encrypted);
    }
    Ok(out)
}

pub fn ige256_encrypt_inplace(
    data: &mut [u8],
    key: &[u8; 32],
    iv: &[u8; 32],
) -> Result<(), CryptoError> {
    if data.len() % 16 != 0 {
        return Err(CryptoError::InvalidLength);
    }
    let cipher = Aes256::new_from_slice(key).map_err(|_| CryptoError::InvalidLength)?;
    let mut iv1 = [0u8; 16];
    let mut iv2 = [0u8; 16];
    iv1.copy_from_slice(&iv[..16]);
    iv2.copy_from_slice(&iv[16..]);

    for chunk in data.chunks_exact_mut(16) {
        let original = <[u8; 16]>::try_from(&chunk[..]).expect("block length");
        xor_into(chunk, &iv1);
        let mut block = GenericArray::clone_from_slice(&chunk[..]);
        cipher.encrypt_block(&mut block);
        chunk.copy_from_slice(&block);
        xor_into(chunk, &iv2);
        iv1.copy_from_slice(chunk);
        iv2 = original;
    }
    Ok(())
}

/// AES-256 IGE decryption as specified by MTProto.
pub fn ige256_decrypt(data: &[u8], key: &[u8; 32], iv: &[u8; 32]) -> Result<Vec<u8>, CryptoError> {
    if data.len() % 16 != 0 {
        return Err(CryptoError::InvalidLength);
    }
    let cipher = Aes256::new_from_slice(key).map_err(|_| CryptoError::InvalidLength)?;
    let mut out = Vec::with_capacity(data.len());
    let mut iv1 = [0u8; 16];
    let mut iv2 = [0u8; 16];
    iv1.copy_from_slice(&iv[..16]);
    iv2.copy_from_slice(&iv[16..]);

    for chunk in data.chunks_exact(16) {
        let mut x = [0u8; 16];
        x.copy_from_slice(chunk);
        xor_into(&mut x, &iv2);
        let mut block = GenericArray::clone_from_slice(&x);
        cipher.decrypt_block(&mut block);
        let mut plain = [0u8; 16];
        plain.copy_from_slice(&block);
        xor_into(&mut plain, &iv1);
        iv2 = plain;
        iv1.copy_from_slice(chunk);
        out.extend_from_slice(&plain);
    }
    Ok(out)
}

pub fn ige256_decrypt_inplace(
    data: &mut [u8],
    key: &[u8; 32],
    iv: &[u8; 32],
) -> Result<(), CryptoError> {
    if data.len() % 16 != 0 {
        return Err(CryptoError::InvalidLength);
    }
    let cipher = Aes256::new_from_slice(key).map_err(|_| CryptoError::InvalidLength)?;
    let mut iv1 = [0u8; 16];
    let mut iv2 = [0u8; 16];
    iv1.copy_from_slice(&iv[..16]);
    iv2.copy_from_slice(&iv[16..]);

    for chunk in data.chunks_exact_mut(16) {
        let original = <[u8; 16]>::try_from(&chunk[..]).expect("block length");
        xor_into(chunk, &iv2);
        let mut block = GenericArray::clone_from_slice(&chunk[..]);
        cipher.decrypt_block(&mut block);
        chunk.copy_from_slice(&block);
        xor_into(chunk, &iv1);
        iv1 = original;
        iv2.copy_from_slice(chunk);
    }
    Ok(())
}

/// Stateful AES-256 CTR using Telegram's counter/state layout.
#[derive(Clone)]
pub struct Ctr256 {
    cipher: Aes256,
    iv: [u8; 16],
    state: usize,
    chunk: [u8; 16],
}

impl Ctr256 {
    pub fn new(key: &[u8; 32], iv: [u8; 16]) -> Self {
        let cipher = Aes256::new_from_slice(key).expect("validated key length");
        let mut block = GenericArray::clone_from_slice(&iv);
        cipher.encrypt_block(&mut block);
        let mut chunk = [0u8; 16];
        chunk.copy_from_slice(&block);
        Self {
            cipher,
            iv,
            state: 0,
            chunk,
        }
    }

    pub fn apply(&mut self, data: &mut [u8]) {
        for byte in data {
            if self.state == 16 {
                self.increment_iv();
                let mut block = GenericArray::clone_from_slice(&self.iv);
                self.cipher.encrypt_block(&mut block);
                self.chunk.copy_from_slice(&block);
                self.state = 0;
            }
            *byte ^= self.chunk[self.state];
            self.state += 1;
        }
    }

    fn increment_iv(&mut self) {
        for byte in self.iv.iter_mut().rev() {
            let (next, carry) = byte.overflowing_add(1);
            *byte = next;
            if !carry {
                break;
            }
        }
    }
}

pub struct RsaPublicKey {
    pub modulus_hex: &'static str,
    pub exponent: u64,
}

pub fn server_public_key(fingerprint: i64) -> Option<RsaPublicKey> {
    let modulus_hex = match fingerprint {
        -4344800451088585951 => Some(concat!(
            "C150023E2F70DB7985DED064759CFECF0AF328E69A41DAF4D6F01B538135A6F9",
            "1F8F8B2A0EC9BA9720CE352EFCF6C5680FFC424BD634864902DE0B4BD6D49F4E",
            "580230E3AE97D95C8B19442B3C0A10D8F5633FECEDD6926A7F6DAB0DDB7D457F",
            "9EA81B8465FCD6FFFEED114011DF91C059CAEDAF97625F6C96ECC74725556934",
            "EF781D866B34F011FCE4D835A090196E9A5F0E4449AF7EB697DDB9076494CA5F",
            "81104A305B6DD27665722C46B60E5DF680FB16B210607EF217652E60236C255F",
            "6A28315F4083A96791D7214BF64C1DF4FD0DB1944FB26A2A57031B32EEE64AD1",
            "5A8BA68885CDE74A5BFC920F6ABF59BA5C75506373E7130F9042DA922179251F"
        )),
        847625836280919973 => Some(concat!(
            "AEEC36C8FFC109CB099624685B97815415657BD76D8C9C3E398103D7AD16C9BB",
            "A6F525ED0412D7AE2C2DE2B44E77D72CBF4B7438709A4E646A05C43427C7F184",
            "DEBF72947519680E651500890C6832796DD11F772C25FF8F576755AFE055B0A3",
            "752C696EB7D8DA0D8BE1FAF38C9BDD97CE0A77D3916230C4032167100EDD0F9E",
            "7A3A9B602D04367B689536AF0D64B613CCBA7962939D3B57682BEB6DAE5B6081",
            "30B2E52ACA78BA023CF6CE806B1DC49C72CF928A7199D22E3D7AC84E47BC9427",
            "D0236945D10DBD15177BAB413FBF0EDFDA09F014C7A7DA088DDE9759702CA760",
            "AF2B8E4E97CC055C617BD74C3D97008635B98DC4D621B4891DA9FB0473047927"
        )),
        1562291298945373506 => Some(concat!(
            "BDF2C77D81F6AFD47BD30F29AC76E55ADFE70E487E5E48297E5A9055C9C07D2B",
            "93B4ED3994D3ECA5098BF18D978D54F8B7C713EB10247607E69AF9EF44F38E28",
            "F8B439F257A11572945CC0406FE3F37BB92B79112DB69EEDF2DC71584A661638",
            "EA5BECB9E23585074B80D57D9F5710DD30D2DA940E0ADA2F1B878397DC1A72B5",
            "CE2531B6F7DD158E09C828D03450CA0FF8A174DEACEBCAA22DDE84EF66AD370F",
            "259D18AF806638012DA0CA4A70BAA83D9C158F3552BC9158E69BF332A45809E1",
            "C36905A5CAA12348DD57941A482131BE7B2355A5F4635374F3BD3DDF5FF925BF",
            "4809EE27C1E67D9120C5FE08A9DE458B1B4A3C5D0A428437F2BECA81F4E2D5FF"
        )),
        -5859577972006586033 => Some(concat!(
            "B3F762B739BE98F343EB1921CF0148CFA27FF7AF02B6471213FED9DAA0098976",
            "E667750324F1ABCEA4C31E43B7D11F1579133F2B3D9FE27474E462058884E5E1",
            "B123BE9CBBC6A443B2925C08520E7325E6F1A6D50E117EB61EA49D2534C8BB4D",
            "2AE4153FABE832B9EDF4C5755FDD8B19940B81D1D96CF433D19E6A22968A85DC",
            "80F0312F596BD2530C1CFB28B5FE019AC9BC25CD9C2A5D8A0F3A1C0C79BCCA52",
            "4D315B5E21B5C26B46BABE3D75D06D1CD33329EC782A0F22891ED1DB42A1D6C0",
            "DEA431428BC4D7AABDCF3E0EB6FDA4E23EB7733E7727E9A1915580796C55188D",
            "2596D2665AD1182BA7ABF15AAA5A8B779EA996317A20AE044B820BFF35B6E8A1"
        )),
        6491968696586960280 => Some(concat!(
            "BE6A71558EE577FF03023CFA17AAB4E6C86383CFF8A7AD38EDB9FAFE6F323F2D",
            "5106CBC8CAFB83B869CFFD1CCF121CD743D509E589E68765C96601E813DC5B9D",
            "FC4BE415C7A6526132D0035CA33D6D6075D4F535122A1CDFE017041F1088D141",
            "9F65C8E5490EE613E16DBF662698C0F54870F0475FA893FC41EB55B08FF1AC21",
            "1BC045DED31BE27D12C96D8D3CFC6A7AE8AA50BF2EE0F30ED507CC2581E3DEC5",
            "6DE94F5DC0A7ABEE0BE990B893F2887BD2C6310A1E0A9E3E38BD34FDED254150",
            "8DC102A9C9B4C95EFFD9DD2DFE96C29BE647D6C69D66CA500843CFAED6E44019",
            "6F1DBE0E2E22163C61CA48C79116FA77216726749A976A1C4B0944B5121E8C01"
        )),
        _ => None,
    }?;
    Some(RsaPublicKey {
        modulus_hex,
        exponent: 65537,
    })
}

/// RSA public-key encryption without padding. MTProto's authorization-key
/// exchange applies its own data+hash padding before this operation.
pub fn rsa_encrypt_unpadded(data: &[u8], fingerprint: i64) -> Result<[u8; 256], CryptoError> {
    if data.len() > 256 {
        return Err(CryptoError::InvalidRsaInput);
    }
    let key = server_public_key(fingerprint).ok_or(CryptoError::UnknownFingerprint(fingerprint))?;
    let modulus =
        BigUint::from_str_radix(key.modulus_hex, 16).map_err(|_| CryptoError::InvalidRsaInput)?;
    let input = BigUint::from_bytes_be(data);
    if input >= modulus {
        return Err(CryptoError::InvalidRsaInput);
    }
    let encrypted = input.modpow(&BigUint::from(key.exponent), &modulus);
    let bytes = encrypted.to_bytes_be();
    let mut out = [0u8; 256];
    out[256 - bytes.len()..].copy_from_slice(&bytes);
    Ok(out)
}

/// Factor a small semiprime using deterministic small-division followed by
/// Pollard-Rho. Telegram pq values are 64-bit, so this is normally immediate.
pub fn factor_pq(pq: u64) -> (u64, u64) {
    if pq % 2 == 0 {
        return ordered(2, pq / 2);
    }
    let mut d = 3u64;
    while d.saturating_mul(d) <= pq && d < 1_000_000 {
        if pq % d == 0 {
            return ordered(d, pq / d);
        }
        d += 2;
    }
    if is_probable_prime(pq) {
        return (1, pq);
    }
    let n = pollard_rho(pq);
    ordered(n, pq / n)
}

fn ordered(a: u64, b: u64) -> (u64, u64) {
    if a <= b { (a, b) } else { (b, a) }
}

fn is_probable_prime(n: u64) -> bool {
    if n < 2 {
        return false;
    }
    for p in [2u64, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37] {
        if n == p {
            return true;
        }
        if n % p == 0 {
            return false;
        }
    }
    let d = n - 1;
    let s = d.trailing_zeros();
    let d = d >> s;
    for a in [2u64, 325, 9375, 28178, 450775, 9780504, 1795265022] {
        if a % n == 0 {
            continue;
        }
        let mut x = modpow(a as u128, d as u128, n as u128) as u64;
        if x == 1 || x == n - 1 {
            continue;
        }
        let mut composite = true;
        for _ in 1..s {
            x = ((x as u128 * x as u128) % n as u128) as u64;
            if x == n - 1 {
                composite = false;
                break;
            }
        }
        if composite {
            return false;
        }
    }
    true
}

fn modpow(mut a: u128, mut e: u128, m: u128) -> u128 {
    let mut out = 1u128;
    while e != 0 {
        if e & 1 != 0 {
            out = out * a % m;
        }
        a = a * a % m;
        e >>= 1;
    }
    out
}

fn pollard_rho(n: u64) -> u64 {
    let mut rng = rand::rng();
    loop {
        let mut x = rng.next_u64() % (n - 2) + 2;
        let mut y = x;
        let c = rng.next_u64() % (n - 1) + 1;
        let mut d = 1u64;
        while d == 1 {
            x = ((x as u128 * x as u128 + c as u128) % n as u128) as u64;
            y = ((y as u128 * y as u128 + c as u128) % n as u128) as u64;
            y = ((y as u128 * y as u128 + c as u128) % n as u128) as u64;
            d = gcd(x.abs_diff(y), n);
        }
        if d != n {
            return d;
        }
    }
}

fn gcd(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

pub fn random_bytes<const N: usize>() -> [u8; N] {
    let mut out = [0u8; N];
    rand::rng().fill_bytes(&mut out);
    out
}

pub fn biguint_powmod(base: &BigUint, exponent: &BigUint, modulus: &BigUint) -> BigUint {
    base.modpow(exponent, modulus)
}

pub fn bigint_to_256_be(value: &BigUint) -> [u8; 256] {
    let bytes = value.to_bytes_be();
    let mut out = [0u8; 256];
    let copy = bytes.len().min(256);
    out[256 - copy..].copy_from_slice(&bytes[bytes.len() - copy..]);
    out
}

pub fn is_positive_dh_value(value: &BigUint, modulus: &BigUint) -> bool {
    !value.is_zero() && !value.is_one() && value < &(modulus - BigUint::one())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ige_roundtrip() {
        let key = random_bytes::<32>();
        let iv = random_bytes::<32>();
        let data = random_bytes::<1024>();
        let encrypted = ige256_encrypt(&data, &key, &iv).unwrap();
        assert_ne!(encrypted, data);
        assert_eq!(ige256_decrypt(&encrypted, &key, &iv).unwrap(), data);
    }

    #[test]
    fn ctr_roundtrip() {
        let key = random_bytes::<32>();
        let iv = random_bytes::<16>();
        let mut data = random_bytes::<1024>().to_vec();
        let original = data.clone();
        let mut enc = Ctr256::new(&key, iv);
        enc.apply(&mut data);
        assert_ne!(data, original);
        let mut dec = Ctr256::new(&key, iv);
        dec.apply(&mut data);
        assert_eq!(data, original);
    }

    #[test]
    fn factors_semiprime() {
        assert_eq!(factor_pq(17 * 31), (17, 31));
        assert_eq!(factor_pq(1_000_003 * 1_000_033), (1_000_003, 1_000_033));
    }
}
