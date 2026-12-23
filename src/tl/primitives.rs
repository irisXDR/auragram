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

use super::{TlError, TlObject, TlRead, TlResult, TlWrite, take};

pub const BOOL_FALSE: u32 = 0xbc799737;
pub const BOOL_TRUE: u32 = 0x997275b5;
pub const VECTOR: u32 = 0x1cb5c415;

pub type Int128 = [u8; 16];
pub type Int256 = [u8; 32];

macro_rules! impl_int {
    ($ty:ty, $len:expr) => {
        impl TlWrite for $ty {
            fn write_body(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_le_bytes());
            }
        }
        impl TlRead for $ty {
            fn read_body(cur: &mut &[u8]) -> TlResult<Self> {
                let bytes = take(cur, $len)?;
                let mut arr = [0u8; $len];
                arr.copy_from_slice(bytes);
                Ok(Self::from_le_bytes(arr))
            }
        }
    };
}

impl_int!(i32, 4);
impl_int!(i64, 8);
impl_int!(u32, 4);
impl_int!(u64, 8);

impl TlWrite for f64 {
    fn write_body(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl TlRead for f64 {
    fn read_body(cur: &mut &[u8]) -> TlResult<Self> {
        let bytes = take(cur, 8)?;
        let mut arr = [0u8; 8];
        arr.copy_from_slice(bytes);
        Ok(Self::from_le_bytes(arr))
    }
}

impl TlWrite for bool {
    fn write_body(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(if *self { BOOL_TRUE } else { BOOL_FALSE }).to_le_bytes());
    }
}

impl TlRead for bool {
    fn read_body(cur: &mut &[u8]) -> TlResult<Self> {
        let id = u32::read_body(cur)?;
        match id {
            BOOL_TRUE => Ok(true),
            BOOL_FALSE => Ok(false),
            actual => Err(TlError::InvalidConstructor {
                actual,
                expected: BOOL_TRUE,
            }),
        }
    }
}

/// Raw TL `bytes` value. Length and padding are handled by the implementation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct TlBytes(pub Vec<u8>);

impl From<Vec<u8>> for TlBytes {
    fn from(value: Vec<u8>) -> Self {
        Self(value)
    }
}

impl From<&[u8]> for TlBytes {
    fn from(value: &[u8]) -> Self {
        Self(value.to_vec())
    }
}

impl TlWrite for TlBytes {
    fn write_body(&self, out: &mut Vec<u8>) {
        write_bytes_payload(&self.0, out);
    }
}

impl TlRead for TlBytes {
    fn read_body(cur: &mut &[u8]) -> TlResult<Self> {
        read_bytes_payload(cur).map(TlBytes)
    }
}

impl TlWrite for String {
    fn write_body(&self, out: &mut Vec<u8>) {
        write_bytes_payload(self.as_bytes(), out);
    }
}

impl TlRead for String {
    fn read_body(cur: &mut &[u8]) -> TlResult<Self> {
        String::from_utf8(read_bytes_payload(cur)?).map_err(|_| TlError::InvalidUtf8)
    }
}

pub fn write_bytes_payload(bytes: &[u8], out: &mut Vec<u8>) {
    let len = bytes.len();
    if len <= 253 {
        out.push(len as u8);
    } else {
        out.push(254);
        out.extend_from_slice(&(len as u32).to_le_bytes()[..3]);
    }
    out.extend_from_slice(bytes);
    let total = (if len <= 253 { 1 } else { 4 }) + len;
    let padding = (4 - total % 4) % 4;
    out.extend(std::iter::repeat_n(0, padding));
}

pub fn read_bytes_payload(cur: &mut &[u8]) -> TlResult<Vec<u8>> {
    let first = take(cur, 1)?[0];
    let (len, len_len) = if first == 254 {
        let raw = take(cur, 3)?;
        (
            usize::from(raw[0]) | usize::from(raw[1]) << 8 | usize::from(raw[2]) << 16,
            4,
        )
    } else {
        (usize::from(first), 1)
    };
    let bytes = take(cur, len)?.to_vec();
    let padding = (4 - (len_len + len) % 4) % 4;
    take(cur, padding)?;
    Ok(bytes)
}

impl TlWrite for Int128 {
    fn write_body(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self);
    }
}

impl TlRead for Int128 {
    fn read_body(cur: &mut &[u8]) -> TlResult<Self> {
        let mut out = [0u8; 16];
        out.copy_from_slice(take(cur, 16)?);
        Ok(out)
    }
}

impl TlWrite for Int256 {
    fn write_body(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self);
    }
}

impl TlRead for Int256 {
    fn read_body(cur: &mut &[u8]) -> TlResult<Self> {
        let mut out = [0u8; 32];
        out.copy_from_slice(take(cur, 32)?);
        Ok(out)
    }
}

pub fn write_vector_header(len: usize, out: &mut Vec<u8>) {
    out.extend_from_slice(&VECTOR.to_le_bytes());
    out.extend_from_slice(&(len as i32).to_le_bytes());
}

pub fn read_vector_header(cur: &mut &[u8]) -> TlResult<usize> {
    let actual = u32::read_body(cur)?;
    if actual != VECTOR {
        return Err(TlError::InvalidConstructor {
            actual,
            expected: VECTOR,
        });
    }
    let len = i32::read_body(cur)?;
    if len < 0 {
        return Err(TlError::InvalidVectorLength(len));
    }
    Ok(len as usize)
}

impl<T: TlWrite> TlWrite for Vec<T> {
    fn write_body(&self, out: &mut Vec<u8>) {
        write_vector_header(self.len(), out);
        for item in self {
            item.write_body(out);
        }
    }
}

impl<T: TlRead> TlRead for Vec<T> {
    fn read_body(cur: &mut &[u8]) -> TlResult<Self> {
        let len = read_vector_header(cur)?;
        let mut out = Vec::with_capacity(len.min(1_000_000));
        for _ in 0..len {
            out.push(T::read_body(cur)?);
        }
        Ok(out)
    }
}

impl<T: TlWrite> TlWrite for Box<T> {
    fn write_body(&self, out: &mut Vec<u8>) {
        (**self).write_body(out);
    }
}

impl<T: TlRead> TlRead for Box<T> {
    fn read_body(cur: &mut &[u8]) -> TlResult<Self> {
        T::read_body(cur).map(Box::new)
    }
}

/// A length-delimited raw object payload, useful while migrating callers to
/// fully typed generated objects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawObject {
    pub constructor_id: u32,
    pub body: Vec<u8>,
}

impl TlObject for RawObject {
    const CONSTRUCTOR_ID: u32 = 0;
}

impl TlWrite for RawObject {
    fn write_body(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.body);
    }
}
