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

//! Telegram TL runtime used by auragram's generated schema.

pub mod error;
pub mod generated;
pub mod primitives;

pub use error::{TlError, TlResult};

/// Cursor over a TL byte slice.
pub type TlCursor<'a> = &'a mut &'a [u8];

/// Types that can be serialized without necessarily carrying a constructor id.
pub trait TlWrite {
    fn write_body(&self, out: &mut Vec<u8>);

    fn write_vec(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write_body(&mut out);
        out
    }
}

/// Types that can be deserialized from a body with no leading constructor id.
pub trait TlRead: Sized {
    fn read_body(cur: &mut &[u8]) -> TlResult<Self>;
}

/// A TL constructor or RPC function.
pub trait TlObject: TlWrite {
    const CONSTRUCTOR_ID: u32;

    fn write_object(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&Self::CONSTRUCTOR_ID.to_le_bytes());
        self.write_body(out);
    }

    fn object_vec(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        self.write_object(&mut out);
        out
    }
}

/// A polymorphic TL type whose serialized form starts with a constructor id.
pub trait TlReadObject: Sized {
    fn read_object(cur: &mut &[u8]) -> TlResult<Self>;
}

pub fn take<'a>(cur: &mut &'a [u8], n: usize) -> TlResult<&'a [u8]> {
    if cur.len() < n {
        return Err(TlError::UnexpectedEof {
            needed: n,
            remaining: cur.len(),
        });
    }
    let (head, tail) = cur.split_at(n);
    *cur = tail;
    Ok(head)
}
