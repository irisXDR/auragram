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

use thiserror::Error;

pub type TlResult<T> = Result<T, TlError>;

#[derive(Debug, Error)]
pub enum TlError {
    #[error("unexpected end of TL data: needed {needed} bytes, have {remaining}")]
    UnexpectedEof { needed: usize, remaining: usize },
    #[error("unknown constructor 0x{0:08x} for {1}")]
    UnknownConstructor(u32, &'static str),
    #[error("invalid constructor 0x{actual:08x}, expected 0x{expected:08x}")]
    InvalidConstructor { actual: u32, expected: u32 },
    #[error("invalid TL string/bytes length")]
    InvalidLength,
    #[error("invalid UTF-8 string")]
    InvalidUtf8,
    #[error("invalid vector length {0}")]
    InvalidVectorLength(i32),
    #[error("trailing bytes after TL object: {0}")]
    TrailingBytes(usize),
}
