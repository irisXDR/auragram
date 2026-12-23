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

use super::mtproto2::PlainMessage;
use crate::tl::primitives::read_bytes_payload;
use crate::tl::{TlRead, take};
use flate2::read::GzDecoder;
use std::io::Read;
use thiserror::Error;

pub const MSG_CONTAINER: u32 = 0x73f1f8dc;
pub const GZIP_PACKED: u32 = 0x3072cfa1;
pub const RPC_RESULT: u32 = 0xf35c6d01;
pub const RPC_ERROR: u32 = 0x2144ca19;
pub const MSGS_ACK: u32 = 0x62d6b459;
pub const BAD_MSG_NOTIFICATION: u32 = 0xa7eff811;
pub const BAD_SERVER_SALT: u32 = 0xedab447b;
pub const PONG: u32 = 0x347773c5;
pub const NEW_SESSION_CREATED: u32 = 0x9ec20908;
pub const FUTURE_SALTS: u32 = 0xae500895;

#[derive(Debug, Error)]
pub enum ServiceParseError {
    #[error(transparent)]
    Tl(#[from] crate::tl::TlError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("truncated service message")]
    Truncated,
}

#[derive(Debug, Clone)]
pub struct IncomingMessage {
    pub msg_id: i64,
    pub seq_no: i32,
    pub constructor_id: u32,
    pub body: Vec<u8>,
    pub service: ServiceBody,
}

#[derive(Debug, Clone)]
pub enum ServiceBody {
    RpcResult {
        req_msg_id: i64,
        result: Vec<u8>,
    },
    Pong {
        msg_id: i64,
        ping_id: i64,
    },
    BadMsgNotification {
        bad_msg_id: i64,
        error_code: i32,
    },
    BadServerSalt {
        bad_msg_id: i64,
        error_code: i32,
        new_server_salt: i64,
    },
    NewSessionCreated {
        server_salt: i64,
    },
    MsgsAck,
    FutureSalts {
        salts: Vec<FutureSalt>,
    },
    Other,
}

#[derive(Debug, Clone, Copy)]
pub struct FutureSalt {
    pub valid_since: i32,
    pub valid_until: i32,
    pub salt: i64,
}

fn read_i32(cur: &mut &[u8]) -> Result<i32, ServiceParseError> {
    if cur.len() < 4 {
        return Err(ServiceParseError::Truncated);
    }
    Ok(i32::from_le_bytes(take(cur, 4)?.try_into().unwrap()))
}

fn read_i64(cur: &mut &[u8]) -> Result<i64, ServiceParseError> {
    if cur.len() < 8 {
        return Err(ServiceParseError::Truncated);
    }
    Ok(i64::from_le_bytes(take(cur, 8)?.try_into().unwrap()))
}

fn read_u32(cur: &mut &[u8]) -> Result<u32, ServiceParseError> {
    if cur.len() < 4 {
        return Err(ServiceParseError::Truncated);
    }
    Ok(u32::from_le_bytes(take(cur, 4)?.try_into().unwrap()))
}

fn read_vector_count(cur: &mut &[u8]) -> Result<i32, ServiceParseError> {
    if read_u32(cur)? != crate::tl::primitives::VECTOR {
        return Err(ServiceParseError::Truncated);
    }
    read_i32(cur)
}

pub fn parse_future_salts_object(object: &[u8]) -> Result<Vec<FutureSalt>, ServiceParseError> {
    let mut cur = object;
    if read_u32(&mut cur)? != FUTURE_SALTS {
        return Err(ServiceParseError::Truncated);
    }
    let _req_msg_id = read_i64(&mut cur)?;
    let _now = read_i32(&mut cur)?;
    let count = read_vector_count(&mut cur)?;
    if count < 0 || count > 1024 {
        return Err(ServiceParseError::Truncated);
    }
    let mut salts = Vec::with_capacity(count as usize);
    for _ in 0..count {
        salts.push(FutureSalt {
            valid_since: read_i32(&mut cur)?,
            valid_until: read_i32(&mut cur)?,
            salt: read_i64(&mut cur)?,
        });
    }
    Ok(salts)
}

pub fn parse_incoming(message: &PlainMessage) -> Result<Vec<IncomingMessage>, ServiceParseError> {
    parse_object(message.msg_id, message.seq_no, &message.body)
}

fn parse_object(
    msg_id: i64,
    seq_no: i32,
    object: &[u8],
) -> Result<Vec<IncomingMessage>, ServiceParseError> {
    let mut cur = object;
    let constructor = read_u32(&mut cur)?;
    match constructor {
        MSG_CONTAINER => {
            let count = read_i32(&mut cur)?;
            if count < 0 || count > 1024 {
                return Err(ServiceParseError::Truncated);
            }
            let mut out = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let inner_msg_id = read_i64(&mut cur)?;
                let inner_seq_no = read_i32(&mut cur)?;
                let len = read_i32(&mut cur)?;
                if len < 4 || len as usize > cur.len() {
                    return Err(ServiceParseError::Truncated);
                }
                let body = take(&mut cur, len as usize)?.to_vec();
                out.extend(parse_object(inner_msg_id, inner_seq_no, &body)?);
            }
            Ok(out)
        }
        GZIP_PACKED => {
            let packed = read_bytes_payload(&mut cur)?;
            let mut decoded = Vec::new();
            GzDecoder::new(&packed[..]).read_to_end(&mut decoded)?;
            parse_object(msg_id, seq_no, &decoded)
        }
        RPC_RESULT => {
            let req_msg_id = read_i64(&mut cur)?;
            let result = cur.to_vec();
            let result = unwrap_gzip_object(&result)?;
            Ok(vec![IncomingMessage {
                msg_id,
                seq_no,
                constructor_id: constructor,
                body: object.to_vec(),
                service: ServiceBody::RpcResult { req_msg_id, result },
            }])
        }
        PONG => {
            let pong_msg_id = read_i64(&mut cur)?;
            let ping_id = read_i64(&mut cur)?;
            Ok(vec![simple(
                msg_id,
                seq_no,
                constructor,
                object,
                ServiceBody::Pong {
                    msg_id: pong_msg_id,
                    ping_id,
                },
            )])
        }
        BAD_MSG_NOTIFICATION => {
            let bad_msg_id = read_i64(&mut cur)?;
            let _bad_msg_seqno = read_i32(&mut cur)?;
            let error_code = read_i32(&mut cur)?;
            Ok(vec![simple(
                msg_id,
                seq_no,
                constructor,
                object,
                ServiceBody::BadMsgNotification {
                    bad_msg_id,
                    error_code,
                },
            )])
        }
        BAD_SERVER_SALT => {
            let bad_msg_id = read_i64(&mut cur)?;
            let _bad_msg_seqno = read_i32(&mut cur)?;
            let error_code = read_i32(&mut cur)?;
            let new_server_salt = read_i64(&mut cur)?;
            Ok(vec![simple(
                msg_id,
                seq_no,
                constructor,
                object,
                ServiceBody::BadServerSalt {
                    bad_msg_id,
                    error_code,
                    new_server_salt,
                },
            )])
        }
        NEW_SESSION_CREATED => {
            let _first_msg_id = read_i64(&mut cur)?;
            let _unique_id = read_i64(&mut cur)?;
            let server_salt = read_i64(&mut cur)?;
            Ok(vec![simple(
                msg_id,
                seq_no,
                constructor,
                object,
                ServiceBody::NewSessionCreated { server_salt },
            )])
        }
        MSGS_ACK => Ok(vec![simple(
            msg_id,
            seq_no,
            constructor,
            object,
            ServiceBody::MsgsAck,
        )]),
        FUTURE_SALTS => {
            let _req_msg_id = read_i64(&mut cur)?;
            let _now = read_i32(&mut cur)?;
            let count = read_vector_count(&mut cur)?;
            if count < 0 || count > 1024 {
                return Err(ServiceParseError::Truncated);
            }
            let mut salts = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let valid_since = read_i32(&mut cur)?;
                let valid_until = read_i32(&mut cur)?;
                let salt = read_i64(&mut cur)?;
                salts.push(FutureSalt {
                    valid_since,
                    valid_until,
                    salt,
                });
            }
            Ok(vec![simple(
                msg_id,
                seq_no,
                constructor,
                object,
                ServiceBody::FutureSalts { salts },
            )])
        }
        _ => Ok(vec![simple(
            msg_id,
            seq_no,
            constructor,
            object,
            ServiceBody::Other,
        )]),
    }
}

fn simple(
    msg_id: i64,
    seq_no: i32,
    constructor_id: u32,
    object: &[u8],
    service: ServiceBody,
) -> IncomingMessage {
    IncomingMessage {
        msg_id,
        seq_no,
        constructor_id,
        body: object.to_vec(),
        service,
    }
}

pub fn unwrap_gzip_object(object: &[u8]) -> Result<Vec<u8>, ServiceParseError> {
    let mut cur = object;
    if cur.len() < 4 {
        return Err(ServiceParseError::Truncated);
    }
    let constructor = u32::from_le_bytes(cur[..4].try_into().unwrap());
    if constructor != GZIP_PACKED {
        return Ok(object.to_vec());
    }
    take(&mut cur, 4)?;
    let packed = read_bytes_payload(&mut cur)?;
    let mut decoded = Vec::new();
    GzDecoder::new(&packed[..]).read_to_end(&mut decoded)?;
    unwrap_gzip_object(&decoded)
}

pub fn parse_rpc_error(result: &[u8]) -> Result<Option<(i32, String)>, ServiceParseError> {
    if result.len() < 4 {
        return Err(ServiceParseError::Truncated);
    }
    let constructor = u32::from_le_bytes(result[..4].try_into().unwrap());
    if constructor != RPC_ERROR {
        return Ok(None);
    }
    let mut cur = &result[4..];
    let code = read_i32(&mut cur)?;
    let message = String::read_body(&mut cur)?;
    Ok(Some((code, message)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_pong() {
        let mut body = PONG.to_le_bytes().to_vec();
        body.extend_from_slice(&123i64.to_le_bytes());
        body.extend_from_slice(&456i64.to_le_bytes());
        let msgs = parse_incoming(&PlainMessage {
            msg_id: 1,
            seq_no: 0,
            body,
        })
        .unwrap();
        assert!(matches!(
            msgs[0].service,
            ServiceBody::Pong {
                msg_id: 123,
                ping_id: 456
            }
        ));
    }
}
