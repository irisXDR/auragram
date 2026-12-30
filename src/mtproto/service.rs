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
    pub body: bytes::Bytes,
    pub service: ServiceBody,
}

#[derive(Debug, Clone)]
pub enum ServiceBody {
    RpcResult {
        req_msg_id: i64,
        result: bytes::Bytes,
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

const VECTOR: u32 = 0x1cb5c415;

/// Bytes a container with one `msgs_ack` adds around a request, not counting
/// the eight bytes of each acknowledged id.
pub(crate) const ACK_CONTAINER_OVERHEAD: usize = 8 + 16 + 12 + 16;

/// Write a `msg_container` holding two messages: a `msgs_ack` for `acked`
/// and then the request produced by `write_body`.
///
/// The caller allocates the ids so that `ack_msg_id` is lower than `msg_id`,
/// and both are lower than the id of the frame the container travels in.
pub(crate) fn write_container_with_acks<F>(
    out: &mut Vec<u8>,
    ack_msg_id: i64,
    ack_seq_no: i32,
    acked: &[i64],
    msg_id: i64,
    seq_no: i32,
    write_body: F,
) where
    F: FnOnce(&mut Vec<u8>),
{
    out.extend_from_slice(&MSG_CONTAINER.to_le_bytes());
    out.extend_from_slice(&2i32.to_le_bytes());

    out.extend_from_slice(&ack_msg_id.to_le_bytes());
    out.extend_from_slice(&ack_seq_no.to_le_bytes());
    out.extend_from_slice(&((12 + 8 * acked.len()) as i32).to_le_bytes());
    out.extend_from_slice(&MSGS_ACK.to_le_bytes());
    out.extend_from_slice(&VECTOR.to_le_bytes());
    out.extend_from_slice(&(acked.len() as i32).to_le_bytes());
    for id in acked {
        out.extend_from_slice(&id.to_le_bytes());
    }

    out.extend_from_slice(&msg_id.to_le_bytes());
    out.extend_from_slice(&seq_no.to_le_bytes());
    let len_at = out.len();
    out.extend_from_slice(&0i32.to_le_bytes());
    let body_at = out.len();
    write_body(out);
    let body_len = (out.len() - body_at) as i32;
    out[len_at..len_at + 4].copy_from_slice(&body_len.to_le_bytes());
}

pub fn parse_incoming(message: &PlainMessage) -> Result<Vec<IncomingMessage>, ServiceParseError> {
    parse_object(message.msg_id, message.seq_no, &message.body, true)
}

pub(crate) fn parse_session_incoming(
    message: &PlainMessage,
) -> Result<Vec<IncomingMessage>, ServiceParseError> {
    parse_object(message.msg_id, message.seq_no, &message.body, false)
}

fn parse_object(
    msg_id: i64,
    seq_no: i32,
    object: &bytes::Bytes,
    retain_rpc_body: bool,
) -> Result<Vec<IncomingMessage>, ServiceParseError> {
    let mut cursor: &[u8] = object.as_ref();
    let constructor = read_u32(&mut cursor)?;
    // Byte position of the cursor tip inside `object`; the cursor only moves
    // forward, so this is exact at every step.
    let pos = |cursor: &[u8]| object.len() - cursor.len();
    match constructor {
        MSG_CONTAINER => {
            let count = read_i32(&mut cursor)?;
            if count < 0 || count > 1024 {
                return Err(ServiceParseError::Truncated);
            }
            let mut out = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let inner_msg_id = read_i64(&mut cursor)?;
                let inner_seq_no = read_i32(&mut cursor)?;
                let len = read_i32(&mut cursor)?;
                if len < 4 || len as usize > cursor.len() {
                    return Err(ServiceParseError::Truncated);
                }
                let start = pos(cursor);
                let end = start + len as usize;
                take(&mut cursor, len as usize)?;
                out.extend(parse_object(
                    inner_msg_id,
                    inner_seq_no,
                    &object.slice(start..end),
                    retain_rpc_body,
                )?);
            }
            Ok(out)
        }
        GZIP_PACKED => {
            let packed = read_bytes_payload(&mut cursor)?;
            let mut decoded = Vec::new();
            GzDecoder::new(&packed[..]).read_to_end(&mut decoded)?;
            parse_object(
                msg_id,
                seq_no,
                &bytes::Bytes::from(decoded),
                retain_rpc_body,
            )
        }
        RPC_RESULT => {
            let req_msg_id = read_i64(&mut cursor)?;
            let result_start = pos(cursor);
            let result = if cursor.len() >= 4
                && u32::from_le_bytes(cursor[..4].try_into().unwrap()) == GZIP_PACKED
            {
                bytes::Bytes::from(unwrap_gzip_object(cursor)?)
            } else {
                object.slice(result_start..)
            };
            Ok(vec![IncomingMessage {
                msg_id,
                seq_no,
                constructor_id: constructor,
                body: if retain_rpc_body {
                    object.clone()
                } else {
                    bytes::Bytes::new()
                },
                service: ServiceBody::RpcResult { req_msg_id, result },
            }])
        }
        PONG => {
            let pong_msg_id = read_i64(&mut cursor)?;
            let ping_id = read_i64(&mut cursor)?;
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
            let bad_msg_id = read_i64(&mut cursor)?;
            let _bad_msg_seqno = read_i32(&mut cursor)?;
            let error_code = read_i32(&mut cursor)?;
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
            let bad_msg_id = read_i64(&mut cursor)?;
            let _bad_msg_seqno = read_i32(&mut cursor)?;
            let error_code = read_i32(&mut cursor)?;
            let new_server_salt = read_i64(&mut cursor)?;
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
            let _first_msg_id = read_i64(&mut cursor)?;
            let _unique_id = read_i64(&mut cursor)?;
            let server_salt = read_i64(&mut cursor)?;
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
            let _req_msg_id = read_i64(&mut cursor)?;
            let _now = read_i32(&mut cursor)?;
            let count = read_vector_count(&mut cursor)?;
            if count < 0 || count > 1024 {
                return Err(ServiceParseError::Truncated);
            }
            let mut salts = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let valid_since = read_i32(&mut cursor)?;
                let valid_until = read_i32(&mut cursor)?;
                let salt = read_i64(&mut cursor)?;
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
    object: &bytes::Bytes,
    service: ServiceBody,
) -> IncomingMessage {
    IncomingMessage {
        msg_id,
        seq_no,
        constructor_id,
        body: object.clone(),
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
            body: bytes::Bytes::from(body.clone()),
        })
        .unwrap();
        assert!(matches!(
            msgs[0].service,
            ServiceBody::Pong {
                msg_id: 123,
                ping_id: 456
            }
        ));

        let session_msgs = parse_session_incoming(&PlainMessage {
            msg_id: 1,
            seq_no: 0,
            body: bytes::Bytes::from(body.clone()),
        })
        .unwrap();
        assert_eq!(session_msgs[0].body, body);
    }

    #[test]
    fn session_parser_drops_only_containerized_rpc_result_envelope_bytes() {
        let req_msg_id = 777i64;
        let result = vec![0xde, 0xad, 0xbe, 0xef, 1, 2, 3, 4];
        let mut rpc = RPC_RESULT.to_le_bytes().to_vec();
        rpc.extend_from_slice(&req_msg_id.to_le_bytes());
        rpc.extend_from_slice(&result);

        let mut container = MSG_CONTAINER.to_le_bytes().to_vec();
        container.extend_from_slice(&1i32.to_le_bytes());
        container.extend_from_slice(&42i64.to_le_bytes());
        container.extend_from_slice(&3i32.to_le_bytes());
        container.extend_from_slice(&(rpc.len() as i32).to_le_bytes());
        container.extend_from_slice(&rpc);

        let public = parse_incoming(&PlainMessage {
            msg_id: 1,
            seq_no: 0,
            body: bytes::Bytes::from(container.clone()),
        })
        .unwrap();
        assert_eq!(public.len(), 1);
        assert_eq!(public[0].msg_id, 42);
        assert_eq!(public[0].body, rpc);
        let ServiceBody::RpcResult {
            req_msg_id: public_req,
            result: public_result,
        } = &public[0].service
        else {
            panic!("container fixture must contain an RPC result");
        };
        assert_eq!(*public_req, req_msg_id);
        assert_eq!(*public_result, result);

        let session = parse_session_incoming(&PlainMessage {
            msg_id: 1,
            seq_no: 0,
            body: bytes::Bytes::from(container),
        })
        .unwrap();
        assert_eq!(session.len(), 1);
        assert!(session[0].body.is_empty());
        let ServiceBody::RpcResult {
            req_msg_id: session_req,
            result: session_result,
        } = &session[0].service
        else {
            panic!("container fixture must contain an RPC result");
        };
        assert_eq!(*session_req, req_msg_id);
        assert_eq!(*session_result, result);
    }
}
