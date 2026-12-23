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
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

pub const MAX_FRAME_SIZE: usize = 64 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq)]
pub enum ProxyConfig {
    Socks5 {
        host: String,
        port: u16,
        username: Option<String>,
        password: Option<String>,
    },
    Http {
        host: String,
        port: u16,
        username: Option<String>,
        password: Option<String>,
    },
}

impl std::fmt::Debug for ProxyConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Socks5 { .. } => "Socks5",
            Self::Http { .. } => "Http",
        };
        let (host, port) = self.endpoint();
        formatter
            .debug_struct(name)
            .field("host", &host)
            .field("port", &port)
            .finish_non_exhaustive()
    }
}

impl ProxyConfig {
    fn endpoint(&self) -> (&str, u16) {
        match self {
            Self::Socks5 { host, port, .. } | Self::Http { host, port, .. } => (host, *port),
        }
    }

    fn credentials(&self) -> (Option<&str>, Option<&str>) {
        match self {
            Self::Socks5 {
                username, password, ..
            }
            | Self::Http {
                username, password, ..
            } => (username.as_deref(), password.as_deref()),
        }
    }
}

fn invalid_proxy(message: impl Into<String>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message.into())
}

async fn connect_proxy_stream(
    proxy: &ProxyConfig,
    target_host: &str,
    target_port: u16,
) -> Result<TcpStream, std::io::Error> {
    let (proxy_host, proxy_port) = proxy.endpoint();
    let mut stream = TcpStream::connect((proxy_host, proxy_port)).await?;
    match proxy {
        ProxyConfig::Socks5 { .. } => {
            let (username, password) = proxy.credentials();
            let use_auth = username.is_some();
            stream
                .write_all(
                    &[0x05, if use_auth { 2 } else { 1 }, 0x00, 0x02]
                        [..if use_auth { 4 } else { 3 }],
                )
                .await?;
            let mut choice = [0u8; 2];
            stream.read_exact(&mut choice).await?;
            if choice[0] != 0x05 {
                return Err(invalid_proxy("invalid SOCKS5 proxy response"));
            }
            match choice[1] {
                0x00 => {}
                0x02 if use_auth => {
                    let username = username.unwrap_or_default().as_bytes();
                    let password = password.unwrap_or_default().as_bytes();
                    if username.len() > 255 || password.len() > 255 {
                        return Err(invalid_proxy("SOCKS5 credentials are too long"));
                    }
                    let mut packet = Vec::with_capacity(username.len() + password.len() + 3);
                    packet.push(0x01);
                    packet.push(username.len() as u8);
                    packet.extend_from_slice(username);
                    packet.push(password.len() as u8);
                    packet.extend_from_slice(password);
                    stream.write_all(&packet).await?;
                    let mut auth_response = [0u8; 2];
                    stream.read_exact(&mut auth_response).await?;
                    if auth_response != [0x01, 0x00] {
                        return Err(invalid_proxy("SOCKS5 proxy authentication failed"));
                    }
                }
                method => {
                    return Err(invalid_proxy(format!(
                        "SOCKS5 proxy requires unsupported auth method {method}"
                    )));
                }
            }
            let mut request = vec![0x05, 0x01, 0x00];
            if let Ok(ip) = target_host.parse::<std::net::Ipv4Addr>() {
                request.push(0x01);
                request.extend_from_slice(&ip.octets());
            } else if let Ok(ip) = target_host.parse::<std::net::Ipv6Addr>() {
                request.push(0x04);
                request.extend_from_slice(&ip.octets());
            } else {
                let host = target_host.as_bytes();
                if host.len() > 255 {
                    return Err(invalid_proxy("SOCKS5 target hostname is too long"));
                }
                request.push(0x03);
                request.push(host.len() as u8);
                request.extend_from_slice(host);
            }
            request.extend_from_slice(&target_port.to_be_bytes());
            stream.write_all(&request).await?;
            let mut head = [0u8; 4];
            stream.read_exact(&mut head).await?;
            if head[0] != 0x05 || head[1] != 0x00 {
                return Err(invalid_proxy(format!(
                    "SOCKS5 connect failed with status {}",
                    head[1]
                )));
            }
            let remaining = match head[3] {
                0x01 => 4,
                0x03 => {
                    let mut len = [0u8; 1];
                    stream.read_exact(&mut len).await?;
                    len[0] as usize
                }
                0x04 => 16,
                _ => return Err(invalid_proxy("invalid SOCKS5 address type")),
            } + 2;
            let mut discard = vec![0u8; remaining];
            stream.read_exact(&mut discard).await?;
        }
        ProxyConfig::Http { .. } => {
            let (username, password) = proxy.credentials();
            let authority = format!("{target_host}:{target_port}");
            let mut request = format!(
                "CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\nProxy-Connection: keep-alive\r\n"
            );
            if let Some(username) = username {
                let credentials = base64::engine::general_purpose::STANDARD.encode(format!(
                    "{}:{}",
                    username,
                    password.unwrap_or_default()
                ));
                request.push_str(&format!("Proxy-Authorization: Basic {credentials}\r\n"));
            }
            request.push_str("\r\n");
            stream.write_all(request.as_bytes()).await?;
            let mut response = Vec::with_capacity(256);
            let mut byte = [0u8; 1];
            while !response.ends_with(b"\r\n\r\n") {
                stream.read_exact(&mut byte).await?;
                response.push(byte[0]);
                if response.len() > 8192 {
                    return Err(invalid_proxy("HTTP proxy response too large"));
                }
            }
            let status = response
                .split(|byte| *byte == b' ')
                .nth(1)
                .and_then(|code| std::str::from_utf8(code).ok())
                .and_then(|code| code.parse::<u16>().ok())
                .unwrap_or_default();
            if !(200..300).contains(&status) {
                return Err(invalid_proxy(format!(
                    "HTTP CONNECT failed with status {status}"
                )));
            }
        }
    }
    Ok(stream)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportMode {
    Abridged,
    Intermediate,
}

#[derive(Debug, Error)]
pub enum TransportError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("invalid MTProto frame size {0}")]
    InvalidFrameSize(i64),
    #[error("connection closed")]
    Closed,
}

pub struct TcpTransport {
    reader: TcpTransportReader,
    writer: TcpTransportWriter,
}

pub struct TcpTransportReader {
    reader: OwnedReadHalf,
    mode: TransportMode,
}

pub struct TcpTransportWriter {
    writer: OwnedWriteHalf,
    mode: TransportMode,
}

impl TcpTransport {
    pub async fn connect(
        host: &str,
        port: u16,
        mode: TransportMode,
    ) -> Result<Self, TransportError> {
        Self::connect_optional_proxy(host, port, mode, None).await
    }

    pub async fn connect_with_proxy(
        host: &str,
        port: u16,
        mode: TransportMode,
        proxy: &ProxyConfig,
    ) -> Result<Self, TransportError> {
        Self::connect_optional_proxy(host, port, mode, Some(proxy)).await
    }

    async fn connect_optional_proxy(
        host: &str,
        port: u16,
        mode: TransportMode,
        proxy: Option<&ProxyConfig>,
    ) -> Result<Self, TransportError> {
        let stream = if let Some(proxy) = proxy {
            connect_proxy_stream(proxy, host, port).await?
        } else {
            TcpStream::connect((host, port)).await?
        };
        stream.set_nodelay(true)?;
        let (reader, mut writer) = stream.into_split();
        match mode {
            TransportMode::Abridged => writer.write_all(&[0xef]).await?,
            TransportMode::Intermediate => writer.write_all(&[0xee, 0xee, 0xee, 0xee]).await?,
        }
        writer.flush().await?;
        Ok(Self {
            reader: TcpTransportReader { reader, mode },
            writer: TcpTransportWriter { writer, mode },
        })
    }

    pub fn into_split(self) -> (TcpTransportReader, TcpTransportWriter) {
        (self.reader, self.writer)
    }

    pub async fn send(&mut self, data: &[u8]) -> Result<(), TransportError> {
        self.writer.send(data).await
    }

    pub async fn recv(&mut self) -> Result<Vec<u8>, TransportError> {
        self.reader.recv().await
    }
}

impl TcpTransportWriter {
    pub async fn send(&mut self, data: &[u8]) -> Result<(), TransportError> {
        match self.mode {
            TransportMode::Abridged => {
                let length = data.len() / 4;
                if length <= 126 {
                    self.writer.write_all(&[length as u8]).await?;
                } else {
                    let mut header = Vec::with_capacity(4);
                    header.push(0x7f);
                    header.extend_from_slice(&(length as u32).to_le_bytes()[..3]);
                    self.writer.write_all(&header).await?;
                }
                self.writer.write_all(data).await?;
            }
            TransportMode::Intermediate => {
                if data.len() > MAX_FRAME_SIZE {
                    return Err(TransportError::InvalidFrameSize(data.len() as i64));
                }
                self.writer
                    .write_all(&(data.len() as i32).to_le_bytes())
                    .await?;
                self.writer.write_all(data).await?;
            }
        }
        self.writer.flush().await?;
        Ok(())
    }
}

impl TcpTransportReader {
    pub async fn recv(&mut self) -> Result<Vec<u8>, TransportError> {
        match self.mode {
            TransportMode::Abridged => {
                let mut first = [0u8; 1];
                self.read_exact_or_closed(&mut first).await?;
                let length = if first[0] == 0x7f {
                    let mut raw = [0u8; 3];
                    self.read_exact_or_closed(&mut raw).await?;
                    u32::from_le_bytes([raw[0], raw[1], raw[2], 0]) as usize
                } else {
                    first[0] as usize
                };
                let frame_size = length * 4;
                if frame_size > MAX_FRAME_SIZE {
                    return Err(TransportError::InvalidFrameSize(frame_size as i64));
                }
                let mut data = vec![0u8; frame_size];
                self.read_exact_or_closed(&mut data).await?;
                Ok(data)
            }
            TransportMode::Intermediate => {
                let mut raw = [0u8; 4];
                self.read_exact_or_closed(&mut raw).await?;
                let frame_size = i32::from_le_bytes(raw) as i64;
                if !(0..=MAX_FRAME_SIZE as i64).contains(&frame_size) {
                    return Err(TransportError::InvalidFrameSize(frame_size));
                }
                let mut data = vec![0u8; frame_size as usize];
                self.read_exact_or_closed(&mut data).await?;
                Ok(data)
            }
        }
    }

    async fn read_exact_or_closed(&mut self, buf: &mut [u8]) -> Result<(), TransportError> {
        match self.reader.read_exact(buf).await {
            Ok(_) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                Err(TransportError::Closed)
            }
            Err(err) => Err(err.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn credentials() -> (Option<String>, Option<String>) {
        (
            Some("fixture-user".to_string()),
            Some("fixture-password".to_string()),
        )
    }

    #[test]
    fn proxy_debug_redacts_credentials() {
        let (username, password) = credentials();
        let socks5 = ProxyConfig::Socks5 {
            host: "proxy.example".to_string(),
            port: 1080,
            username: username.clone(),
            password: password.clone(),
        };
        let http = ProxyConfig::Http {
            host: "proxy.example".to_string(),
            port: 8080,
            username,
            password,
        };
        for (proxy, port) in [(socks5, "1080"), (http, "8080")] {
            let debug = format!("{proxy:?}");
            assert!(debug.contains("proxy.example"));
            assert!(debug.contains(port));
            assert!(!debug.contains("fixture-user"));
            assert!(!debug.contains("fixture-password"));
        }
    }
}
