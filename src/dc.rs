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

pub fn production_dc(dc_id: u8, media: bool) -> Option<(&'static str, u16)> {
    if media {
        match dc_id {
            2 => return Some(("149.154.167.151", 443)),
            4 => return Some(("149.154.164.250", 443)),
            _ => {}
        }
    }
    let host = match dc_id {
        1 => "149.154.175.53",
        2 => "149.154.167.51",
        3 => "149.154.175.100",
        4 => "149.154.167.91",
        5 => "91.108.56.130",
        203 => "91.105.192.100",
        _ => return None,
    };
    Some((host, 443))
}

pub fn test_dc(dc_id: u8) -> Option<(&'static str, u16)> {
    let host = match dc_id {
        1 => "149.154.175.10",
        2 => "149.154.167.40",
        3 => "149.154.175.117",
        _ => return None,
    };
    Some((host, 80))
}
