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

use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static LAST_MSG_ID: AtomicI64 = AtomicI64::new(0);
static TIME_OFFSET_MICROS: AtomicI64 = AtomicI64::new(0);
static SYNC_LOCK: Mutex<()> = Mutex::new(());

fn system_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

pub fn next_msg_id() -> i64 {
    loop {
        let now = system_micros().saturating_add(TIME_OFFSET_MICROS.load(Ordering::Relaxed));
        let candidate = ((((now as i128) << 32) / 1_000_000) as i64) & !3;
        let last = LAST_MSG_ID.load(Ordering::Relaxed);
        let next = if candidate <= last {
            last + 4
        } else {
            candidate
        };
        if LAST_MSG_ID
            .compare_exchange(last, next, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
        {
            return next;
        }
    }
}

pub fn sync_time(server_time_unix: i64) {
    let _guard = SYNC_LOCK.lock().unwrap();
    let now = system_micros();
    TIME_OFFSET_MICROS.store(
        server_time_unix
            .saturating_mul(1_000_000)
            .saturating_sub(now),
        Ordering::Relaxed,
    );
}

pub fn sync_msg_id(server_msg_id: i64, rejected: bool) {
    sync_time(server_msg_id >> 32);
    if rejected {
        LAST_MSG_ID.store(0, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn monotonic_and_divisible() {
        let a = next_msg_id();
        let b = next_msg_id();
        assert!(b > a);
        assert_eq!(a % 4, 0);
        assert_eq!(b % 4, 0);
    }
}
