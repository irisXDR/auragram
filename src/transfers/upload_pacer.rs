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

use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep};

/// Bot uploads are clamped server-side per account, but the clamp is a grant
/// rate, not a wall: it drifts with quota state, and burst quota re-opens
/// far above the sustained floor. A fixed pace either leaves re-granted
/// quota unused or sits above a degraded clamp and eats pipeline-wide flood
/// stalls. So the pace adapts the way congestion control does: probe upward
/// slowly while the server tolerates the rate, cut sharply on the first
/// flood wait, never below the floor everyone converges to.
const START_BYTES_PER_SECOND: f64 = 18.0 * 1024.0 * 1024.0;
const FLOOR_BYTES_PER_SECOND: f64 = 15.0 * 1024.0 * 1024.0;
const CEILING_BYTES_PER_SECOND: f64 = 96.0 * 1024.0 * 1024.0;
const PROBE_STEP_BYTES_PER_SECOND: f64 = 1024.0 * 1024.0;
const PROBE_INTERVAL: Duration = Duration::from_secs(3);
const BACKOFF_FACTOR: f64 = 0.8;

pub(crate) struct UploadPacer {
    state: Mutex<PacerState>,
}

struct PacerState {
    next: Option<(Instant, Duration)>,
    rate: f64,
    last_probe: Instant,
}

impl Default for UploadPacer {
    fn default() -> Self {
        Self {
            state: Mutex::new(PacerState {
                next: None,
                rate: START_BYTES_PER_SECOND,
                last_probe: Instant::now(),
            }),
        }
    }
}

impl UploadPacer {
    pub(crate) async fn acquire(&self, payload_len: usize) {
        loop {
            let remaining = {
                let mut state = self.state.lock().await;
                let now = Instant::now();
                // AIMD probe: one small additive step per interval while the
                // server tolerates the current rate. Probing only happens
                // here, while a transfer is actively flowing.
                if now.duration_since(state.last_probe) >= PROBE_INTERVAL {
                    state.rate = (state.rate + PROBE_STEP_BYTES_PER_SECOND)
                        .min(CEILING_BYTES_PER_SECOND);
                    state.last_probe = now;
                }
                let interval =
                    Duration::from_secs_f64(payload_len as f64 / state.rate);
                let remaining = remaining_delay(state.next, now);
                if remaining.is_zero() {
                    state.next = Some((now, interval));
                    return;
                }
                remaining
            };
            // Re-check the shared deadline after waking in case another part
            // shifted it.
            sleep(remaining.min(Duration::from_secs(60))).await;
        }
    }

    /// A part was flood-waited: the server is granting less than the current
    /// rate. Cut multiplicatively and hold off probing for a while. The
    /// worker that was hit absorbs its own wait; the rest of the pipeline
    /// keeps flowing at the reduced rate instead of stalling whole.
    pub(crate) async fn on_flood(&self) {
        let mut state = self.state.lock().await;
        state.rate = (state.rate * BACKOFF_FACTOR).max(FLOOR_BYTES_PER_SECOND);
        state.last_probe = Instant::now();
    }

    #[cfg(test)]
    async fn rate(&self) -> f64 {
        self.state.lock().await.rate
    }
}

fn remaining_delay(next: Option<(Instant, Duration)>, now: Instant) -> Duration {
    next.map_or(Duration::ZERO, |(started, delay)| {
        delay.saturating_sub(now.saturating_duration_since(started))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn spaces_parts_by_payload_size_without_banking_idle_time() {
        let pacer = UploadPacer::default();
        let start = Instant::now();
        pacer.acquire(512 * 1024).await;
        assert_eq!(Instant::now(), start);
        pacer.acquire(256 * 1024).await;
        let second = Instant::now();
        assert!(
            (Duration::from_millis(25)..=Duration::from_millis(27)).contains(&(second - start))
        );
        pacer.acquire(512 * 1024).await;
        assert!(
            (Duration::from_micros(12_500)..=Duration::from_millis(15))
                .contains(&(Instant::now() - second))
        );

        tokio::time::advance(Duration::from_secs(10)).await;
        let resumed = Instant::now();
        pacer.acquire(512 * 1024).await;
        assert_eq!(Instant::now(), resumed);
        let mut following = std::pin::pin!(pacer.acquire(512 * 1024));
        assert!(futures::poll!(&mut following).is_pending());
    }

    #[tokio::test(start_paused = true)]
    async fn flood_waits_cut_the_rate_and_probing_recovers_it() {
        let pacer = UploadPacer::default();
        assert!((pacer.rate().await - START_BYTES_PER_SECOND).abs() < 1.0);
        pacer.on_flood().await;
        let cut = pacer.rate().await;
        assert!((cut - START_BYTES_PER_SECOND * BACKOFF_FACTOR).abs() < 1.0);
        // Repeated floods never drop below the floor everyone converges to.
        for _ in 0..20 {
            pacer.on_flood().await;
        }
        assert!((pacer.rate().await - FLOOR_BYTES_PER_SECOND).abs() < 1.0);
        // Probing is time-gated: it steps up once per interval, capped at the
        // burst ceiling.
        for _ in 0..200 {
            tokio::time::advance(PROBE_INTERVAL + Duration::from_millis(1)).await;
            pacer.acquire(1).await;
        }
        assert!((pacer.rate().await - CEILING_BYTES_PER_SECOND).abs() < 1.0);
    }
}
