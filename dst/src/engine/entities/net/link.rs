//! Live per-direction network link engine with split media/control RNG streams.

use std::time::Duration;

use rand::Rng;
use rand::rngs::StdRng;

use crate::engine::time::SimTime;
use crate::random::{Chance, LogNormal, Range, Seed, StreamId};

use super::config::{Jitter, Link, Loss, MBPS_TO_BPS, RateLimit};
use super::drops::{DropReason, Drops};

/// Live unidirectional link state applying MTU, rate limits, loss, jitter, and reordering.
#[derive(Debug)]
pub struct LinkState {
    /// Current link impairment configuration.
    pub cfg: Link,
    /// Cumulative drops partitioned by traffic class and reason.
    pub drops: Drops,
    /// MTU drops on links with standard WebRTC MTU (`>= 1280` bytes).
    pub unexpected_mtu_drops: u64,
    /// Total payload bytes that survived this link.
    pub tx_bytes_total: u64,
    /// Total packets that survived this link.
    pub tx_pkts_total: u64,
    busy_until: SimTime,
    tokens: f64,
    last_refill: SimTime,
    peak_queue_delay_us: u64,
    media: ChannelRng,
    ctrl: ChannelRng,
}

impl LinkState {
    /// Creates a new link at `now` with independent `media_stream` and `ctrl_stream` RNGs.
    pub fn new(
        cfg: Link,
        now: SimTime,
        seed: Seed,
        media_stream: StreamId,
        ctrl_stream: StreamId,
    ) -> Self {
        let tokens = if let RateLimit::Policer { burst_bytes, .. } = cfg.rate {
            burst_bytes
        } else {
            0.0
        };
        Self {
            cfg,
            drops: Drops::default(),
            unexpected_mtu_drops: 0,
            tx_bytes_total: 0,
            tx_pkts_total: 0,
            busy_until: now,
            tokens,
            last_refill: now,
            peak_queue_delay_us: 0,
            media: ChannelRng::new(seed.rng(media_stream)),
            ctrl: ChannelRng::new(seed.rng(ctrl_stream)),
        }
    }

    /// Updates only the rate limit while rescaling any remaining shaper backlog smoothly.
    pub fn set_rate(&mut self, rate: RateLimit, now: SimTime) {
        match rate {
            RateLimit::Queue { mbps: new_mbps, .. } => {
                self.busy_until = match self.cfg.rate {
                    RateLimit::Queue { mbps: old_mbps, .. } => {
                        let rem_us = self.busy_until.elapsed_micros(now);
                        let scaled_us = (rem_us as f64 * (old_mbps / new_mbps)).round() as u64;
                        now.saturating_add_micros(scaled_us)
                    }
                    _ => self.busy_until.max(now),
                };
            }
            RateLimit::Policer { burst_bytes, .. } => {
                self.busy_until = now;
                if let RateLimit::Policer {
                    mbps,
                    burst_bytes: old_burst,
                } = self.cfg.rate
                {
                    self.refill_policer_tokens(now, mbps, old_burst);
                    self.tokens = self.tokens.min(burst_bytes);
                } else {
                    self.tokens = burst_bytes;
                }
                self.last_refill = now;
            }
            RateLimit::Unlimited => {
                self.busy_until = now;
            }
        }
        self.cfg.rate = rate;
    }

    /// Replaces the entire link configuration while resyncing queue/policer state continuously.
    pub fn set_cfg(&mut self, cfg: Link, now: SimTime) {
        self.set_rate(cfg.rate, now);
        self.cfg = cfg;
    }

    /// Returns the instantaneous shaper queue backlog delay at `now` in microseconds.
    pub fn queue_delay_us(&self, now: SimTime) -> u64 {
        if matches!(self.cfg.rate, RateLimit::Queue { .. }) {
            self.busy_until.elapsed_micros(now)
        } else {
            0
        }
    }

    /// Returns the peak queue delay observed across the run.
    pub fn peek_peak_queue_delay_us(&self, now: SimTime) -> u64 {
        self.peak_queue_delay_us.max(self.queue_delay_us(now))
    }

    /// Simulates one packet crossing this link at `now`.
    ///
    /// Records the drop under `media` or `ctrl` and returns its [`DropReason`] when
    /// dropped. Jitter is sampled per packet without ratcheting subsequent packets'
    /// timelines.
    pub fn sample(&mut self, now: SimTime, payload_len: usize, is_media: bool) -> LinkSample {
        if self.cfg.blackout {
            self.drops.bucket_mut(is_media).blackout += 1;
            return LinkSample::Dropped(DropReason::Blackout);
        }
        let ip_len = payload_len + IPV4_UDP_OVERHEAD;
        if self.cfg.mtu.is_some_and(|mtu| ip_len > mtu) {
            self.drops.bucket_mut(is_media).mtu += 1;
            if self.cfg.mtu.is_some_and(|mtu| mtu >= MIN_EXPECTED_MTU) {
                self.unexpected_mtu_drops += 1;
            }
            return LinkSample::Dropped(DropReason::Mtu);
        }

        let queue_delay_us = match self.apply_rate_limit(now, ip_len, is_media) {
            Ok(delay_us) => delay_us,
            Err(reason) => return LinkSample::Dropped(reason),
        };

        let loss = self.cfg.loss;
        let jitter = self.cfg.jitter;
        let reorder_prob = self.cfg.reorder_prob;
        let ch = self.channel_mut(is_media);
        if ch.sample_loss(loss) {
            self.drops.bucket_mut(is_media).loss += 1;
            return LinkSample::Dropped(DropReason::Loss);
        }

        let jitter_ms = sample_jitter(jitter, &mut ch.rng);
        let reorder_ms = if Chance::new(reorder_prob).hit(&mut ch.rng) {
            Range::new(8.0, 25.0).sample(&mut ch.rng)
        } else {
            0.0
        };

        let non_queue_us = ((self.cfg.base_delay_ms + jitter_ms + reorder_ms) * 1_000.0)
            .max(0.0)
            .round() as u64;
        self.tx_bytes_total += payload_len as u64;
        self.tx_pkts_total += 1;
        LinkSample::Delivered(Duration::from_micros(
            queue_delay_us.saturating_add(non_queue_us),
        ))
    }

    /// Optionally emits an extra delay (`0.5..=15.0 ms`) for a duplicated copy of a delivered packet.
    ///
    /// Returns `None` without touching the RNG when `dup_prob <= 0.0`.
    pub fn sample_dup(&mut self, is_media: bool) -> Option<Duration> {
        let prob = self.cfg.dup_prob;
        if prob <= 0.0 {
            return None;
        }
        let ch = self.channel_mut(is_media);
        if !Chance::new(prob).hit(&mut ch.rng) {
            return None;
        }
        let extra_us = (Range::new(0.5, 15.0).sample(&mut ch.rng) * 1_000.0).round() as u64;
        Some(Duration::from_micros(extra_us))
    }

    fn channel_mut(&mut self, is_media: bool) -> &mut ChannelRng {
        if is_media {
            &mut self.media
        } else {
            &mut self.ctrl
        }
    }

    fn refill_policer_tokens(&mut self, now: SimTime, mbps: f64, burst_bytes: f64) {
        let elapsed_secs = now.elapsed_micros(self.last_refill) as f64 / 1_000_000.0;
        let bytes_per_sec = mbps * MBPS_TO_BPS / 8.0;
        self.tokens = (self.tokens + elapsed_secs * bytes_per_sec).min(burst_bytes);
        self.last_refill = self.last_refill.max(now);
    }

    fn apply_rate_limit(
        &mut self,
        now: SimTime,
        ip_len: usize,
        is_media: bool,
    ) -> Result<u64, DropReason> {
        match self.cfg.rate {
            RateLimit::Unlimited => Ok(0),
            RateLimit::Queue {
                mbps,
                soft_ms,
                max_ms,
            } => self.enqueue_shaper(now, ip_len, is_media, mbps, soft_ms, max_ms),
            RateLimit::Policer { mbps, burst_bytes } => {
                self.refill_policer_tokens(now, mbps, burst_bytes);
                if self.tokens < ip_len as f64 {
                    self.drops.bucket_mut(is_media).policer += 1;
                    return Err(DropReason::Policer);
                }
                self.tokens -= ip_len as f64;
                Ok(0)
            }
        }
    }

    fn enqueue_shaper(
        &mut self,
        now: SimTime,
        ip_len: usize,
        is_media: bool,
        mbps: f64,
        soft_ms: f64,
        max_ms: f64,
    ) -> Result<u64, DropReason> {
        let bytes_per_sec = mbps * MBPS_TO_BPS / 8.0;
        let tx_us = (ip_len as f64 / bytes_per_sec * 1_000_000.0).round() as u64;
        let backlog_us = self.busy_until.elapsed_micros(now);
        let backlog_ms = backlog_us as f64 / 1_000.0;
        let new_backlog_ms = backlog_us.saturating_add(tx_us) as f64 / 1_000.0;

        if new_backlog_ms > max_ms {
            self.drops.bucket_mut(is_media).queue += 1;
            return Err(DropReason::Queue);
        }
        if soft_ms < max_ms && backlog_ms > soft_ms {
            let p = ((backlog_ms - soft_ms) / (max_ms - soft_ms)).clamp(0.0, RED_MAX_PROB);
            let rng = &mut self.channel_mut(is_media).rng;
            if rng.r#gen::<f64>() < p {
                self.drops.bucket_mut(is_media).queue += 1;
                return Err(DropReason::Queue);
            }
        }

        self.busy_until = self.busy_until.max(now).saturating_add_micros(tx_us);
        let queue_delay_us = self.busy_until.elapsed_micros(now);
        self.peak_queue_delay_us = self.peak_queue_delay_us.max(queue_delay_us);
        Ok(queue_delay_us)
    }
}

/// Outcome of simulating one packet crossing a [`LinkState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkSample {
    /// Packet crossed the link; carries the one-way delay.
    Delivered(Duration),
    /// Packet was dropped; carries the drop reason.
    Dropped(DropReason),
}

#[derive(Debug)]
struct ChannelRng {
    rng: StdRng,
    in_burst: bool,
}

impl ChannelRng {
    fn new(rng: StdRng) -> Self {
        Self {
            rng,
            in_burst: false,
        }
    }

    fn sample_loss(&mut self, loss: Loss) -> bool {
        match loss {
            Loss::None => {
                self.in_burst = false;
                false
            }
            Loss::Bernoulli(p) => {
                self.in_burst = false;
                Chance::new(p).hit(&mut self.rng)
            }
            Loss::Burst { rate, mean_len } => {
                if rate <= 0.0 {
                    self.in_burst = false;
                    return false;
                }
                if rate >= 1.0 {
                    self.in_burst = true;
                    return true;
                }
                let p_bad_to_good = (1.0 / mean_len).clamp(0.01, 1.0);
                let p_good_to_bad = (p_bad_to_good * rate / (1.0 - rate)).clamp(0.0, 1.0);
                let u: f64 = self.rng.r#gen();
                self.in_burst = if self.in_burst {
                    u >= p_bad_to_good
                } else {
                    u < p_good_to_bad
                };
                self.in_burst
            }
        }
    }
}

fn sample_jitter(jitter: Jitter, rng: &mut impl Rng) -> f64 {
    match jitter {
        Jitter::None => 0.0,
        Jitter::Uniform { max_ms } => Range::new(0.0, max_ms).sample(rng),
        Jitter::LogNormal { median_ms, sigma } => LogNormal::new(median_ms, sigma)
            .sample(rng)
            .min(median_ms * JITTER_CAP_MULT),
    }
}

const IPV4_UDP_OVERHEAD: usize = 28;
const MIN_EXPECTED_MTU: usize = 1280;
const RED_MAX_PROB: f64 = 0.95;
const JITTER_CAP_MULT: f64 = 12.0;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::engine::time::SimTime;
    use crate::random::{Seed, StreamId};

    use super::super::config::Link;
    use super::super::drops::DropReason;
    use super::{LinkSample, LinkState};

    fn test_link(cfg: Link, now: SimTime) -> LinkState {
        LinkState::new(
            cfg,
            now,
            Seed(42),
            StreamId::HostUplinkMedia,
            StreamId::HostUplinkCtrl,
        )
    }

    fn delivered(link: &mut LinkState, at: SimTime, payload_len: usize) -> Duration {
        match link.sample(at, payload_len, true) {
            LinkSample::Delivered(delay) => delay,
            LinkSample::Dropped(reason) => panic!("unexpected drop: {reason:?}"),
        }
    }

    #[test]
    fn policer_drops_immediately_without_queue_delay() {
        let t0 = SimTime::ZERO;
        let mut link = test_link(Link::new().policer(10.0, 5_000).delay(5.0), t0);

        for _ in 0..4 {
            assert_eq!(
                link.sample(t0, 1222, true),
                LinkSample::Delivered(Duration::from_millis(5))
            );
        }
        assert_eq!(
            link.sample(t0, 1222, true),
            LinkSample::Dropped(DropReason::Policer)
        );
        assert_eq!(link.drops.media.policer, 1);
        assert_eq!(link.queue_delay_us(t0), 0);

        let t1 = t0 + Duration::from_millis(2);
        assert_eq!(
            link.sample(t1, 1222, true),
            LinkSample::Delivered(Duration::from_millis(5))
        );
        assert_eq!(
            link.sample(t1, 1222, true),
            LinkSample::Delivered(Duration::from_millis(5))
        );
        assert_eq!(
            link.sample(t1, 1222, true),
            LinkSample::Dropped(DropReason::Policer)
        );
        assert_eq!(link.drops.media.policer, 2);
    }

    #[test]
    fn set_rate_rescales_existing_queue_backlog() {
        let t0 = SimTime::ZERO;
        let mut link = test_link(Link::new().shaper(1.0, 500.0), t0);
        // 1222 + 28 = 1250 B at 1 Mbps (125 B/ms) = 10 ms backlog.
        assert_eq!(
            link.sample(t0, 1222, true),
            LinkSample::Delivered(Duration::from_millis(10))
        );
        assert_eq!(link.queue_delay_us(t0), 10_000);

        // Increase capacity 10x -> remaining 10 ms backlog rescales to 1 ms.
        link.set_cfg(Link::new().shaper(10.0, 500.0), t0);
        assert_eq!(link.queue_delay_us(t0), 1_000);
    }

    #[test]
    fn jitter_does_not_ratchet_subsequent_packets() {
        let t0 = SimTime::ZERO;
        let mut link = test_link(Link::new().delay_lognormal(10.0, 5.0, 1.2), t0);

        let max_delay = (0..100)
            .map(|i| delivered(&mut link, t0 + Duration::from_millis(i * 5), 200))
            .max()
            .unwrap_or(Duration::ZERO);
        let later_min = (100..200)
            .map(|i| delivered(&mut link, t0 + Duration::from_millis(i * 5), 200))
            .min()
            .unwrap_or(Duration::MAX);
        assert!(max_delay > Duration::from_millis(15));
        assert!(
            later_min < max_delay,
            "later min {later_min:?} ratcheted to {max_delay:?}"
        );
    }

    #[test]
    fn markov_burst_loss_matches_rate_and_burst_length() {
        let t0 = SimTime::ZERO;
        let mut link = test_link(Link::new().burst_loss(0.05, 4.0), t0);
        let (mut drops, mut episodes, mut prev) = (0u64, 0u64, false);
        for _ in 0..100_000u64 {
            let dropped = matches!(link.sample(t0, 1000, true), LinkSample::Dropped(_));
            if dropped {
                drops += 1;
                episodes += u64::from(!prev);
            }
            prev = dropped;
        }
        let rate = drops as f64 / 100_000.0;
        let burst = drops as f64 / episodes.max(1) as f64;
        assert!((rate - 0.05).abs() < 0.01, "rate={rate}");
        assert!((burst - 4.0).abs() < 0.5, "burst={burst}");
    }
}
