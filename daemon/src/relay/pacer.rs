use std::collections::VecDeque;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tracing::trace;

use super::UdpTransport;
use super::metrics::ShardCounters;
use super::net::to_socket_addr;

const PACER_MIN_BURST_BYTES: f64 = 4.0 * 1024.0;
const PACER_MAX_BURST_BYTES: f64 = 256.0 * 1024.0;
const PACER_BURST_WINDOW_SECS: f64 = 0.0015;
const PACER_DRAIN_BURST_WINDOW_SECS: f64 = 0.006;
const PACER_MIN_RATE_BPS: f64 = 2_500_000.0 / 8.0;
const PACER_MAX_RATE_BPS: f64 = 1_200_000_000.0 / 8.0;
const PACER_RATE_MULTIPLIER: f64 = 1.15;
const PACER_RATE_WINDOW_SECS: f64 = 0.25;
const PACER_DRAIN_BOOST_DELAY_SECS: f64 = 0.12;
const PACER_CONGESTED_TIGHTEN_MAX_DELAY_SECS: f64 = 0.06;
const PACER_MIN_QUEUE: usize = 1024;
const PACER_MAX_QUEUE: usize = 32768;
const PACER_QUEUE_PER_VIEWER: usize = 1024;

/// RFC 7983 / RFC 5761 packet classification: STUN (0..=3), ZRTP (16..=19), DTLS (20..=63),
/// and RTCP (128..=191 with PT 192..=207, disjoint from WebRTC RTP PTs 35..=63 and 80..=127)
/// bypass the media pacer so handshakes, keepalives, and feedback are never head-of-line
/// blocked, while all SRTP media stays strictly ordered per SSRC.
#[inline]
fn is_control_packet(payload: &[u8]) -> bool {
    let Some(&b0) = payload.first() else {
        return true;
    };
    match b0 {
        0..=63 => true,
        128..=191 => payload.get(1).is_some_and(|&pt| (192..=207).contains(&pt)),
        _ => false,
    }
}

#[cfg(feature = "dst")]
#[doc(hidden)]
pub struct PacerStats {
    pub queued_bytes: usize,
    pub queue_len: usize,
    pub priority_len: usize,
    pub rate_bps: f64,
    pub max_queue: usize,
    pub congested: bool,
}

/// Shard-level leaky-bucket UDP pacer shared across all viewers on a shard.
/// Because `fanout_rtp_shard` enqueues one packet across all viewers before moving to the next
/// packet, a single shard queue naturally interleaves viewers and bounds the aggregate burst
/// (preventing lockstep overflows of ISP token-bucket policers).
#[doc(hidden)]
pub struct ShardPacer {
    priority_queue: VecDeque<(SocketAddr, Vec<u8>)>,
    queue: VecDeque<(SocketAddr, Vec<u8>)>,
    queued_bytes: usize,
    tokens: f64,
    last_refill: Instant,
    rate_bps: f64,
    rate_initialized: bool,
    high_rate_streak: u8,
    window_start: Instant,
    window_bytes: usize,
    viewer_count: usize,
    video_viewer_count: usize,
    max_queue: usize,
    congested: bool,
}

impl ShardPacer {
    pub fn new(now: Instant) -> Self {
        Self {
            priority_queue: VecDeque::new(),
            queue: VecDeque::new(),
            queued_bytes: 0,
            tokens: PACER_MIN_BURST_BYTES,
            last_refill: now,
            rate_bps: PACER_MIN_RATE_BPS,
            rate_initialized: false,
            high_rate_streak: 0,
            window_start: now,
            window_bytes: 0,
            viewer_count: 0,
            video_viewer_count: 0,
            max_queue: PACER_MIN_QUEUE,
            congested: false,
        }
    }

    fn is_empty(&self) -> bool {
        self.priority_queue.is_empty() && self.queue.is_empty()
    }

    pub(crate) fn set_viewer_count(&mut self, viewers: usize) {
        self.max_queue = viewers
            .saturating_mul(PACER_QUEUE_PER_VIEWER)
            .clamp(PACER_MIN_QUEUE, PACER_MAX_QUEUE);
        if viewers == 0 {
            self.priority_queue.clear();
            self.queue.clear();
            self.queued_bytes = 0;
            self.tokens = PACER_MIN_BURST_BYTES;
            self.rate_initialized = false;
            self.high_rate_streak = 0;
            self.rate_bps = PACER_MIN_RATE_BPS;
            self.window_bytes = 0;
            self.video_viewer_count = 0;
            self.congested = false;
        } else if (self.rate_initialized || self.rate_bps > PACER_MIN_RATE_BPS)
            && self.viewer_count > 0
            && viewers != self.viewer_count
        {
            let scale = viewers as f64 / self.viewer_count as f64;
            self.rate_bps = (self.rate_bps * scale).clamp(PACER_MIN_RATE_BPS, PACER_MAX_RATE_BPS);
        }
        self.viewer_count = viewers;
        self.video_viewer_count = viewers;
    }

    pub(crate) fn set_video_viewer_count(&mut self, video_viewers: usize, ingest_bps: u64) {
        if video_viewers > self.video_viewer_count && !self.congested && ingest_bps > 0 {
            let target = (ingest_bps as f64 * video_viewers as f64 * PACER_RATE_MULTIPLIER)
                .clamp(PACER_MIN_RATE_BPS, PACER_MAX_RATE_BPS);
            if target > self.rate_bps {
                self.rate_bps = target;
                self.rate_initialized = true;
                self.high_rate_streak = 0;
            }
        }
        self.video_viewer_count = video_viewers;
    }

    pub(crate) fn seed_ingest_bps(&mut self, ingest_bps: u64) {
        if self.viewer_count == 0 || ingest_bps == 0 || self.rate_initialized {
            return;
        }
        let target = (ingest_bps as f64 * self.viewer_count as f64 * PACER_RATE_MULTIPLIER)
            .clamp(PACER_MIN_RATE_BPS, PACER_MAX_RATE_BPS);
        if target > self.rate_bps {
            self.rate_bps = target;
            self.rate_initialized = true;
        }
    }

    pub fn drop_dest(&mut self, dest: SocketAddr) {
        let mut removed = 0usize;
        self.priority_queue.retain(|(d, data)| {
            if *d == dest {
                removed += data.len();
                false
            } else {
                true
            }
        });
        self.queue.retain(|(d, data)| {
            if *d == dest {
                removed += data.len();
                false
            } else {
                true
            }
        });
        self.queued_bytes = self.queued_bytes.saturating_sub(removed);
    }

    pub fn set_congested(&mut self, congested: bool) {
        self.congested = congested;
    }

    #[cfg(feature = "dst")]
    pub fn snapshot_stats(&self) -> PacerStats {
        PacerStats {
            queued_bytes: self.queued_bytes,
            queue_len: self.queue.len(),
            priority_len: self.priority_queue.len(),
            rate_bps: self.rate_bps,
            max_queue: self.max_queue,
            congested: self.congested,
        }
    }

    fn queue_delay_secs(&self) -> f64 {
        self.queued_bytes as f64 / self.rate_bps.max(PACER_MIN_RATE_BPS)
    }

    fn effective_rate_bps(&self) -> f64 {
        let queued = self.queue.len() + self.priority_queue.len();
        let delay = self.queue_delay_secs();
        if delay >= PACER_DRAIN_BOOST_DELAY_SECS || queued >= (self.max_queue * 3) / 4 {
            (self.rate_bps * 1.25).min(PACER_MAX_RATE_BPS)
        } else if self.congested
            && delay < PACER_CONGESTED_TIGHTEN_MAX_DELAY_SECS
            && queued < self.max_queue / 2
        {
            (self.rate_bps / PACER_RATE_MULTIPLIER * 1.08)
                .clamp(PACER_MIN_RATE_BPS, PACER_MAX_RATE_BPS)
        } else {
            self.rate_bps
        }
    }

    /// Burst bucket scales to ~1.5ms of current pacing rate (clamped to 4–256 KB) when idle
    /// so low-rate streams stay well under 16 KB ISP policers and high-rate shards under 2.5ms
    /// policers. While actively draining a queued backlog, allow up to 6ms of earned catch-up
    /// tokens so Windows `recv_timeout` timer jitter never discards pacing credit and starves
    /// high-bitrate streams.
    fn burst_bytes(&self) -> f64 {
        let window = if self.is_empty() {
            PACER_BURST_WINDOW_SECS
        } else {
            PACER_DRAIN_BURST_WINDOW_SECS
        };
        (self.effective_rate_bps() * window).clamp(PACER_MIN_BURST_BYTES, PACER_MAX_BURST_BYTES)
    }

    fn refill(&mut self, now: Instant) {
        let dt = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.last_refill = now;
        let cap = self.burst_bytes();
        self.tokens = (self.tokens + dt * self.effective_rate_bps()).min(cap);
    }

    fn record_rate(&mut self, now: Instant, bytes: usize) {
        let mut elapsed = now
            .saturating_duration_since(self.window_start)
            .as_secs_f64();
        if self.window_bytes == 0 && elapsed > 0.05 {
            self.window_start = now;
            elapsed = 0.0;
        }
        self.window_bytes += bytes;
        // Fast cold-start lift at 50ms so high-bitrate streams don't stall behind the 2.5 Mbps
        // floor on their initial keyframe. Factor 0.45 maps a 50ms window with 1x 6x-keyframe +
        // 3 P-frames (~3x avg) to ~1.35x steady rate (above stream rate, below 80%-loaded uplink).
        // After initialization, 0.35 stays below a 60fps 6x keyframe (2.67 * 0.35 = 0.93 < 1.15)
        // so steady keyframes never spike, while large bitrate step-ups still react within 50ms.
        if elapsed >= 0.05 && self.window_bytes >= 8_192 {
            let observed_bps = self.window_bytes as f64 / elapsed;
            let factor = if self.rate_initialized { 0.35 } else { 0.45 };
            let lift = (observed_bps * factor).clamp(PACER_MIN_RATE_BPS, PACER_MAX_RATE_BPS);
            if lift > self.rate_bps {
                self.rate_bps = lift;
            }
        }
        // Smooth 250ms EMA so single large keyframes (even 10-12x) are averaged instead of
        // spiking egress rate above ISP FIFO / token-bucket policer ceilings, while genuine
        // cold starts or sustained bitrate step-ups (>1.5x for 2 consecutive windows) jump
        // immediately to avoid queue buildup.
        if elapsed >= PACER_RATE_WINDOW_SECS {
            if self.video_viewer_count > 0 && self.window_bytes >= 8_192 {
                let observed_bps = self.window_bytes as f64 / elapsed;
                let target = (observed_bps * PACER_RATE_MULTIPLIER)
                    .clamp(PACER_MIN_RATE_BPS, PACER_MAX_RATE_BPS);
                if target > self.rate_bps * 1.5 {
                    self.high_rate_streak = self.high_rate_streak.saturating_add(1);
                } else {
                    self.high_rate_streak = 0;
                }
                if !self.rate_initialized
                    || self.high_rate_streak >= 2
                    || (target > self.rate_bps
                        && (self.queue.len() >= self.max_queue / 2
                            || self.queue_delay_secs() >= PACER_DRAIN_BOOST_DELAY_SECS))
                {
                    self.rate_bps = target;
                    self.rate_initialized = true;
                    self.high_rate_streak = 0;
                } else if target > self.rate_bps {
                    self.rate_bps = 0.35 * target + 0.65 * self.rate_bps;
                } else {
                    self.rate_bps = 0.25 * target + 0.75 * self.rate_bps;
                }
            } else {
                self.high_rate_streak = 0;
            }
            self.window_start = now;
            self.window_bytes = 0;
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn send_or_enqueue<S: UdpTransport>(
        &mut self,
        now: Instant,
        dest: SocketAddr,
        payload: &[u8],
        priority: bool,
        socket: &S,
        is_dual_stack: bool,
        counters: &ShardCounters,
    ) {
        if is_control_packet(payload) {
            if let Err(e) = socket.send_to(payload, to_socket_addr(dest, is_dual_stack)) {
                counters.record_send_error();
                trace!(err = %e, "Viewer UDP send_to error");
            }
            return;
        }

        self.record_rate(now, payload.len());
        self.refill(now);

        let cost = payload.len() as f64;
        let can_send_now = if priority {
            self.priority_queue.is_empty()
        } else {
            self.is_empty() && self.tokens >= cost
        };
        if can_send_now {
            match socket.send_to(payload, to_socket_addr(dest, is_dual_stack)) {
                Ok(_) => {
                    self.spend_tokens(cost);
                    counters.record_out(payload.len());
                    return;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    // Fall through to enqueue so the packet is retried on the next flush.
                }
                Err(e) => {
                    self.spend_tokens(cost);
                    counters.record_send_error();
                    trace!(err = %e, "Viewer UDP send_to error");
                    return;
                }
            }
        }

        let target_queue = if priority {
            &mut self.priority_queue
        } else {
            &mut self.queue
        };
        if target_queue.len() >= self.max_queue {
            counters.record_pacer_drop();
        } else {
            target_queue.push_back((dest, payload.to_vec()));
            self.queued_bytes += payload.len();
        }
        self.flush(now, socket, is_dual_stack, counters);
    }

    fn spend_tokens(&mut self, cost: f64) {
        self.tokens = (self.tokens - cost).max(-PACER_MAX_BURST_BYTES);
    }

    pub(crate) fn flush<S: UdpTransport>(
        &mut self,
        now: Instant,
        socket: &S,
        is_dual_stack: bool,
        counters: &ShardCounters,
    ) {
        if self.is_empty() {
            return;
        }
        self.refill(now);
        for (q, gated) in [(&mut self.priority_queue, false), (&mut self.queue, true)] {
            while let Some((dest, data)) = q.front() {
                let len = data.len();
                let cost = len as f64;
                if gated && self.tokens < cost {
                    return;
                }
                match socket.send_to(data, to_socket_addr(*dest, is_dual_stack)) {
                    Ok(_) => counters.record_out(len),
                    Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                    Err(e) => {
                        counters.record_send_error();
                        trace!(err = %e, "Viewer UDP send_to error");
                    }
                }
                q.pop_front();
                self.tokens = (self.tokens - cost).max(-PACER_MAX_BURST_BYTES);
                self.queued_bytes = self.queued_bytes.saturating_sub(len);
            }
        }
    }

    pub(crate) fn next_deadline(&self, now: Instant) -> Option<Instant> {
        if !self.priority_queue.is_empty() {
            return Some(now);
        }
        let (_, data) = self.queue.front()?;
        let deficit = (data.len() as f64 - self.tokens).max(0.0);
        Some(now + Duration::from_secs_f64(deficit / self.effective_rate_bps()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[test]
    fn control_packet_demux_separates_stun_dtls_rtcp_from_srtp() {
        // STUN (0..=3) and DTLS (20..=63) bypass the media pacer.
        assert!(is_control_packet(&[0x00, 0x01, 0x00, 0x08]));
        assert!(is_control_packet(&[0x16, 0xfe, 0xfd, 0x00]));
        // RTCP SR (200), RR (201), NACK/RTPFB (205), PLI/PSFB (206) bypass.
        assert!(is_control_packet(&[0x80, 200, 0x00, 0x06]));
        assert!(is_control_packet(&[0x80, 201, 0x00, 0x01]));
        assert!(is_control_packet(&[0x81, 205, 0x00, 0x03]));
        assert!(is_control_packet(&[0x81, 206, 0x00, 0x02]));
        // SRTP media (even tiny 80-byte Opus or P-frame tail, marker=0 or marker=1) never bypasses.
        assert!(!is_control_packet(&[0x80, 111, 0x00, 0x01])); // Opus PT 111, M=0
        assert!(!is_control_packet(&[0x80, 111 | 0x80, 0x00, 0x01])); // Opus PT 111, M=1 (239)
        assert!(!is_control_packet(&[0x80, 96, 0x00, 0x01])); // Video PT 96, M=0
        assert!(!is_control_packet(&[0x80, 96 | 0x80, 0x00, 0x01])); // Video PT 96, M=1 (224)
        assert!(!is_control_packet(&[0x80, 127 | 0x80, 0x00, 0x01])); // H264 PT 127, M=1 (255)
    }

    #[test]
    fn pacer_resets_on_zero_and_drops_dest() {
        struct Sink;
        impl UdpTransport for Sink {
            fn send_to(&self, buf: &[u8], _addr: SocketAddr) -> std::io::Result<usize> {
                Ok(buf.len())
            }
            fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
                Err(std::io::Error::from(ErrorKind::WouldBlock))
            }
        }

        let t0 = Instant::now();
        let mut pacer = ShardPacer::new(t0);
        let counters = ShardCounters::new();
        let a1: SocketAddr = "10.0.0.1:40000".parse().unwrap();
        let a2: SocketAddr = "10.0.0.2:40001".parse().unwrap();
        let media = vec![0x80, 96, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0];

        pacer.set_viewer_count(2);
        // Drain initial burst tokens then enqueue packets for both destinations.
        for _ in 0..500 {
            pacer.send_or_enqueue(t0, a1, &media, false, &Sink, false, &counters);
            pacer.send_or_enqueue(t0, a2, &media, false, &Sink, false, &counters);
        }
        assert!(!pacer.queue.is_empty());

        pacer.drop_dest(a1);
        assert!(pacer.queue.iter().all(|(d, _)| *d == a2));
        assert!(!pacer.queue.is_empty());

        pacer.set_congested(true);
        pacer.set_viewer_count(0);
        assert!(pacer.queue.is_empty());
        assert!(!pacer.congested);
        assert!(!pacer.rate_initialized);
        assert_eq!(pacer.rate_bps, PACER_MIN_RATE_BPS);
    }

    #[test]
    fn pacer_sustains_high_bitrate_under_coarse_timer_wakeups() {
        struct Sink;
        impl UdpTransport for Sink {
            fn send_to(&self, buf: &[u8], _addr: SocketAddr) -> std::io::Result<usize> {
                Ok(buf.len())
            }
            fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
                Err(std::io::Error::from(ErrorKind::WouldBlock))
            }
        }

        let t0 = Instant::now();
        let mut pacer = ShardPacer::new(t0);
        let counters = ShardCounters::new();
        let dest: SocketAddr = "10.0.0.1:40000".parse().unwrap();
        let pkt = vec![0x80u8; 1200];

        // Seed a 15 Mbps (1.875 MB/s) stream for 1 viewer and simulate 30fps frames
        // with 5ms coarse OS timer wakeups (e.g. Windows recv_timeout oversleep).
        pacer.set_viewer_count(1);
        pacer.seed_ingest_bps(1_875_000);
        assert!(pacer.rate_initialized);

        let mut now = t0;
        let mut sent_frames_pkts = 0u64;
        for frame in 0..60u64 {
            // 2-second keyframe = 200 packets (~240 KB); P-frame = 48 packets (~57.6 KB).
            let count = if frame % 60 == 0 { 200 } else { 48 };
            for _ in 0..count {
                pacer.send_or_enqueue(now, dest, &pkt, false, &Sink, false, &counters);
                sent_frames_pkts += 1;
            }
            // Advance 33ms in 5ms coarse timer steps.
            for _ in 0..6 {
                now += Duration::from_millis(5);
                pacer.flush(now, &Sink, false, &counters);
            }
            now += Duration::from_millis(3);
            pacer.flush(now, &Sink, false, &counters);
        }
        // Drain tail.
        for _ in 0..20 {
            now += Duration::from_millis(5);
            pacer.flush(now, &Sink, false, &counters);
        }

        let (_, out_pkts, udp_drops, ..) = counters.take_interval();
        assert_eq!(
            udp_drops, 0,
            "expected zero drops at 15 Mbps under 5ms timer wakeups"
        );
        assert_eq!(out_pkts, sent_frames_pkts);
        assert!(pacer.queue.is_empty());
    }

    #[test]
    fn pacer_retries_would_block_without_dropping() {
        struct FlakySink {
            block: AtomicBool,
        }
        impl UdpTransport for FlakySink {
            fn send_to(&self, buf: &[u8], _addr: SocketAddr) -> std::io::Result<usize> {
                if self.block.load(Ordering::Relaxed) {
                    Err(std::io::Error::from(ErrorKind::WouldBlock))
                } else {
                    Ok(buf.len())
                }
            }
            fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
                Err(std::io::Error::from(ErrorKind::WouldBlock))
            }
        }

        let t0 = Instant::now();
        let mut pacer = ShardPacer::new(t0);
        let counters = ShardCounters::new();
        let dest: SocketAddr = "10.0.0.1:40000".parse().unwrap();
        let pkt = vec![0x80u8; 1000];
        let sink = FlakySink {
            block: AtomicBool::new(true),
        };

        pacer.set_viewer_count(1);
        for _ in 0..5 {
            pacer.send_or_enqueue(t0, dest, &pkt, false, &sink, false, &counters);
        }
        assert_eq!(pacer.queue.len(), 5);
        let (_, out_pkts, udp_drops, ..) = counters.take_interval();
        assert_eq!(out_pkts, 0);
        assert_eq!(udp_drops, 0);

        // Once socket becomes writable, all 5 packets flush cleanly across pacing ticks.
        sink.block.store(false, Ordering::Relaxed);
        pacer.flush(t0 + Duration::from_millis(10), &sink, false, &counters);
        pacer.flush(t0 + Duration::from_millis(20), &sink, false, &counters);
        assert!(pacer.queue.is_empty());
        let (_, out_pkts, udp_drops, ..) = counters.take_interval();
        assert_eq!(out_pkts, 5);
        assert_eq!(udp_drops, 0);
    }

    #[test]
    fn pacer_drains_high_backlog_even_when_congested() {
        let t0 = Instant::now();
        let mut pacer = ShardPacer::new(t0);
        pacer.set_viewer_count(1);
        pacer.seed_ingest_bps(1_500_000); // 12 Mbps
        pacer.set_congested(true);

        let dest: SocketAddr = "127.0.0.1:41002".parse().unwrap();
        let base_rate = pacer.rate_bps;

        // Low queue under congestion tightens pacing slightly below base rate.
        assert!(pacer.effective_rate_bps() < base_rate);

        // At 50% queue depth, congestion throttle relaxes back to base rate.
        let half = pacer.max_queue / 2;
        for _ in 0..half {
            pacer.queue.push_back((dest, vec![0x80u8; 1200]));
        }
        assert!((pacer.effective_rate_bps() - base_rate).abs() < 1.0);

        // At 75% queue depth, pacer boosts above base rate even while congested to avoid drops.
        while pacer.queue.len() < (pacer.max_queue * 3) / 4 {
            pacer.queue.push_back((dest, vec![0x80u8; 1200]));
        }
        assert!(pacer.effective_rate_bps() > base_rate);
    }

    #[test]
    fn pacer_boosts_on_queue_delay_for_low_bitrate_streams() {
        let t0 = Instant::now();
        let mut pacer = ShardPacer::new(t0);
        pacer.set_viewer_count(4);
        pacer.seed_ingest_bps(500_000); // 4 Mbps * 4 viewers = 16 Mbps (~2.3 MB/s paced)
        pacer.set_congested(true);

        let dest: SocketAddr = "127.0.0.1:41003".parse().unwrap();
        let base_rate = pacer.rate_bps;

        // 250 packets (~300 KB) is < 10% of max_queue (4096) but > 120ms of backlog at 16 Mbps.
        for _ in 0..250 {
            pacer.queue.push_back((dest, vec![0x80u8; 1200]));
            pacer.queued_bytes += 1200;
        }
        assert!(pacer.queue.len() < pacer.max_queue / 4);
        assert!(pacer.effective_rate_bps() > base_rate);

        // Removing the destination drops its queued bytes and restores low-queue behavior.
        pacer.drop_dest(dest);
        assert_eq!(pacer.queued_bytes, 0);
        assert!(pacer.effective_rate_bps() < base_rate);
    }

    #[test]
    fn audio_priority_drains_before_queued_video_and_rate_survives_audio_only() {
        struct Sink {
            first_len: std::sync::atomic::AtomicUsize,
        }
        impl UdpTransport for Sink {
            fn send_to(&self, buf: &[u8], _addr: SocketAddr) -> std::io::Result<usize> {
                let _ = self.first_len.compare_exchange(
                    0,
                    buf.len(),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
                Ok(buf.len())
            }
            fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
                Err(std::io::Error::from(ErrorKind::WouldBlock))
            }
        }

        let mut now = Instant::now();
        let mut pacer = ShardPacer::new(now);
        let counters = ShardCounters::new();
        let dest: SocketAddr = "127.0.0.1:41004".parse().unwrap();
        let sink = Sink {
            first_len: std::sync::atomic::AtomicUsize::new(0),
        };

        // 15 Mbps video rate preserved when viewer switches to audio-only.
        pacer.set_viewer_count(1);
        pacer.seed_ingest_bps(1_875_000);
        let initial_rate = pacer.rate_bps;
        pacer.set_video_viewer_count(0, 1_875_000);

        let audio = vec![0x80u8, 111, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0];
        let mut t = now;
        for _ in 0..800 {
            t += Duration::from_millis(5);
            pacer.send_or_enqueue(t, dest, &[0x80u8; 100], true, &sink, false, &counters);
        }
        assert!((pacer.rate_bps - initial_rate).abs() < 1.0);

        // Enqueue a video burst (draining tokens down below an audio packet), then send audio
        // with priority=true at the same instant: audio must transmit immediately without waiting.
        now = t;
        let video = vec![0x80u8; 1200];
        for _ in 0..30 {
            pacer.send_or_enqueue(now, dest, &video, false, &sink, false, &counters);
        }
        assert!(pacer.queue.len() > 0);
        sink.first_len.store(0, Ordering::Relaxed);
        pacer.send_or_enqueue(now, dest, &audio, true, &sink, false, &counters);
        assert_eq!(sink.first_len.load(Ordering::Relaxed), audio.len());
    }
}
