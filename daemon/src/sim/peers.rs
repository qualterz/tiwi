use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use str0m::change::{SdpAnswer, SdpPendingOffer};
use str0m::media::{Direction, KeyframeRequestKind, MediaKind, Mid, Pt};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, Input, Output, Rtc, RtcConfig};

use crate::relay::packetize::{DirectVideoConfig, EncodedFrame, VideoCodec};

/// Minimum & maximum WebRTC receiver reorder/RTX playout buffer window.
/// Scales with observed RTT (`clamp(1.5 * rtt + 80ms, 200ms, 600ms)`) so high-RTT paths
/// (`intl`, `starlink`) allow real NACK/RTX round-trips before declaring a GOP gap.
const JITTER_BUFFER_MIN_WAIT: Duration = Duration::from_millis(200);
const JITTER_BUFFER_MAX_WAIT: Duration = Duration::from_millis(600);
/// Opus 20ms packet cadence (50 pps @ ~128 kbps = 320 bytes/pkt).
const AUDIO_FRAME_INTERVAL: Duration = Duration::from_millis(20);
const AUDIO_PACKET_BYTES: usize = 320;

/// Synthetic H.264 + Opus encoder configuration (models OBS output without pixel encoding).
#[derive(Debug, Clone)]
pub struct EncoderConfig {
    pub bitrate_kbps: u32,
    pub fps: u32,
    pub gop_frames: u32,
    pub keyframe_multiplier: f64,
    /// Relative P-frame VBR jitter amplitude (e.g. 0.15 = +/-15% with periodic scene motion spikes).
    pub vbr_jitter: f64,
    /// Emit 20ms 128 kbps Opus audio packets alongside video.
    pub audio_enabled: bool,
    /// Optional periodic GPU/encoder stall interval + duration (dumps catch-up burst when stall ends).
    pub stall_every: Option<Duration>,
    pub stall_duration: Duration,
    pub pli_cooldown: Duration,
}

impl EncoderConfig {
    pub fn new(bitrate_kbps: u32, fps: u32) -> Self {
        let fps = fps.max(1);
        Self {
            bitrate_kbps,
            fps,
            gop_frames: fps.saturating_mul(2).max(1),
            keyframe_multiplier: 6.0,
            ..Self::default()
        }
    }
}

impl Default for EncoderConfig {
    fn default() -> Self {
        Self {
            bitrate_kbps: 8_000,
            fps: 60,
            gop_frames: 120,
            keyframe_multiplier: 6.0,
            vbr_jitter: 0.15,
            audio_enabled: true,
            stall_every: None,
            stall_duration: Duration::from_millis(200),
            pli_cooldown: Duration::from_secs(1),
        }
    }
}

/// Synthetic H.264 + Opus producer simulating OBS encoded frame cadence, VBR spikes, PLIs, and GPU stalls.
pub struct SyntheticEncoder {
    cfg: EncoderConfig,
    rng: StdRng,
    frame_interval: Duration,
    keyframe_bytes: usize,
    pframe_bytes: usize,
    frame_idx: u64,
    audio_idx: u64,
    next_frame_at: Instant,
    next_audio_at: Instant,
    next_stall_at: Option<Instant>,
    stall_until: Option<Instant>,
    stalled_frames: u32,
    pending_pli: bool,
    last_pli_at: Option<Instant>,
}

impl SyntheticEncoder {
    pub fn new(cfg: EncoderConfig, start: Instant, seed: u64) -> Self {
        let fps = cfg.fps.max(1);
        let gop = cfg.gop_frames.max(1) as f64;
        let avg_bytes = (cfg.bitrate_kbps as f64 * 1_000.0 / 8.0) / fps as f64;
        let kf_mult = cfg.keyframe_multiplier.clamp(1.0, gop);
        let keyframe_bytes = (avg_bytes * kf_mult).round().max(1_000.0) as usize;
        let pframe_bytes = if gop > 1.0 {
            ((avg_bytes * gop - keyframe_bytes as f64) / (gop - 1.0))
                .round()
                .max(200.0) as usize
        } else {
            keyframe_bytes
        };
        let frame_interval = Duration::from_secs_f64(1.0 / fps as f64);
        let next_stall_at = cfg.stall_every.map(|d| start + d);

        Self {
            cfg,
            rng: StdRng::seed_from_u64(seed ^ 0xE4C0_DE01),
            frame_interval,
            keyframe_bytes,
            pframe_bytes,
            frame_idx: 0,
            audio_idx: 0,
            next_frame_at: start,
            next_audio_at: start,
            next_stall_at,
            stall_until: None,
            stalled_frames: 0,
            pending_pli: false,
            last_pli_at: None,
        }
    }

    pub fn video_config(&self) -> DirectVideoConfig {
        let sps_pps = vec![
            0, 0, 0, 1, 0x67, 0x64, 0x00, 0x28, 0xAC, 0xD9, // SPS
            0, 0, 0, 1, 0x68, 0xEB, 0xEC, 0xB2, // PPS
        ];
        DirectVideoConfig {
            codec: VideoCodec::H264,
            extra_data: sps_pps,
        }
    }

    pub fn request_pli(&mut self, now: Instant) -> bool {
        let cooled = self
            .last_pli_at
            .is_none_or(|last| now.saturating_duration_since(last) >= self.cfg.pli_cooldown);
        if cooled {
            self.pending_pli = true;
            self.last_pli_at = Some(now);
            true
        } else {
            false
        }
    }

    pub fn next_deadline(&self) -> Instant {
        let mut next = self.stall_until.unwrap_or(self.next_frame_at);
        if self.stall_until.is_none()
            && let Some(stall_at) = self.next_stall_at
        {
            next = next.min(stall_at);
        }
        if self.cfg.audio_enabled {
            next = next.min(self.next_audio_at);
        }
        next
    }

    /// Emits any video & audio frames due at `now` (including GPU-stall catch-up bursts).
    pub fn poll_frames(&mut self, now: Instant, out: &mut Vec<EncodedFrame>) {
        out.clear();

        if self.cfg.audio_enabled {
            while self.next_audio_at <= now {
                out.push(self.make_audio_frame());
                self.next_audio_at += AUDIO_FRAME_INTERVAL;
            }
        }

        if let Some(until) = self.stall_until {
            if now < until {
                return;
            }
            self.stall_until = None;
            let burst = self.stalled_frames.min(16);
            self.stalled_frames = 0;
            for _ in 0..burst {
                out.push(self.make_video_frame());
            }
            self.next_frame_at = now + self.frame_interval;
            return;
        }

        if let Some(stall_at) = self.next_stall_at
            && now >= stall_at
        {
            let missed = (self.cfg.stall_duration.as_secs_f64() / self.frame_interval.as_secs_f64())
                .round()
                .max(1.0) as u32;
            self.stalled_frames = missed;
            self.stall_until = Some(now + self.cfg.stall_duration);
            self.next_stall_at = self
                .cfg
                .stall_every
                .map(|d| now + self.cfg.stall_duration + d);
            return;
        }

        while self.next_frame_at <= now {
            out.push(self.make_video_frame());
            self.next_frame_at += self.frame_interval;
        }
    }

    fn make_audio_frame(&mut self) -> EncodedFrame {
        let pts = self.audio_idx as i64;
        self.audio_idx += 1;
        EncodedFrame {
            is_video: false,
            is_keyframe: true,
            pts,
            timebase_num: 1,
            timebase_den: 50,
            data: vec![0xFCu8; AUDIO_PACKET_BYTES],
        }
    }

    fn make_video_frame(&mut self) -> EncodedFrame {
        let is_kf = self
            .frame_idx
            .is_multiple_of(self.cfg.gop_frames.max(1) as u64)
            || self.pending_pli;
        self.pending_pli = false;
        let base_size = if is_kf {
            self.keyframe_bytes
        } else {
            self.pframe_bytes
        };
        let size = if self.cfg.vbr_jitter > 0.0 && !is_kf {
            // Zero-mean periodic motion oscillation (+/-20% over ~4s) + random frame jitter,
            // preserving long-term average bitrate while exercising realistic VBV bursts.
            let phase = (self.frame_idx % (self.cfg.fps.max(1) as u64 * 4)) as f64
                / (self.cfg.fps.max(1) as f64 * 4.0);
            let scene_mult = if phase < 0.25 {
                1.20
            } else if phase >= 0.75 {
                0.80
            } else {
                1.0
            };
            let jitter_mult = 1.0
                + self
                    .rng
                    .gen_range(-self.cfg.vbr_jitter..=self.cfg.vbr_jitter);
            ((base_size as f64 * scene_mult * jitter_mult).round() as usize).max(200)
        } else {
            base_size
        };
        let mut data = vec![0xAAu8; size + 5];
        data[0..4].copy_from_slice(&[0, 0, 0, 1]);
        data[4] = if is_kf { 0x65 } else { 0x41 };

        let pts = self.frame_idx as i64;
        self.frame_idx += 1;

        EncodedFrame {
            is_video: true,
            is_keyframe: is_kf,
            pts,
            timebase_num: 1,
            timebase_den: self.cfg.fps.max(1),
            data,
        }
    }
}

/// Metadata for an emitted video frame used by viewers to verify completeness,
/// H.264 GOP decode dependencies, and glass-to-glass latency.
#[derive(Debug, Clone, Copy)]
pub struct SentFrameMeta {
    pub pkts: usize,
    pub frame_idx: u64,
    pub is_keyframe: bool,
    pub emitted_at: Instant,
}

/// Per-viewer frame, audio & RTP reception tracker.
#[derive(Debug, Default)]
pub struct ViewerTelemetry {
    pub joined_at: Option<Instant>,
    pub connected_at: Option<Instant>,
    pub first_decoded_frame_idx: Option<u64>,
    pub last_expected_frame_idx: Option<u64>,
    pub ttff_ms: Option<u64>,
    pub unique_rtp_pkts_rx: u64,
    pub audio_pkts_rx: u64,
    pub audio_pkts_expected: u64,
    pub frames_completed: u64,
    pub frames_decodable: u64,
    pub frames_expected: u64,
    pub pkts_expected: u64,
    pub max_freeze_ms: u64,
    pub freezes_over_250ms: u64,
    pub plis_sent: u64,
    pub rtt_samples_ms: Vec<u64>,
    pub e2e_latency_ms: Vec<u64>,
}

impl ViewerTelemetry {
    /// Exact number of frames emitted from this viewer's first decoded keyframe through session end.
    /// Falls back to `frames_expected` if the viewer never decoded a single frame.
    pub fn decodable_frames_expected(&self) -> u64 {
        match (self.first_decoded_frame_idx, self.last_expected_frame_idx) {
            (Some(first), Some(last)) if last >= first => last - first + 1,
            (Some(_), _) => self.frames_decodable.max(1),
            (None, _) => self.frames_expected,
        }
    }
}

struct RxFrame {
    seqs: HashSet<u16>,
    completed: bool,
}

#[derive(Debug, Clone, Copy)]
struct CompletedFrame {
    is_keyframe: bool,
    completed_at: Instant,
    emitted_at: Instant,
}

/// Real `str0m` WebRTC viewer peer driven by virtual time with a receiver reorder/jitter buffer.
pub struct SimViewer {
    pub group: String,
    pub baseline: bool,
    pub expect_connect: bool,
    pub local_addr: SocketAddr,
    pub rtc: Rtc,
    pub next_timeout: Instant,
    pub connected: bool,
    pub stalled_read: bool,
    pub video_mid: Option<Mid>,
    audio_mid: Option<Mid>,
    audio_pts: Vec<Pt>,
    pub telemetry: ViewerTelemetry,
    last_decoded_frame_at: Option<Instant>,
    last_decoded_frame_idx: Option<u64>,
    needs_keyframe: bool,
    last_pli_sent_at: Option<Instant>,
    rx_frames: HashMap<u32, RxFrame>,
    rx_frame_order: VecDeque<u32>,
    /// Ordered frame playout/reorder buffer keyed by `frame_idx`.
    ready_frames: BTreeMap<u64, CompletedFrame>,
}

impl SimViewer {
    /// Creates a new viewer peer and returns `(SimViewer, offer_sdp, pending_offer)`.
    pub fn new(
        now: Instant,
        group: String,
        baseline: bool,
        expect_connect: bool,
        local_addr: SocketAddr,
    ) -> (Self, String, SdpPendingOffer) {
        let mut rtc = RtcConfig::new()
            .set_rtp_mode(true)
            .set_stats_interval(Some(Duration::from_secs(1)))
            .build(now);
        rtc.add_local_candidate(Candidate::host(local_addr, "udp").unwrap());

        let mut change = rtc.sdp_api();
        let video_mid = change.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
        let audio_mid = change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
        let (offer, pending) = change.apply().unwrap();
        let offer_sdp = offer.to_sdp_string();

        let telemetry = ViewerTelemetry {
            joined_at: Some(now),
            ..ViewerTelemetry::default()
        };

        let viewer = Self {
            group,
            baseline,
            expect_connect,
            local_addr,
            rtc,
            next_timeout: now,
            connected: false,
            stalled_read: false,
            video_mid: Some(video_mid),
            audio_mid: Some(audio_mid),
            audio_pts: Vec::new(),
            telemetry,
            last_decoded_frame_at: None,
            last_decoded_frame_idx: None,
            needs_keyframe: false,
            last_pli_sent_at: None,
            rx_frames: HashMap::new(),
            rx_frame_order: VecDeque::new(),
            ready_frames: BTreeMap::new(),
        };
        (viewer, offer_sdp, pending)
    }

    pub fn accept_answer(
        &mut self,
        pending: SdpPendingOffer,
        answer_sdp: &str,
    ) -> Result<(), String> {
        let answer = SdpAnswer::from_sdp_string(answer_sdp)
            .map_err(|e| format!("Invalid answer SDP: {e}"))?;
        self.rtc
            .sdp_api()
            .accept_answer(pending, answer)
            .map_err(|e| format!("accept_answer failed: {e}"))?;
        if let Some(mid) = self.audio_mid
            && let Some(med) = self.rtc.media(mid)
        {
            self.audio_pts = med.remote_pts().to_vec();
        }
        Ok(())
    }

    pub fn handle_receive(&mut self, now: Instant, src: SocketAddr, data: &[u8]) {
        if let Ok(r) = Receive::new(Protocol::Udp, src, self.local_addr, data) {
            let _ = self.rtc.handle_input(Input::Receive(now, r));
        }
    }

    /// RTT-adaptive reorder/RTX wait budget: `clamp(1.5 * latest_rtt + 80ms, 200ms, 600ms)`.
    pub fn jitter_buffer_wait(&self) -> Duration {
        let Some(&rtt_ms) = self.telemetry.rtt_samples_ms.last() else {
            return JITTER_BUFFER_MIN_WAIT;
        };
        let budget_ms = (rtt_ms as f64 * 1.5 + 80.0).round() as u64;
        Duration::from_millis(budget_ms).clamp(JITTER_BUFFER_MIN_WAIT, JITTER_BUFFER_MAX_WAIT)
    }

    /// Earliest wakeup needed by this viewer (either `str0m` timeout or jitter-buffer deadline).
    pub fn next_wakeup(&self) -> Instant {
        let mut next = self.next_timeout;
        if let Some((_, first_f)) = self.ready_frames.iter().next() {
            next = next.min(first_f.completed_at + self.jitter_buffer_wait());
        }
        next
    }

    pub fn handle_timeout(&mut self, now: Instant) {
        if now >= self.next_timeout && self.rtc.is_alive() {
            let _ = self.rtc.handle_input(Input::Timeout(now));
        }
        self.flush_jitter_buffer(now);

        // If connected and video has frozen for >= 500ms or hit an unrecovered GOP gap, request a PLI.
        let frozen = self
            .last_decoded_frame_at
            .or(self.telemetry.connected_at)
            .is_some_and(|last| now.saturating_duration_since(last) >= Duration::from_millis(500));
        if self.connected
            && self.rtc.is_alive()
            && !self.stalled_read
            && (frozen || self.needs_keyframe)
            && let Some(mid) = self.video_mid
            && self
                .last_pli_sent_at
                .is_none_or(|t| now.saturating_duration_since(t) >= Duration::from_secs(1))
            && let Some(rx) = self.rtc.direct_api().stream_rx_by_mid(mid, None)
        {
            rx.request_keyframe(KeyframeRequestKind::Pli);
            self.last_pli_sent_at = Some(now);
            self.telemetry.plis_sent += 1;
        }
    }

    /// Current ongoing freeze duration in milliseconds (0 if decodable frames are arriving smoothly).
    pub fn current_freeze_ms(&self, now: Instant) -> u64 {
        if !self.connected {
            return 0;
        }
        self.last_decoded_frame_at
            .map(|last| now.saturating_duration_since(last).as_millis() as u64)
            .unwrap_or_else(|| {
                // Connected but still waiting for first decodable frame: only report as freeze after 1s.
                self.telemetry
                    .connected_at
                    .map(|c| {
                        let wait = now.saturating_duration_since(c).as_millis() as u64;
                        if wait >= 1_000 { wait } else { 0 }
                    })
                    .unwrap_or(0)
            })
    }

    fn record_freeze_gap(&mut self, now: Instant) {
        if let Some(prev) = self.last_decoded_frame_at {
            let gap_ms = now.saturating_duration_since(prev).as_millis() as u64;
            if gap_ms > self.telemetry.max_freeze_ms {
                self.telemetry.max_freeze_ms = gap_ms;
            }
            if gap_ms > 250 {
                self.telemetry.freezes_over_250ms += 1;
            }
        }
    }

    fn decode_frame(&mut self, now: Instant, frame_idx: u64, f: CompletedFrame) {
        self.telemetry.frames_decodable += 1;
        self.last_decoded_frame_idx = Some(frame_idx);
        self.needs_keyframe = false;

        if self.telemetry.first_decoded_frame_idx.is_none() {
            self.telemetry.first_decoded_frame_idx = Some(frame_idx);
            if let Some(joined) = self.telemetry.joined_at {
                self.telemetry.ttff_ms =
                    Some(now.saturating_duration_since(joined).as_millis() as u64);
            }
        } else {
            self.record_freeze_gap(now);
        }
        self.last_decoded_frame_at = Some(now);

        let e2e_ms = now.saturating_duration_since(f.emitted_at).as_millis() as u64;
        self.telemetry.e2e_latency_ms.push(e2e_ms);
    }

    /// Reorders completed frames across wireless jitter and NACK/RTX recovery windows
    /// before declaring an unrecovered GOP gap (modeling libwebrtc's `FrameBuffer`).
    fn flush_jitter_buffer(&mut self, now: Instant) {
        let max_wait = self.jitter_buffer_wait();
        loop {
            let Some(prev) = self.last_decoded_frame_idx else {
                let first_kf = self
                    .ready_frames
                    .iter()
                    .find(|(_, f)| f.is_keyframe)
                    .map(|(&idx, _)| idx);
                let Some(kf_idx) = first_kf else {
                    self.ready_frames
                        .retain(|_, f| now.saturating_duration_since(f.completed_at) <= max_wait);
                    break;
                };
                self.ready_frames.retain(|&idx, _| idx >= kf_idx);
                let f = self.ready_frames.remove(&kf_idx).unwrap();
                self.decode_frame(now, kf_idx, f);
                continue;
            };

            self.ready_frames.retain(|&idx, _| idx > prev);

            // Fast path: next sequential frame is ready -> decode immediately with 0ms added delay.
            if let Some(next_f) = self.ready_frames.remove(&(prev + 1)) {
                self.decode_frame(now, prev + 1, next_f);
                continue;
            }

            // If we already declared a GOP gap and requested a keyframe, jump to any arriving keyframe immediately.
            if self.needs_keyframe {
                if let Some(kf_idx) = self
                    .ready_frames
                    .iter()
                    .find(|(_, f)| f.is_keyframe)
                    .map(|(&idx, _)| idx)
                {
                    self.ready_frames.retain(|&idx, _| idx >= kf_idx);
                    let f = self.ready_frames.remove(&kf_idx).unwrap();
                    self.decode_frame(now, kf_idx, f);
                    continue;
                }
                self.ready_frames.clear();
                break;
            }

            // Gap at `prev + 1`: check if our earliest buffered future frame has timed out.
            let Some((_, first_f)) = self.ready_frames.iter().next() else {
                break;
            };
            if now.saturating_duration_since(first_f.completed_at) < max_wait {
                break;
            }

            // RTX window expired for `prev + 1`. If a newer keyframe is buffered, jump to it.
            if let Some(kf_idx) = self
                .ready_frames
                .iter()
                .find(|(_, f)| f.is_keyframe)
                .map(|(&idx, _)| idx)
            {
                self.ready_frames.retain(|&idx, _| idx >= kf_idx);
                let f = self.ready_frames.remove(&kf_idx).unwrap();
                self.decode_frame(now, kf_idx, f);
                continue;
            }

            // Genuine unrecovered frame loss: flag PLI and discard all un-decodable P-frames.
            self.needs_keyframe = true;
            self.ready_frames.clear();
            break;
        }
    }

    /// Drains `str0m` outputs, sending UDP datagrams via `send_fn` and updating frame/RTT stats.
    pub fn drain<F>(
        &mut self,
        now: Instant,
        sent_frames: &HashMap<u32, SentFrameMeta>,
        mut send_fn: F,
    ) where
        F: FnMut(&[u8]),
    {
        loop {
            match self.rtc.poll_output() {
                Ok(Output::Timeout(t)) => {
                    self.next_timeout = t;
                    break;
                }
                Ok(Output::Transmit(t)) => {
                    send_fn(&t.contents);
                }
                Ok(Output::Event(ev)) => match ev {
                    Event::Connected => {
                        self.connected = true;
                        self.telemetry.connected_at = Some(now);
                    }
                    Event::MediaAdded(m) => {
                        if m.kind == MediaKind::Video {
                            self.video_mid = Some(m.mid);
                        } else if m.kind == MediaKind::Audio
                            && let Some(med) = self.rtc.media(m.mid)
                        {
                            self.audio_pts = med.remote_pts().to_vec();
                        }
                    }
                    Event::PeerStats(stats) => {
                        let rtt = stats.rtt.or_else(|| {
                            stats
                                .selected_candidate_pair
                                .and_then(|p| p.current_round_trip_time)
                        });
                        if let Some(r) = rtt {
                            self.telemetry.rtt_samples_ms.push(r.as_millis() as u64);
                        }
                    }
                    Event::RtpPacket(pkt) => {
                        if self.audio_pts.contains(&pkt.header.payload_type) {
                            self.telemetry.audio_pkts_rx += 1;
                            continue;
                        }

                        let ts = pkt.header.timestamp;
                        let seq = pkt.header.sequence_number;

                        let frame = self.rx_frames.entry(ts).or_insert_with(|| {
                            self.rx_frame_order.push_back(ts);
                            RxFrame {
                                seqs: HashSet::new(),
                                completed: false,
                            }
                        });
                        if frame.seqs.insert(seq) {
                            self.telemetry.unique_rtp_pkts_rx += 1;
                        }

                        if !frame.completed
                            && let Some(&meta) = sent_frames.get(&ts)
                            && frame.seqs.len() >= meta.pkts
                        {
                            frame.completed = true;
                            self.telemetry.frames_completed += 1;
                            if self
                                .last_decoded_frame_idx
                                .is_none_or(|prev| meta.frame_idx > prev)
                            {
                                self.ready_frames.insert(
                                    meta.frame_idx,
                                    CompletedFrame {
                                        is_keyframe: meta.is_keyframe,
                                        completed_at: now,
                                        emitted_at: meta.emitted_at,
                                    },
                                );
                                self.flush_jitter_buffer(now);
                            }
                        }

                        while self.rx_frame_order.len() > 240 {
                            if let Some(old_ts) = self.rx_frame_order.pop_front() {
                                self.rx_frames.remove(&old_ts);
                            }
                        }
                    }
                    _ => {}
                },
                Err(_) => break,
            }
        }
    }

    pub fn finalize_freeze(&mut self, end: Instant) {
        self.flush_jitter_buffer(end);
        if self.connected {
            if self.last_decoded_frame_at.is_some() {
                self.record_freeze_gap(end);
            } else if let Some(conn) = self.telemetry.connected_at {
                // Connected but never decoded a single frame.
                let gap_ms = end.saturating_duration_since(conn).as_millis() as u64;
                if gap_ms > 500 {
                    self.telemetry.max_freeze_ms = self.telemetry.max_freeze_ms.max(gap_ms);
                    self.telemetry.freezes_over_250ms += 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    fn dummy_viewer(t0: Instant) -> SimViewer {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 1, 0, 1)), 40000);
        let (mut v, _, _) = SimViewer::new(t0, "wired".to_string(), true, true, addr);
        v.connected = true;
        v.telemetry.connected_at = Some(t0);
        v
    }

    #[test]
    fn jitter_buffer_reorders_out_of_order_frames_without_bogus_pli() {
        let t0 = Instant::now();
        let mut v = dummy_viewer(t0);

        v.ready_frames.insert(
            0,
            CompletedFrame {
                is_keyframe: true,
                completed_at: t0 + Duration::from_millis(50),
                emitted_at: t0,
            },
        );
        v.flush_jitter_buffer(t0 + Duration::from_millis(50));
        assert_eq!(v.telemetry.frames_decodable, 1);
        assert_eq!(v.telemetry.ttff_ms, Some(50));
        assert!(!v.needs_keyframe);

        v.ready_frames.insert(
            2,
            CompletedFrame {
                is_keyframe: false,
                completed_at: t0 + Duration::from_millis(83),
                emitted_at: t0 + Duration::from_millis(33),
            },
        );
        v.flush_jitter_buffer(t0 + Duration::from_millis(83));
        assert_eq!(v.telemetry.frames_decodable, 1);
        assert!(!v.needs_keyframe, "should wait inside reorder window");

        v.ready_frames.insert(
            1,
            CompletedFrame {
                is_keyframe: false,
                completed_at: t0 + Duration::from_millis(123),
                emitted_at: t0 + Duration::from_millis(16),
            },
        );
        v.flush_jitter_buffer(t0 + Duration::from_millis(123));
        assert_eq!(v.telemetry.frames_decodable, 3);
        assert!(!v.needs_keyframe);
    }

    #[test]
    fn jitter_buffer_flags_pli_after_window_expires_and_recovers_on_keyframe() {
        let t0 = Instant::now();
        let mut v = dummy_viewer(t0);

        v.ready_frames.insert(
            0,
            CompletedFrame {
                is_keyframe: true,
                completed_at: t0 + Duration::from_millis(20),
                emitted_at: t0,
            },
        );
        v.flush_jitter_buffer(t0 + Duration::from_millis(20));

        v.ready_frames.insert(
            2,
            CompletedFrame {
                is_keyframe: false,
                completed_at: t0 + Duration::from_millis(50),
                emitted_at: t0 + Duration::from_millis(33),
            },
        );
        v.flush_jitter_buffer(t0 + Duration::from_millis(100));
        assert!(!v.needs_keyframe);

        v.flush_jitter_buffer(t0 + Duration::from_millis(260));
        assert!(v.needs_keyframe);
        assert!(v.ready_frames.is_empty());

        v.ready_frames.insert(
            10,
            CompletedFrame {
                is_keyframe: true,
                completed_at: t0 + Duration::from_millis(320),
                emitted_at: t0 + Duration::from_millis(300),
            },
        );
        v.flush_jitter_buffer(t0 + Duration::from_millis(320));
        assert_eq!(v.telemetry.frames_decodable, 2);
        assert!(!v.needs_keyframe);
        assert_eq!(v.telemetry.max_freeze_ms, 300);
    }

    #[test]
    fn jitter_buffer_wait_scales_with_observed_rtt() {
        let t0 = Instant::now();
        let mut v = dummy_viewer(t0);
        assert_eq!(v.jitter_buffer_wait(), Duration::from_millis(200));

        v.telemetry.rtt_samples_ms.push(20);
        assert_eq!(v.jitter_buffer_wait(), Duration::from_millis(200));

        v.telemetry.rtt_samples_ms.push(220);
        assert_eq!(v.jitter_buffer_wait(), Duration::from_millis(410));

        v.telemetry.rtt_samples_ms.push(500);
        assert_eq!(v.jitter_buffer_wait(), Duration::from_millis(600));
    }
}
