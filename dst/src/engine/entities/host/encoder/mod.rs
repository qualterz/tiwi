//! Simulated media encoder emitting CBR/VBR H.264 video frames, 20 ms audio, and stalls.

mod view;

pub use view::EncoderView;

use std::time::Duration;

use rand::rngs::StdRng;

use tiwi_daemon::direct::packetize::{DirectVideoConfig, EncodedFrame, VideoCodec};

use crate::engine::time::SimTime;
use crate::random::{Exp, LogNormal, Range, Seed, StreamId};

/// Encoder profile for the simulated video and audio source.
///
/// This is an immutable profile: every field is frozen at construction. The
/// active target bitrate lives on [`EncoderState::bitrate_kbps`] and is the
/// only value mutated mid-run (via [`EncoderState::set_bitrate_kbps`]); the
/// [`bitrate_kbps`] field here is just its initial value. Fields with a
/// `0.0`/`None` sentinel disable the associated behavior.
#[derive(Debug, Clone, PartialEq)]
pub struct EncoderProfile {
    /// Initial target video bitrate in kbps (clamped to `>= 100`). Frozen at
    /// construction; the active target lives on [`EncoderState::bitrate_kbps`].
    pub bitrate_kbps: u32,
    /// Video frame rate in frames per second (clamped to `>= 1`).
    pub fps: u32,
    /// Number of frames per keyframe GOP (clamped to `>= 1`).
    pub gop_frames: u32,
    /// Ratio of keyframe size to average frame size before GOP capping.
    pub keyframe_mult: f64,
    /// Mean-centered log-normal sigma for VBR frame sizing (`0.0` disables VBR).
    pub vbr_sigma: f64,
    /// Symmetric per-frame capture jitter bound ([`Duration::ZERO`] disables jitter).
    pub frame_jitter: Duration,
    /// Mean wait between Poisson encoder stalls (`None` disables stalls).
    pub stall_poisson_mean: Option<Duration>,
    /// Median encoder stall duration.
    pub stall_duration: Duration,
    /// Log-normal spread for stall durations (`0.0` keeps stalls constant).
    pub stall_dur_sigma: f64,
    /// Optional elapsed time after which no further stalls are scheduled.
    pub stall_stop_at: Option<Duration>,
    /// Optional PLI cooldown (`None` models direct ingest that ignores PLIs).
    pub pli_cooldown: Option<Duration>,
    /// Video codec emitted by the simulated encoder (`H264`, `H265`, or `Av1`).
    pub codec: VideoCodec,
    /// Number of video frames between an accepted PLI and emitting the forced IDR/keyframe.
    pub pli_delay_frames: u32,
}

impl EncoderProfile {
    /// Creates a CBR H.264 source at `bitrate_kbps` and `fps` with a 2-second default GOP.
    pub fn cbr(bitrate_kbps: u32, fps: u32) -> Self {
        let fps = fps.max(1);
        Self {
            bitrate_kbps: bitrate_kbps.max(100),
            fps,
            gop_frames: fps.saturating_mul(2).max(1),
            keyframe_mult: 5.0,
            vbr_sigma: 0.0,
            frame_jitter: Duration::ZERO,
            stall_poisson_mean: None,
            stall_duration: Duration::from_millis(200),
            stall_dur_sigma: 0.0,
            stall_stop_at: None,
            pli_cooldown: None,
            codec: VideoCodec::H264,
            pli_delay_frames: 0,
        }
    }

    /// Selects the encoded video codec (`H264`, `H265`, or `Av1`).
    pub fn codec(mut self, codec: VideoCodec) -> Self {
        self.codec = codec;
        self
    }

    /// Sets encoder reaction delay in frames before fulfilling an accepted PLI.
    pub fn pli_delay_frames(mut self, frames: u32) -> Self {
        self.pli_delay_frames = frames;
        self
    }

    /// Overrides the keyframe GOP length in frames.
    pub fn gop_frames(mut self, gop_frames: u32) -> Self {
        self.gop_frames = gop_frames.max(1);
        self
    }

    /// Sets the keyframe size multiplier (`>= 1.0`).
    pub fn keyframe_mult(mut self, mult: f64) -> Self {
        self.keyframe_mult = mult.max(1.0);
        self
    }

    /// Sets the VBR size spread (`0.0..=1.0`).
    pub fn vbr_sigma(mut self, sigma: f64) -> Self {
        self.vbr_sigma = sigma.clamp(0.0, 1.0);
        self
    }

    /// Sets the symmetric per-frame capture jitter bound.
    pub fn frame_jitter(mut self, jitter: Duration) -> Self {
        self.frame_jitter = jitter;
        self
    }

    /// Enables Poisson-distributed encoder stalls.
    pub fn stall_poisson(
        mut self,
        mean_interval: Duration,
        median_dur: Duration,
        sigma: f64,
    ) -> Self {
        self.stall_poisson_mean = Some(mean_interval.max(Duration::from_millis(250)));
        self.stall_duration = median_dur.max(Duration::from_millis(20));
        self.stall_dur_sigma = sigma.clamp(0.0, 1.2);
        self
    }

    /// Stops scheduling new encoder stalls after `stop_at`.
    pub fn stall_stop_at(mut self, stop_at: Duration) -> Self {
        self.stall_stop_at = Some(stop_at);
        self
    }

    /// Enables PLI handling with the specified cooldown (relay transcode/ingest mode).
    pub fn pli_cooldown(mut self, cooldown: Duration) -> Self {
        self.pli_cooldown = Some(cooldown);
        self
    }

    fn frame_sizes(&self, bitrate_kbps: u32) -> (usize, usize) {
        let fps = self.fps.max(1);
        let gop = self.gop_frames.max(1) as f64;
        let bytes_per_sec = bitrate_kbps as f64 * 1_000.0 / 8.0;
        let avg_bytes = bytes_per_sec / fps as f64;
        let keyframe_bytes = (avg_bytes * self.keyframe_mult.clamp(1.0, gop))
            .min(bytes_per_sec)
            .round()
            .max(1_000.0) as usize;
        let pframe_bytes = if gop > 1.0 {
            ((avg_bytes * gop - keyframe_bytes as f64) / (gop - 1.0))
                .round()
                .max(200.0) as usize
        } else {
            keyframe_bytes
        };
        (keyframe_bytes, pframe_bytes)
    }
}

/// Cumulative counters emitted by `EncoderState`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct EncoderStats {
    /// Video frames produced by the simulated encoder.
    pub video_frames_emitted: u64,
    /// Keyframes produced (periodic GOP boundaries plus accepted PLIs).
    pub keyframes_emitted: u64,
    /// 20 ms audio frames produced.
    pub audio_frames_emitted: u64,
    /// Total encoded frame bytes (video + audio).
    pub bytes_emitted: u64,
    /// Number of encoder stalls initiated.
    pub stalls_started: u64,
    /// Video frames permanently dropped due to stall burst capping.
    pub stall_frames_dropped: u64,
    /// PLI requests accepted and queued for the next video frame.
    pub plis_accepted: u64,
    /// PLI requests rejected because cooldown was active or a PLI was already pending.
    pub plis_cooled_down: u64,
    /// PLI requests ignored because the source is in direct (no-PLI) mode.
    pub plis_ignored_direct: u64,
}

/// Live state of the simulated encoder with reusable scratch frame buffers.
pub struct EncoderState {
    /// Frozen encoder profile. Never mutated after construction; the active
    /// target bitrate is [`Self::bitrate_kbps`], not `cfg.bitrate_kbps`.
    pub cfg: EncoderProfile,
    /// Active target video bitrate in kbps. The only value mutated mid-run,
    /// via [`set_bitrate_kbps`].
    pub bitrate_kbps: u32,
    /// Cumulative encoder counters; read through [`EncoderView::stats`].
    pub(crate) stats: EncoderStats,
    rng: StdRng,
    frame_interval_us: u64,
    keyframe_bytes: usize,
    pframe_bytes: usize,
    frame_idx: u64,
    audio_idx: u64,
    frames_since_kf: u32,
    nominal_frame_at: SimTime,
    next_frame_at: SimTime,
    next_audio_at: SimTime,
    next_stall_at: Option<SimTime>,
    stall_stop_at: Option<SimTime>,
    stall_started_at: SimTime,
    stall_until: Option<SimTime>,
    stalled_frames: u32,
    pending_pli_delay: Option<u32>,
    last_pli_at: Option<SimTime>,
    scratch_video: EncodedFrame,
    scratch_audio: EncodedFrame,
}

impl EncoderState {
    /// Creates a new running encoder at `start` seeded from `(seed, StreamId::Source)`.
    /// Profile fields are clamped to their documented minimums before storage.
    pub fn new(cfg: EncoderProfile, start: SimTime, seed: Seed) -> Self {
        let cfg = EncoderProfile {
            bitrate_kbps: cfg.bitrate_kbps.max(100),
            fps: cfg.fps.max(1),
            gop_frames: cfg.gop_frames.max(1),
            ..cfg
        };
        let fps = cfg.fps;
        let bitrate_kbps = cfg.bitrate_kbps;
        let (keyframe_bytes, pframe_bytes) = cfg.frame_sizes(bitrate_kbps);
        let gop_frames = cfg.gop_frames;
        let stall_stop_at = cfg.stall_stop_at.map(|d| start + d);
        let mut s = Self {
            cfg,
            bitrate_kbps,
            stats: EncoderStats::default(),
            rng: seed.rng(StreamId::Source),
            frame_interval_us: (1_000_000.0 / fps as f64).round().max(1.0) as u64,
            keyframe_bytes,
            pframe_bytes,
            frame_idx: 0,
            audio_idx: 0,
            frames_since_kf: gop_frames,
            nominal_frame_at: start,
            next_frame_at: start,
            next_audio_at: start,
            next_stall_at: None,
            stall_stop_at,
            stall_started_at: start,
            stall_until: None,
            stalled_frames: 0,
            pending_pli_delay: None,
            last_pli_at: None,
            scratch_video: EncodedFrame {
                is_video: true,
                is_keyframe: true,
                pts: 0,
                timebase_num: 1,
                timebase_den: fps,
                data: Vec::with_capacity(keyframe_bytes + 5),
            },
            scratch_audio: EncodedFrame {
                is_video: false,
                is_keyframe: true,
                pts: 0,
                timebase_num: 1,
                timebase_den: 50,
                data: vec![0xFCu8; AUDIO_FRAME_BYTES],
            },
        };
        s.next_stall_at = s.schedule_next_stall(start);
        s
    }

    /// Returns codec parameter extra-data configuration for `FramePacketizer`.
    pub fn video_config(&self) -> DirectVideoConfig {
        let extra_data = match self.cfg.codec {
            VideoCodec::H264 => H264_SPS_PPS.to_vec(),
            VideoCodec::H265 => H265_VPS_SPS_PPS.to_vec(),
            VideoCodec::Av1 => Vec::new(),
        };
        DirectVideoConfig {
            codec: self.cfg.codec,
            extra_data,
        }
    }

    /// Adjusts the active target video bitrate and recalculates keyframe/P-frame sizes.
    pub fn set_bitrate_kbps(&mut self, bitrate_kbps: u32) {
        self.bitrate_kbps = bitrate_kbps.max(100);
        (self.keyframe_bytes, self.pframe_bytes) = self.cfg.frame_sizes(self.bitrate_kbps);
    }

    /// Requests a keyframe on an upcoming video frame subject to PLI cooldown and dedup.
    pub fn request_pli(&mut self, now: SimTime) -> bool {
        let Some(cooldown) = self.cfg.pli_cooldown else {
            self.stats.plis_ignored_direct += 1;
            return false;
        };
        if self.pending_pli_delay.is_some()
            || self
                .last_pli_at
                .is_some_and(|last| now.elapsed_since(last) < cooldown)
        {
            self.stats.plis_cooled_down += 1;
            return false;
        }
        self.pending_pli_delay = Some(self.cfg.pli_delay_frames);
        self.last_pli_at = Some(now);
        self.stats.plis_accepted += 1;
        true
    }

    /// Returns true while an encoder stall is currently active.
    pub fn is_stalled(&self) -> bool {
        self.stall_until.is_some()
    }

    /// Returns the next logical timestamp at which [`EncoderState::poll_each`] has work.
    pub fn next_deadline(&self) -> SimTime {
        let video_next = self.stall_until.unwrap_or_else(|| {
            self.next_stall_at.map_or(self.next_frame_at, |stall_at| {
                self.next_frame_at.min(stall_at)
            })
        });
        video_next.min(self.next_audio_at)
    }

    /// Advances the encoder clock to `now`, invoking `on_frame(&EncodedFrame, capture_at)`
    /// for each due audio/video frame without per-frame payload allocations.
    ///
    /// Returns `Some(stall_duration)` if an encoder stall started on this step.
    pub fn poll_each(
        &mut self,
        now: SimTime,
        mut on_frame: impl FnMut(&EncodedFrame, SimTime),
    ) -> Option<Duration> {
        self.emit_audio(now, &mut on_frame);
        if let Some(until) = self.stall_until {
            if now < until {
                return None;
            }
            self.end_stall(now, &mut on_frame);
            return None;
        }
        if let Some(stall_at) = self.next_stall_at
            && now >= stall_at
        {
            if self.stall_stop_at.is_some_and(|stop| now >= stop) {
                self.next_stall_at = None;
            } else {
                return Some(self.begin_stall(now));
            }
        }
        while self.next_frame_at <= now {
            let capture_at = self.next_frame_at;
            self.emit_video_frame(capture_at, &mut on_frame);
            self.schedule_next_frame(now);
        }
        None
    }

    fn emit_audio(&mut self, now: SimTime, on_frame: &mut impl FnMut(&EncodedFrame, SimTime)) {
        while self.next_audio_at <= now {
            self.scratch_audio.pts = self.audio_idx as i64;
            let len = match self.audio_idx % 4 {
                0 => 96,
                1 => 160,
                2 => 240,
                _ => AUDIO_FRAME_BYTES,
            };
            self.scratch_audio.data.resize(len, 0xFCu8);
            self.audio_idx += 1;
            self.stats.audio_frames_emitted += 1;
            self.stats.bytes_emitted += self.scratch_audio.data.len() as u64;
            on_frame(&self.scratch_audio, self.next_audio_at);
            self.next_audio_at = self.next_audio_at.saturating_add_micros(AUDIO_INTERVAL_US);
        }
    }

    fn emit_video_frame(
        &mut self,
        capture_at: SimTime,
        on_frame: &mut impl FnMut(&EncodedFrame, SimTime),
    ) {
        let gop_frames = self.cfg.gop_frames.max(1);
        let pli_ready = match self.pending_pli_delay {
            Some(0) => {
                self.pending_pli_delay = None;
                true
            }
            Some(rem) => {
                self.pending_pli_delay = Some(rem - 1);
                false
            }
            None => false,
        };
        let is_kf = pli_ready || self.frames_since_kf >= gop_frames;
        let (base_size, sigma_scale, min_mult, max_mult) = if is_kf {
            self.frames_since_kf = 1;
            self.stats.keyframes_emitted += 1;
            (self.keyframe_bytes, 0.35, 0.80, 1.30)
        } else {
            self.frames_since_kf += 1;
            (self.pframe_bytes, 1.0, 0.40, 2.50)
        };
        let payload_size = if self.cfg.vbr_sigma > 0.0 {
            let mult = LogNormal::new(1.0, self.cfg.vbr_sigma * sigma_scale)
                .sample_centered(&mut self.rng)
                .clamp(min_mult, max_mult);
            (base_size as f64 * mult).round().max(200.0) as usize
        } else {
            base_size
        };

        let include_aud = is_kf && self.stats.keyframes_emitted.is_multiple_of(2);
        let include_params = is_kf && self.stats.keyframes_emitted.is_multiple_of(3);
        let alt_params = is_kf && self.stats.keyframes_emitted.is_multiple_of(6);
        let multi_slice = payload_size >= 64 && self.stats.video_frames_emitted.is_multiple_of(4);
        let include_epb = payload_size >= 16 && self.stats.video_frames_emitted.is_multiple_of(5);
        match self.cfg.codec {
            VideoCodec::H264 => write_h264_frame(
                &mut self.scratch_video.data,
                payload_size,
                if is_kf { 0x65 } else { 0x41 },
                include_aud,
                include_params,
                alt_params,
                multi_slice,
                include_epb,
            ),
            VideoCodec::H265 => write_h265_frame(
                &mut self.scratch_video.data,
                payload_size,
                is_kf,
                include_aud,
                include_params,
                multi_slice,
                include_epb,
            ),
            VideoCodec::Av1 => write_av1_frame(&mut self.scratch_video.data, payload_size, is_kf),
        }
        self.scratch_video.is_keyframe = is_kf;
        self.scratch_video.pts = self.frame_idx as i64;
        self.scratch_video.timebase_den = self.cfg.fps.max(1);
        self.frame_idx += 1;

        self.stats.video_frames_emitted += 1;
        self.stats.bytes_emitted += self.scratch_video.data.len() as u64;
        on_frame(&self.scratch_video, capture_at);
    }

    fn begin_stall(&mut self, now: SimTime) -> Duration {
        let dur_us = if self.cfg.stall_dur_sigma > 0.0 {
            let median_ms = self.cfg.stall_duration.as_secs_f64() * 1_000.0;
            let ms = LogNormal::new(median_ms, self.cfg.stall_dur_sigma)
                .sample(&mut self.rng)
                .clamp(30.0, 1_500.0);
            (ms * 1_000.0).round() as u64
        } else {
            u64::try_from(self.cfg.stall_duration.as_micros()).unwrap_or(1_500_000)
        };
        let dur = Duration::from_micros(dur_us);
        self.stalled_frames = ((dur_us as f64) / (self.frame_interval_us as f64))
            .round()
            .max(1.0) as u32;
        self.stall_started_at = now;
        let end = now + dur;
        self.stall_until = Some(end);
        self.next_stall_at = self.schedule_next_stall(end);
        self.stats.stalls_started += 1;
        dur
    }

    fn end_stall(&mut self, now: SimTime, on_frame: &mut impl FnMut(&EncodedFrame, SimTime)) {
        self.stall_until = None;
        let burst = self.stalled_frames.min(STALL_BURST_CAP);
        let dropped = self.stalled_frames - burst;
        self.stalled_frames = 0;

        self.frame_idx += u64::from(dropped);
        self.frames_since_kf = self.frames_since_kf.saturating_add(dropped);
        self.stats.stall_frames_dropped += u64::from(dropped);

        for offset in 0..burst {
            let skip_us = u64::from(dropped + offset) * self.frame_interval_us;
            let capture_at = self
                .stall_started_at
                .saturating_add_micros(skip_us)
                .min(now);
            self.emit_video_frame(capture_at, on_frame);
        }
        self.nominal_frame_at = now;
        self.schedule_next_frame(now);
    }

    fn schedule_next_stall(&mut self, from: SimTime) -> Option<SimTime> {
        let mean_s = self.cfg.stall_poisson_mean?.as_secs_f64();
        let wait_us = (Exp::with_mean(mean_s)
            .sample(&mut self.rng)
            .clamp(0.5, 120.0)
            * 1_000_000.0)
            .round() as u64;
        let next = from.saturating_add_micros(wait_us);
        self.stall_stop_at
            .map_or(Some(next), |stop| (next < stop).then_some(next))
    }

    fn schedule_next_frame(&mut self, now: SimTime) {
        self.nominal_frame_at = self
            .nominal_frame_at
            .saturating_add_micros(self.frame_interval_us);
        if self.cfg.frame_jitter.is_zero() {
            self.next_frame_at = self.nominal_frame_at;
            return;
        }
        let max_j_us = (self.cfg.frame_jitter.as_secs_f64() * 1_000_000.0)
            .min(self.frame_interval_us as f64 * 0.4);
        let delta_us = Range::new(-max_j_us, max_j_us)
            .sample(&mut self.rng)
            .round() as i64;
        let target = if delta_us >= 0 {
            self.nominal_frame_at.saturating_add_micros(delta_us as u64)
        } else {
            self.nominal_frame_at
                .saturating_sub_micros(delta_us.unsigned_abs())
        };
        self.next_frame_at = target.max(now.saturating_add_micros(1_000));
    }
}

#[allow(clippy::too_many_arguments)]
fn write_h264_frame(
    buf: &mut Vec<u8>,
    payload_size: usize,
    nal_header: u8,
    include_aud: bool,
    include_sps_pps: bool,
    alt_params: bool,
    multi_slice: bool,
    include_epb: bool,
) {
    buf.clear();
    if include_aud {
        buf.extend_from_slice(&H264_AUD);
    }
    if include_sps_pps {
        let params = if alt_params {
            &H264_SPS_PPS_ALT
        } else {
            &H264_SPS_PPS
        };
        buf.extend_from_slice(params);
    }
    if multi_slice {
        let first_len = payload_size / 2;
        let second_len = payload_size - first_len;
        buf.extend_from_slice(&[0, 0, 0, 1, nal_header]);
        write_slice_body(buf, first_len, include_epb);
        // 3-byte Annex-B start code exercises both start-code lengths in FramePacketizer.
        buf.extend_from_slice(&[0, 0, 1, nal_header]);
        write_slice_body(buf, second_len, false);
    } else {
        buf.extend_from_slice(&[0, 0, 0, 1, nal_header]);
        write_slice_body(buf, payload_size, include_epb);
    }
}

fn write_h265_frame(
    buf: &mut Vec<u8>,
    payload_size: usize,
    is_kf: bool,
    include_aud: bool,
    include_params: bool,
    multi_slice: bool,
    include_epb: bool,
) {
    buf.clear();
    if include_aud {
        buf.extend_from_slice(&H265_AUD);
    }
    if include_params {
        buf.extend_from_slice(&H265_VPS_SPS_PPS);
    }
    let hdr = if is_kf {
        [0x26u8, 0x01]
    } else {
        [0x02u8, 0x01]
    };
    if multi_slice {
        let first_len = payload_size / 2;
        let second_len = payload_size - first_len;
        buf.extend_from_slice(&[0, 0, 0, 1, hdr[0], hdr[1]]);
        write_slice_body(buf, first_len, include_epb);
        buf.extend_from_slice(&[0, 0, 1, hdr[0], hdr[1]]);
        write_slice_body(buf, second_len, false);
    } else {
        buf.extend_from_slice(&[0, 0, 0, 1, hdr[0], hdr[1]]);
        write_slice_body(buf, payload_size, include_epb);
    }
}

fn write_av1_frame(buf: &mut Vec<u8>, payload_size: usize, is_kf: bool) {
    buf.clear();
    // OBU_TEMPORAL_DELIMITER (type 2, has_size=1, size=0)
    buf.extend_from_slice(&[0x12, 0x00]);
    if is_kf {
        // OBU_SEQUENCE_HEADER (type 1, has_size=1, size=4)
        buf.extend_from_slice(&[0x0A, 0x04, 0x00, 0x00, 0x00, 0x42]);
    }
    // OBU_FRAME (type 6, has_size=1) with LEB128 size field.
    buf.push(0x32);
    push_leb128(buf, payload_size);
    buf.resize(buf.len() + payload_size, 0xAA);
}

fn write_slice_body(buf: &mut Vec<u8>, len: usize, include_epb: bool) {
    if include_epb && len >= 4 {
        buf.extend_from_slice(&[0x00, 0x00, 0x03, 0x00]);
        buf.resize(buf.len() + (len - 4), 0xAA);
    } else {
        buf.resize(buf.len() + len, 0xAA);
    }
}

fn push_leb128(buf: &mut Vec<u8>, mut val: usize) {
    loop {
        let mut byte = (val & 0x7F) as u8;
        val >>= 7;
        if val != 0 {
            byte |= 0x80;
        }
        buf.push(byte);
        if val == 0 {
            break;
        }
    }
}

const H264_AUD: [u8; 6] = [0, 0, 0, 1, 0x09, 0xF0];
const H264_SPS_PPS: [u8; 18] = [
    0, 0, 0, 1, 0x67, 0x64, 0x00, 0x28, 0xAC, 0xD9, // SPS
    0, 0, 0, 1, 0x68, 0xEB, 0xEC, 0xB2, // PPS
];
const H264_SPS_PPS_ALT: [u8; 18] = [
    0, 0, 0, 1, 0x67, 0x64, 0x00, 0x29, 0xAC, 0xD9, // SPS (level 4.1)
    0, 0, 0, 1, 0x68, 0xEB, 0xEC, 0xB3, // PPS
];
const H265_AUD: [u8; 7] = [0, 0, 0, 1, 0x46, 0x01, 0x50];
const H265_VPS_SPS_PPS: [u8; 27] = [
    0, 0, 0, 1, 0x40, 0x01, 0x0C, 0x01, 0xFF, // VPS (type 32)
    0, 0, 0, 1, 0x42, 0x01, 0x01, 0x01, 0x60, // SPS (type 33)
    0, 0, 0, 1, 0x44, 0x01, 0xC0, 0xF2, 0xF0, // PPS (type 34)
];
const AUDIO_INTERVAL_US: u64 = 20_000;
const AUDIO_FRAME_BYTES: usize = 320;
const STALL_BURST_CAP: u32 = 16;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::engine::time::SimTime;
    use crate::random::Seed;

    use super::{EncoderProfile, EncoderState};

    #[test]
    fn cbr_bitrate_matches_target_and_pli_resets_gop() {
        let mut src = EncoderState::new(
            EncoderProfile::cbr(6_000, 60)
                .gop_frames(60)
                .pli_cooldown(Duration::from_secs(1)),
            SimTime::ZERO,
            Seed(1),
        );

        let mut video_bytes = 0usize;
        let mut kfs = Vec::new();
        for i in 0..120u64 {
            let t = SimTime::from_micros(i * 16_667);
            if i == 55 {
                assert!(src.request_pli(t));
                // Duplicate while pending cools down without accepting twice.
                assert!(!src.request_pli(t));
            }
            src.poll_each(t, |frame, _| {
                if frame.is_video {
                    video_bytes += frame.data.len() - 5;
                    if frame.is_keyframe {
                        kfs.push(frame.pts);
                    }
                }
            });
        }
        // Keyframes at 0 and 55; frame 60 must NOT emit a back-to-back keyframe.
        assert_eq!(kfs, vec![0, 55, 115]);
        assert!((video_bytes as f64 / 1_500_000.0 - 1.0).abs() < 0.05);
    }

    #[test]
    fn capped_stall_advances_pts_and_preserves_capture_timestamps() {
        let mut src = EncoderState::new(
            EncoderProfile::cbr(4_000, 60).stall_poisson(
                Duration::from_millis(250),
                Duration::from_millis(600),
                0.0,
            ),
            SimTime::ZERO,
            Seed(7),
        );

        let mut pts_list = Vec::new();
        let mut max_capture_lag_us = 0u64;
        for step in 0..300u64 {
            let t = SimTime::from_millis(step * 10);
            src.poll_each(t, |frame, capture_at| {
                if frame.is_video {
                    pts_list.push(frame.pts);
                    max_capture_lag_us = max_capture_lag_us.max(t.elapsed_micros(capture_at));
                }
            });
        }
        assert!(src.stats.stalls_started >= 1);
        assert!(src.stats.stall_frames_dropped >= 1);
        assert!(max_capture_lag_us > 100_000);
        assert!(pts_list.windows(2).all(|w| w[1] > w[0]));
        assert!(pts_list.last().copied().unwrap_or(0) > 120);
    }

    #[test]
    fn frame_jitter_clamps_to_forty_percent_of_frame_interval() {
        let mut src = EncoderState::new(
            EncoderProfile::cbr(4_000, 30).frame_jitter(Duration::from_millis(500)),
            SimTime::ZERO,
            Seed(3),
        );
        let max_offset_us = (src.frame_interval_us as f64 * 0.4).round() as u64 + 1;
        for _ in 0..100 {
            src.schedule_next_frame(SimTime::ZERO);
            let diff = src
                .next_frame_at
                .as_micros()
                .abs_diff(src.nominal_frame_at.as_micros());
            assert!(
                diff <= max_offset_us,
                "jitter diff {diff}us exceeded {max_offset_us}us"
            );
        }
    }

    #[test]
    fn emits_aud_inline_params_and_three_byte_multi_slice_frames() {
        let mut src = EncoderState::new(
            EncoderProfile::cbr(4_000, 30).gop_frames(1),
            SimTime::ZERO,
            Seed(1),
        );
        let mut saw_aud = false;
        let mut saw_inline_sps = false;
        let mut saw_3byte_slice = false;
        for i in 0..6u64 {
            src.poll_each(SimTime::from_millis(i * 40), |frame, _| {
                if !frame.is_video {
                    return;
                }
                if frame.data.starts_with(&super::H264_AUD) {
                    saw_aud = true;
                }
                if frame.data.windows(5).any(|w| w == [0, 0, 0, 1, 0x67]) {
                    saw_inline_sps = true;
                }
                if frame.data.windows(4).any(|w| w == [0, 0, 1, 0x65]) {
                    saw_3byte_slice = true;
                }
            });
        }
        assert!(saw_aud);
        assert!(saw_inline_sps);
        assert!(saw_3byte_slice);
    }
}
