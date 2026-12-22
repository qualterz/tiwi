//! Caller-side per-viewer run reports and windowed telemetry metrics.
//!
//! The harness assembles these from the engine telemetry event stream — the caller folds
//! [`EventKind`](crate::engine::EventKind) viewer facts into per-viewer aggregation
//! ([`TelemetryAggregates`](super::telemetry::TelemetryAggregates)) and builds reports here;
//! the engine never composes reports itself.
//!
//! Cross-viewer cumulative totals for trace sample columns are a trace-local
//! concern and live inside the trace sample builder, not here.

use std::time::Duration;

use super::telemetry::ViewerTelemetry;

/// Computes percentage `num * 100 / den`, returning `None` when `den == 0`.
fn pct(num: u64, den: u64) -> Option<f64> {
    (den > 0).then(|| num as f64 * 100.0 / den as f64)
}

/// Cumulative or delta video/audio frame and PLI counters aggregated by the caller.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FrameCounters {
    /// Offered video frames while relay had `video_active`.
    pub frames_expected: u64,
    /// Active offered frames (excluding frames while viewer was frozen or video paused).
    pub frames_expected_active: u64,
    /// Completed frames reassembled from RTP.
    pub frames_completed: u64,
    /// Total frames decoded (including duplicates/recoveries).
    pub frames_decodable: u64,
    /// Contiguous forward frames decoded cleanly in order.
    pub frames_decodable_contiguous: u64,
    /// Active expected frames during contiguous spans (denominator for `decodable_pct`).
    pub frames_decodable_expected: u64,
    /// Expected frames emitted while relay waited for a keyframe.
    pub frames_blocked_awaiting_kf: u64,
    /// Frames dropped because they exceeded the jitter-buffer recovery budget.
    pub frames_dropped_late: u64,
    /// Buffered incomplete frames evicted or superseded before completion.
    pub frames_dropped_incomplete: u64,
    /// Completed frames rejected by H.264 NAL/marker integrity checks.
    pub frames_bitstream_invalid: u64,
    /// Late or duplicate frames behind the decoder high-water mark.
    pub frames_late_or_duplicate: u64,
    /// Audio RTP packets expected while audio forwarding was active.
    pub audio_pkts_expected: u64,
    /// Audio RTP packets actually received by the viewer.
    pub audio_pkts_rx: u64,
    /// PLI keyframe requests emitted by the viewer.
    pub plis_sent: u64,
}

impl FrameCounters {
    /// Computes per-counter delta since an earlier snapshot `prev` (saturating at zero).
    pub fn delta_since(self, prev: Self) -> Self {
        Self {
            frames_expected: self.frames_expected.saturating_sub(prev.frames_expected),
            frames_expected_active: self
                .frames_expected_active
                .saturating_sub(prev.frames_expected_active),
            frames_completed: self.frames_completed.saturating_sub(prev.frames_completed),
            frames_decodable: self.frames_decodable.saturating_sub(prev.frames_decodable),
            frames_decodable_contiguous: self
                .frames_decodable_contiguous
                .saturating_sub(prev.frames_decodable_contiguous),
            frames_decodable_expected: self
                .frames_decodable_expected
                .saturating_sub(prev.frames_decodable_expected),
            frames_blocked_awaiting_kf: self
                .frames_blocked_awaiting_kf
                .saturating_sub(prev.frames_blocked_awaiting_kf),
            frames_dropped_late: self
                .frames_dropped_late
                .saturating_sub(prev.frames_dropped_late),
            frames_dropped_incomplete: self
                .frames_dropped_incomplete
                .saturating_sub(prev.frames_dropped_incomplete),
            frames_bitstream_invalid: self
                .frames_bitstream_invalid
                .saturating_sub(prev.frames_bitstream_invalid),
            frames_late_or_duplicate: self
                .frames_late_or_duplicate
                .saturating_sub(prev.frames_late_or_duplicate),
            audio_pkts_expected: self
                .audio_pkts_expected
                .saturating_sub(prev.audio_pkts_expected),
            audio_pkts_rx: self.audio_pkts_rx.saturating_sub(prev.audio_pkts_rx),
            plis_sent: self.plis_sent.saturating_sub(prev.plis_sent),
        }
    }
}

/// Per-second viewer telemetry delta snapshot stored in the bounded 60-tick ring.
#[derive(Debug, Clone, Copy, Default)]
pub struct ViewerTick {
    /// Simulation second index (`1..=duration_s`).
    pub t_secs: u64,
    /// Per-second frame, audio, and PLI delta counters.
    pub counters: FrameCounters,
    /// P95 end-to-end latency in this second, if frames decoded.
    pub e2e_p95_ms: Option<u64>,
    /// Maximum end-to-end latency observed during this second.
    pub e2e_max_ms: Option<u64>,
}

impl ViewerTick {
    /// Contiguous decodable fraction relative to the active decoded span (`0.0..=100.0`).
    pub fn decodable_pct(&self) -> Option<f64> {
        pct(
            self.counters.frames_decodable_contiguous,
            self.counters.frames_decodable_expected,
        )
    }

    /// Contiguous decodable fraction relative to active expected frames (`0.0..=100.0`).
    pub fn decodable_expected_pct(&self) -> Option<f64> {
        pct(
            self.counters.frames_decodable_contiguous,
            self.counters.frames_expected_active,
        )
    }
}

/// Summary snapshot assembled for one viewer at departure or run completion.
#[derive(Debug, Clone)]
pub struct ViewerReport {
    /// Viewer identifier.
    pub id: String,
    /// Whether ICE/DTLS handshake completed.
    pub connected: bool,
    /// Whether both viewer and relay sessions remained connected and alive at exit/end.
    pub survived: bool,
    /// Total offered expected video frames on this viewer.
    pub frames_expected: u64,
    /// Active offered expected frames on this viewer.
    pub frames_expected_active: u64,
    /// Total decoded video frames on this viewer.
    pub frames_decodable: u64,
    /// Total contiguous forward decoded frames on this viewer.
    pub frames_decodable_contiguous: u64,
    /// Completed frames as a percentage of offered frames (`0.0..=100.0`).
    pub frame_delivery_pct: f64,
    /// Contiguous decoded frames as a percentage of expected decoded span.
    pub decodable_frame_pct: f64,
    /// Offered frames blocked while relay awaited a keyframe.
    pub frames_blocked_awaiting_kf: u64,
    /// Late jitter-buffer drops.
    pub frames_dropped_late: u64,
    /// Incomplete frame slots evicted under capacity pressure.
    pub frames_dropped_incomplete: u64,
    /// Completed frames failing H.264 NAL/marker validation.
    pub frames_bitstream_invalid: u64,
    /// Cumulative audio packets received by this viewer.
    pub audio_pkts_rx: u64,
    /// Received audio packets as a percentage of expected audio packets.
    pub audio_delivery_pct: f64,
    /// Time from join to first decoded video frame in milliseconds.
    pub ttff_ms: Option<u64>,
    /// 95th-percentile measured RTT in milliseconds.
    pub rtt_p95_ms: Option<u64>,
    /// 50th-percentile end-to-end latency in milliseconds.
    pub e2e_p50_ms: Option<u64>,
    /// 95th-percentile end-to-end latency in milliseconds.
    pub e2e_p95_ms: Option<u64>,
    /// Maximum freeze duration observed in milliseconds.
    pub max_freeze_ms: u64,
    /// Distinct freeze episodes exceeding threshold.
    pub freeze_count: u64,
    /// Cumulative freeze duration across episodes in milliseconds.
    pub total_freeze_ms: u64,
    /// Total keyframe PLI requests emitted by the viewer.
    pub plis_sent: u64,
    /// Bounded recent per-second telemetry ticks.
    pub ticks: Vec<ViewerTick>,
}

impl ViewerReport {
    /// Builds a report from the caller-side telemetry aggregation for one viewer.
    pub(crate) fn from_telemetry(id: &str, telemetry: &ViewerTelemetry, survived: bool) -> Self {
        let c = &telemetry.counters;
        Self {
            id: id.to_owned(),
            connected: telemetry.connected,
            survived,
            frames_expected: c.frames_expected,
            frames_expected_active: c.frames_expected_active,
            frames_decodable: c.frames_decodable,
            frames_decodable_contiguous: c.frames_decodable_contiguous,
            frame_delivery_pct: pct(c.frames_completed, c.frames_expected).unwrap_or(0.0),
            decodable_frame_pct: pct(c.frames_decodable_contiguous, c.frames_decodable_expected)
                .unwrap_or(0.0),
            frames_blocked_awaiting_kf: c.frames_blocked_awaiting_kf,
            frames_dropped_late: c.frames_dropped_late,
            frames_dropped_incomplete: c.frames_dropped_incomplete,
            frames_bitstream_invalid: c.frames_bitstream_invalid,
            audio_pkts_rx: c.audio_pkts_rx,
            audio_delivery_pct: pct(c.audio_pkts_rx, c.audio_pkts_expected).unwrap_or(0.0),
            ttff_ms: telemetry.ttff_ms(),
            rtt_p95_ms: telemetry.rtt_hist.percentile(0.95),
            e2e_p50_ms: telemetry.e2e_hist.percentile(0.50),
            e2e_p95_ms: telemetry.e2e_hist.percentile(0.95),
            max_freeze_ms: telemetry.max_freeze_ms,
            freeze_count: telemetry.freeze_count,
            total_freeze_ms: telemetry.total_freeze_ms,
            plis_sent: c.plis_sent,
            ticks: telemetry.ticks.iter().copied().collect(),
        }
    }

    /// Aggregates per-second metrics across `(start, end]`.
    pub fn window(&self, start: Duration, end: Duration) -> WindowStats {
        aggregate_window_ticks(self.ticks.iter(), start.as_secs(), end.as_secs())
    }
}

/// Aggregated statistics over a `(start_s, end_s]` window of viewer ticks.
#[derive(Debug, Clone, Copy, Default)]
pub struct WindowStats {
    /// Contiguous decodable percentage across the window (`0.0..=100.0`).
    pub decodable_pct: Option<f64>,
    /// Contiguous decodable percentage against active expected frames.
    pub decodable_expected_pct: Option<f64>,
    /// Worst per-second p95 end-to-end latency in the window.
    pub worst_p95_e2e_ms: Option<u64>,
    /// Active expected frames in the window.
    pub total_expected_active: u64,
    /// Contiguous decoded frames in the window.
    pub total_decodable_contiguous: u64,
    /// Total raw decode events in the window.
    pub total_decodable_raw: u64,
    /// Decoded expected span growth across the window.
    pub total_decodable_expected: u64,
    /// Expected audio RTP packets during the window.
    pub total_audio_expected: u64,
    /// Received audio RTP packets during the window.
    pub total_audio_rx: u64,
    /// Audio packet delivery percentage across the window (`0.0..=100.0`).
    pub audio_delivery_pct: Option<f64>,
    /// True when no post-keyframe expected span advance was recorded across the window.
    pub undetermined: bool,
    /// True when raw decodes exceeded the expected decoded span.
    pub overcount: bool,
    /// Late or duplicate decodes recorded during the window.
    pub late_or_duplicate: u64,
}

/// Aggregates viewer ticks across `(start_s, end_s]` into a [`WindowStats`].
pub fn aggregate_window_ticks<'a>(
    ticks: impl IntoIterator<Item = &'a ViewerTick>,
    start_s: u64,
    end_s: u64,
) -> WindowStats {
    let mut contig = 0u64;
    let mut raw = 0u64;
    let mut dec_exp = 0u64;
    let mut exp_active = 0u64;
    let mut audio_exp = 0u64;
    let mut audio_rx = 0u64;
    let mut lod = 0u64;
    let mut worst_p95: Option<u64> = None;

    for tick in ticks
        .into_iter()
        .filter(|t| t.t_secs > start_s && t.t_secs <= end_s)
    {
        let c = &tick.counters;
        contig += c.frames_decodable_contiguous;
        raw += c.frames_decodable;
        dec_exp += c.frames_decodable_expected;
        exp_active += c.frames_expected_active;
        audio_exp += c.audio_pkts_expected;
        audio_rx += c.audio_pkts_rx;
        lod += c.frames_late_or_duplicate;
        if let Some(p95) = tick.e2e_p95_ms {
            worst_p95 = Some(worst_p95.map_or(p95, |cur| cur.max(p95)));
        }
    }

    WindowStats {
        decodable_pct: pct(contig, dec_exp),
        decodable_expected_pct: pct(contig, exp_active),
        worst_p95_e2e_ms: worst_p95,
        total_expected_active: exp_active,
        total_decodable_contiguous: contig,
        total_decodable_raw: raw,
        total_decodable_expected: dec_exp,
        total_audio_expected: audio_exp,
        total_audio_rx: audio_rx,
        audio_delivery_pct: pct(audio_rx, audio_exp),
        undetermined: dec_exp == 0,
        overcount: raw > dec_exp,
        late_or_duplicate: lod,
    }
}
