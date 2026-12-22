use tiwi_daemon::relay::ViewerSession;
use tiwi_daemon::relay::metrics::is_viewer_congested;

use crate::engine::{ViewerStall, ViewerView, World};
use crate::harness::telemetry::{TelemetryAggregates, ViewerTelemetry};
use crate::histogram::LatencyHistogram;

use super::TraceSample;

pub(super) const RECOVERY_PROBE_ID: &str = "recovery";

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct ProbeSample {
    pub(super) connected: bool,
    pub(super) video_active: bool,
    pub(super) stalled: bool,
    pub(super) rtt_us: Option<u64>,
    pub(super) min_rtt_us: Option<u64>,
    pub(super) loss_bps: Option<u32>,
    pub(super) frames_decodable: u64,
    pub(super) frames_decodable_contiguous: u64,
    pub(super) frames_expected: u64,
    pub(super) frames_expected_active: u64,
    pub(super) frames_bitstream_invalid: u64,
    pub(super) audio_rx: u64,
    pub(super) max_freeze_ms: u64,
    pub(super) freeze_count: u64,
    pub(super) e2e_p95_ms: Option<u64>,
    pub(super) e2e_last_ms: Option<u64>,
    pub(super) jitter_buf_len: u32,
}

pub(super) fn probe_from_view(v: &ViewerView<'_>, telemetry: &ViewerTelemetry) -> ProbeSample {
    let c = &telemetry.counters;
    ProbeSample {
        connected: v.relay_connected(),
        video_active: v.video_active(),
        stalled: v.stall() != ViewerStall::None,
        rtt_us: v.rtt_us(),
        min_rtt_us: v.min_rtt_us(),
        loss_bps: v.loss().map(loss_to_bps),
        frames_decodable: c.frames_decodable,
        frames_decodable_contiguous: c.frames_decodable_contiguous,
        frames_expected: c.frames_expected,
        frames_expected_active: c.frames_expected_active,
        frames_bitstream_invalid: c.frames_bitstream_invalid,
        audio_rx: c.audio_pkts_rx,
        max_freeze_ms: telemetry.max_freeze_ms,
        freeze_count: telemetry.freeze_count,
        e2e_p95_ms: telemetry.e2e_hist.percentile(0.95),
        e2e_last_ms: telemetry.last_e2e_ms,
        jitter_buf_len: v.jitter_buf_len(),
    }
}

/// Connection, video, RTT, and loss statistics aggregated across relay sessions.
#[derive(Debug, Clone, Copy, Default)]
struct SessionAggregates {
    total: usize,
    connected: usize,
    congested: usize,
    video_active: usize,
    awaiting_kf: usize,
    rtt_p50_us: Option<u64>,
    rtt_max_us: Option<u64>,
    rtt_delta_max_us: Option<u64>,
    loss_max: Option<f32>,
}

fn session_stats<'a>(
    sessions: impl Iterator<Item = (&'a str, &'a ViewerSession)>,
) -> SessionAggregates {
    let mut rtts: Vec<u64> = Vec::new();
    let mut total = 0usize;
    let mut connected = 0usize;
    let mut congested = 0usize;
    let mut video_active = 0usize;
    let mut awaiting_kf = 0usize;
    let mut rtt_max_us = None;
    let mut rtt_delta_max_us = None;
    let mut loss_max: Option<f32> = None;

    for (_, session) in sessions {
        total += 1;
        if session.connected {
            connected += 1;
            video_active += usize::from(session.video_active);
            awaiting_kf += usize::from(session.awaiting_keyframe);
        }
        if is_viewer_congested(session.last_rtt, session.min_rtt, session.last_loss) {
            congested += 1;
        }
        if let Some(rtt) = session.last_rtt {
            let us = u64::try_from(rtt.as_micros()).unwrap_or(u64::MAX);
            rtts.push(us);
            rtt_max_us = Some(rtt_max_us.map_or(us, |m: u64| m.max(us)));
            if let Some(min_rtt) = session.min_rtt {
                let min_us = u64::try_from(min_rtt.as_micros()).unwrap_or(u64::MAX);
                let delta = us.saturating_sub(min_us);
                rtt_delta_max_us = Some(rtt_delta_max_us.map_or(delta, |m: u64| m.max(delta)));
            }
        }
        if let Some(loss) = session.last_loss {
            loss_max = Some(loss_max.map_or(loss, |m| m.max(loss)));
        }
    }

    rtts.sort_unstable();
    let rtt_p50_us = if rtts.is_empty() {
        None
    } else {
        let idx = ((rtts.len() - 1) as f64 * 0.50).round() as usize;
        Some(rtts[idx])
    };

    SessionAggregates {
        total,
        connected,
        congested,
        video_active,
        awaiting_kf,
        rtt_p50_us,
        rtt_max_us,
        rtt_delta_max_us,
        loss_max,
    }
}

/// Cumulative decoding and latency totals aggregated across active viewers.
#[derive(Debug, Clone, Default)]
struct SampleTotals {
    frames_decodable: u64,
    frames_decodable_contiguous: u64,
    frames_expected: u64,
    frames_expected_active: u64,
    frames_dropped_late: u64,
    frames_dropped_incomplete: u64,
    frames_bitstream_invalid: u64,
    audio_pkts_rx: u64,
    freeze_count: u64,
    e2e_hist: LatencyHistogram,
}

impl SampleTotals {
    /// Adds one live viewer's caller-side telemetry into the cumulative totals.
    fn add(&mut self, telemetry: &ViewerTelemetry) {
        let c = &telemetry.counters;
        self.frames_decodable += c.frames_decodable;
        self.frames_decodable_contiguous += c.frames_decodable_contiguous;
        self.frames_expected += c.frames_expected;
        self.frames_expected_active += c.frames_expected_active;
        self.frames_dropped_late += c.frames_dropped_late;
        self.frames_dropped_incomplete += c.frames_dropped_incomplete;
        self.frames_bitstream_invalid += c.frames_bitstream_invalid;
        self.audio_pkts_rx += c.audio_pkts_rx;
        self.freeze_count += telemetry.freeze_count;
        self.e2e_hist.merge(&telemetry.e2e_hist);
    }
}

pub(super) fn build_trace_sample(w: &World, aggregates: &TelemetryAggregates) -> TraceSample {
    let enc = w.encoder().stats();
    let relay_totals = w.relay().totals();
    let pacer = w.relay().pacer_stats();
    let sess = session_stats(w.relay().sessions());
    let net = w.net();
    let would_block = net.would_block();
    let mut totals = SampleTotals::default();
    let mut stalled = 0u32;
    for v in w.viewers() {
        if let Some(telemetry) = aggregates.live(v.id()) {
            totals.add(telemetry);
        }
        stalled += u32::from(v.stall() != ViewerStall::None);
    }

    TraceSample {
        seed: w.seed().0,
        elapsed_ms: w.now().as_millis(),
        in_bytes_total: relay_totals.rtp_bytes,
        in_pkts_total: relay_totals.rtp_pkts,
        in_frames_total: relay_totals.frames,
        in_keyframes_total: relay_totals.keyframes,
        source_bitrate_kbps: w.encoder().bitrate_kbps(),
        source_stalled: w.encoder().is_stalled(),
        source_stalls_total: enc.stalls_started,
        source_stall_frames_dropped_total: enc.stall_frames_dropped,
        source_plis_accepted_total: enc.plis_accepted,
        source_plis_cooled_down_total: enc.plis_cooled_down,
        source_plis_ignored_total: enc.plis_ignored_direct,
        out_bytes_total: net.host_tx_bytes_total(),
        out_pkts_total: net.host_tx_pkts_total(),
        udp_drops_total: relay_totals.udp_drops,
        pacer_drops_total: relay_totals.pacer_drops,
        send_errors_total: relay_totals.send_errors,
        pli_total: enc.plis_accepted,
        offers_rejected_total: relay_totals.offers_rejected,
        pacer_queued_bytes: pacer.queued_bytes as u64,
        pacer_queue_len: u32::try_from(pacer.queue_len).unwrap_or(u32::MAX),
        pacer_rate_bps: pacer.rate_bps.round().max(0.0) as u64,
        pacer_max_queue: u32::try_from(pacer.max_queue).unwrap_or(u32::MAX),
        pacer_congested: pacer.congested,
        host_uplink_cap_bps: net
            .host_uplink_cap_bps()
            .map(|bps| bps.round().max(0.0) as u64),
        host_uplink_queue_us: u32::try_from(net.host_uplink_queue_delay_us()).unwrap_or(u32::MAX),
        host_uplink_peak_queue_us: u32::try_from(net.host_uplink_peak_queue_delay_us())
            .unwrap_or(u32::MAX),
        host_blackout: net.host_blackout(),
        host_wouldblock_bps: (net.host_would_block_prob() * 10_000.0)
            .round()
            .clamp(0.0, 10_000.0) as u32,
        host_wouldblock_media_drops_total: would_block.media,
        host_wouldblock_ctrl_drops_total: would_block.ctrl,
        net_in_flight_pkts: u32::try_from(net.in_flight_pkts()).unwrap_or(u32::MAX),
        viewers_total: u32::try_from(sess.total).unwrap_or(u32::MAX),
        viewers_connected: u32::try_from(sess.connected).unwrap_or(u32::MAX),
        viewers_congested: u32::try_from(sess.congested).unwrap_or(u32::MAX),
        viewers_video_active: u32::try_from(sess.video_active).unwrap_or(u32::MAX),
        viewers_awaiting_kf: u32::try_from(sess.awaiting_kf).unwrap_or(u32::MAX),
        viewers_stalled: stalled,
        unreaped_dead_handshakes: u32::try_from(w.unreaped_dead_handshakes()).unwrap_or(u32::MAX),
        cleanup_ok: w.cleanup_ok(),
        relay_congested: w.relay().is_congested(),
        rtt_p50_us: sess.rtt_p50_us,
        rtt_max_us: sess.rtt_max_us,
        rtt_delta_max_us: sess.rtt_delta_max_us,
        loss_max_bps: sess.loss_max.map(loss_to_bps),
        all_frames_decodable_total: totals.frames_decodable,
        all_frames_decodable_contiguous_total: totals.frames_decodable_contiguous,
        all_frames_expected_total: totals.frames_expected,
        all_frames_expected_active_total: totals.frames_expected_active,
        all_frames_dropped_late_total: totals.frames_dropped_late,
        all_frames_dropped_incomplete_total: totals.frames_dropped_incomplete,
        all_frames_bitstream_invalid_total: totals.frames_bitstream_invalid,
        all_audio_rx_total: totals.audio_pkts_rx,
        all_freeze_count_total: totals.freeze_count,
        all_e2e_p50_ms: totals.e2e_hist.percentile(0.50),
        all_e2e_p95_ms: totals.e2e_hist.percentile(0.95),
        all_e2e_max_ms: totals.e2e_hist.max(),
    }
}

fn loss_to_bps(loss: f32) -> u32 {
    (loss.clamp(0.0, 1.0) * 10_000.0).round() as u32
}
