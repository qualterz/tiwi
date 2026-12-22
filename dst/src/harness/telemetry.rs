//! Caller-side per-viewer telemetry aggregation folded from engine event facts.
//!
//! The engine emits precise per-frame/per-sample facts as telemetry events; this module
//! reconstructs cumulative counters, histograms, freeze totals, and the bounded per-second
//! tick ring that [`ViewerReport`](super::report::ViewerReport) and trace samples need.
//! Aggregates stay crate-private — external callers only see reports and data types.

use std::collections::BTreeMap;
use std::collections::VecDeque;

use crate::engine::{EventKind, SimEvent, SimTime};
use crate::histogram::LatencyHistogram;

use super::report::{FrameCounters, ViewerTick};

const RECENT_TICKS_CAP: usize = 60;

/// Cumulative facts for one viewer, reconstructed from its telemetry events.
#[derive(Debug, Default)]
pub(crate) struct ViewerTelemetry {
    /// Timestamp the viewer spec joined (from the `ViewerJoin` step event).
    joined_at: Option<SimTime>,
    /// Whether the viewer's WebRTC handshake completed.
    pub(crate) connected: bool,
    /// Precise timestamp of the first decoded video frame, if playback started.
    first_decoded_at: Option<SimTime>,
    /// Most recent offered active frame index (expected-span denominator anchor).
    last_expected_active: Option<u64>,
    /// Cumulative frame, audio, and PLI counters across the run.
    pub(crate) counters: FrameCounters,
    /// Counter snapshot at the previous second tick (delta source).
    prev: FrameCounters,
    /// Number of distinct freeze episodes exceeding threshold.
    pub(crate) freeze_count: u64,
    /// Cumulative freeze duration in milliseconds.
    pub(crate) total_freeze_ms: u64,
    /// Longest freeze episode duration in milliseconds.
    pub(crate) max_freeze_ms: u64,
    /// End-to-end frame latency histogram across the entire run.
    pub(crate) e2e_hist: LatencyHistogram,
    /// RTT sample histogram across the entire run.
    pub(crate) rtt_hist: LatencyHistogram,
    /// Per-second end-to-end latency histogram, reset at every tick.
    tick_e2e_hist: LatencyHistogram,
    /// End-to-end latency in milliseconds of the most recently decoded frame.
    pub(crate) last_e2e_ms: Option<u64>,
    /// Bounded 60-second ring of per-second [`ViewerTick`] snapshots.
    pub(crate) ticks: VecDeque<ViewerTick>,
}

impl ViewerTelemetry {
    /// Folds one viewer telemetry fact into the cumulative state.
    fn on_event(&mut self, at: SimTime, kind: &EventKind) {
        match kind {
            EventKind::Connected { .. } => self.connected = true,
            EventKind::FrameExpected {
                frame_idx,
                awaiting_kf,
                active,
                ..
            } => {
                self.counters.frames_expected += 1;
                self.counters.frames_blocked_awaiting_kf += u64::from(*awaiting_kf);
                if !*active {
                    return;
                }
                self.counters.frames_expected_active += 1;
                self.last_expected_active = Some(*frame_idx);
                if self.first_decoded_at.is_some() {
                    self.counters.frames_decodable_expected += 1;
                }
            }
            EventKind::FrameCompleted { .. } => self.counters.frames_completed += 1,
            EventKind::FrameBitstreamInvalid { .. } => self.counters.frames_bitstream_invalid += 1,
            EventKind::FrameDecoded {
                frame_idx,
                emitted_at,
                contiguous,
                late_or_duplicate,
                ..
            } => {
                self.counters.frames_decodable += 1;
                self.counters.frames_decodable_contiguous += u64::from(*contiguous);
                self.counters.frames_late_or_duplicate += u64::from(*late_or_duplicate);
                if self.first_decoded_at.is_none() {
                    self.first_decoded_at = Some(at);
                    let span = self
                        .last_expected_active
                        .map_or(1, |last| last.saturating_sub(*frame_idx) + 1);
                    self.counters.frames_decodable_expected =
                        self.counters.frames_decodable_expected.max(span);
                }
                let e2e_ms = at.elapsed_micros(*emitted_at) / 1_000;
                self.last_e2e_ms = Some(e2e_ms);
                self.e2e_hist.record(e2e_ms);
                self.tick_e2e_hist.record(e2e_ms);
            }
            EventKind::FrameDroppedLate { count, .. } => self.counters.frames_dropped_late += count,
            EventKind::FrameDroppedIncomplete { count, .. } => {
                self.counters.frames_dropped_incomplete += count
            }
            EventKind::FreezeEpisode { started_at, .. } => {
                let duration_ms = at.elapsed_micros(*started_at) / 1_000;
                self.freeze_count += 1;
                self.total_freeze_ms += duration_ms;
                self.max_freeze_ms = self.max_freeze_ms.max(duration_ms);
            }
            EventKind::RttSample { rtt_us, .. } => self.rtt_hist.record(*rtt_us / 1_000),
            EventKind::AudioExpected { pkts, .. } => self.counters.audio_pkts_expected += pkts,
            EventKind::AudioRx { .. } => self.counters.audio_pkts_rx += 1,
            EventKind::PliRequested { .. } => self.counters.plis_sent += 1,
            _ => {}
        }
    }

    /// Time from join to first decoded video frame in milliseconds.
    pub(crate) fn ttff_ms(&self) -> Option<u64> {
        self.joined_at
            .zip(self.first_decoded_at)
            .map(|(joined, first)| first.elapsed_micros(joined) / 1_000)
    }

    /// Cuts per-second delta counters into the bounded 60-tick ring and resets the tick
    /// histogram, mirroring the caller-side replacement of the engine's old tick snapshot.
    fn snapshot_tick(&mut self, t_secs: u64) {
        let counters = self.counters.delta_since(self.prev);
        self.prev = self.counters;
        let tick = ViewerTick {
            t_secs,
            counters,
            e2e_p95_ms: self.tick_e2e_hist.percentile(0.95),
            e2e_max_ms: self.tick_e2e_hist.max(),
        };
        self.tick_e2e_hist = LatencyHistogram::new();
        if self.ticks.len() == RECENT_TICKS_CAP {
            self.ticks.pop_front();
        }
        self.ticks.push_back(tick);
    }
}

/// Caller-owned telemetry aggregation across all viewers seen in a run.
#[derive(Debug, Default)]
pub(crate) struct TelemetryAggregates {
    viewers: BTreeMap<String, ViewerTelemetry>,
    bitstream_invalid_total: u64,
    total_ticks: u64,
}

impl TelemetryAggregates {
    /// Records the `ViewerJoin` timestamp for viewer `id` (ttff anchor).
    pub(crate) fn on_join(&mut self, id: &str, at: SimTime) {
        if let Some(telemetry) = self.viewers.get_mut(id) {
            telemetry.joined_at = Some(at);
            return;
        }
        self.viewers.insert(
            id.to_owned(),
            ViewerTelemetry {
                joined_at: Some(at),
                ..Default::default()
            },
        );
    }

    /// Folds one telemetry fact batch into the per-viewer cumulative state.
    pub(crate) fn on_telemetry(&mut self, events: &[SimEvent]) {
        for (at, kind) in events {
            let Some(id) = kind.target() else {
                continue;
            };
            if let Some(telemetry) = self.viewers.get_mut(id) {
                telemetry.on_event(*at, kind);
            } else {
                self.viewers
                    .entry(id.to_owned())
                    .or_default()
                    .on_event(*at, kind);
            }
            if matches!(kind, EventKind::FrameBitstreamInvalid { .. }) {
                self.bitstream_invalid_total += 1;
            }
        }
    }

    /// Snapshots per-second deltas for every live viewer.
    pub(crate) fn tick(&mut self) {
        self.total_ticks += 1;
        for telemetry in self.viewers.values_mut() {
            telemetry.snapshot_tick(self.total_ticks);
        }
    }

    /// Removes and returns viewer `id`'s final state for departure reporting.
    pub(crate) fn leave(&mut self, id: &str) -> Option<ViewerTelemetry> {
        self.viewers.remove(id)
    }

    /// Returns the live aggregation for viewer `id`, if present.
    pub(crate) fn live(&self, id: &str) -> Option<&ViewerTelemetry> {
        self.viewers.get(id)
    }

    /// Returns the run-wide count of corrupted frames observed across all viewers.
    pub(crate) fn bitstream_invalid_total(&self) -> u64 {
        self.bitstream_invalid_total
    }
}
