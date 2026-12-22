//! Universal safety invariants and opt-in conditional assertions for [`Simulation`](crate::harness::Simulation) runs.

use std::time::Duration;

use crate::engine::World;
use crate::harness::RunSummary;
use crate::harness::report::{ViewerReport, WindowStats};

/// Evaluates universal safety invariants that must hold unconditionally at every 1-second tick.
///
/// `bitstream_invalid_total` is the caller-accumulated count of corrupted frames observed
/// across all viewers so far in the run.
pub fn check_live_invariants(w: &World, bitstream_invalid_total: u64) -> Option<String> {
    SafetySnapshot::from_state(w, bitstream_invalid_total)
        .violations("")
        .into_iter()
        .next()
}

/// Evaluates universal safety invariants that must hold unconditionally at simulation end.
pub fn check_final_invariants(summary: &RunSummary) -> Vec<String> {
    SafetySnapshot::from_summary(summary).violations("final ")
}

/// Returns a recurring live check asserting viewer `id` stays alive once `now >= after`.
pub fn require_alive(
    id: impl Into<String>,
    after: Duration,
) -> impl FnMut(&World) -> Result<(), String> {
    let id = id.into();
    move |w| {
        if w.now().to_duration() >= after && !w.viewer_alive(&id) {
            return Err(format!("{id} viewer dropped"));
        }
        Ok(())
    }
}

/// Quality thresholds and time bounds `(start_s, end_s]` for evaluating a recovery window.
#[derive(Debug, Clone, Copy)]
pub struct RecoveryWindow<'a> {
    /// Human-readable target label included in failure diagnostics.
    pub label: &'a str,
    /// Exclusive start of the evaluation window in seconds.
    pub start_s: u64,
    /// Inclusive end of the evaluation window in seconds.
    pub end_s: u64,
    /// Minimum contiguous video decodability percentage (`0.0..=100.0`).
    pub min_decodable_pct: f64,
    /// Maximum worst-second p95 end-to-end latency in milliseconds.
    pub max_e2e_p95_ms: u64,
}

/// Evaluates survival, contiguous decodability, and p95 latency on viewer `id` in [`RunSummary`].
pub fn check_recovery_window(
    summary: &RunSummary,
    id: &str,
    spec: RecoveryWindow<'_>,
) -> Result<(), String> {
    let Some(viewer) = summary.try_viewer(id) else {
        return Err(format!("{} viewer missing at run end", spec.label));
    };
    check_viewer_recovery_report(viewer, spec)
}

/// Evaluates audio delivery percentage on viewer `id` in [`RunSummary`].
pub fn check_audio_delivery(summary: &RunSummary, id: &str, min_pct: f64) -> Result<(), String> {
    let Some(viewer) = summary.try_viewer(id) else {
        return Err(format!("{id} viewer missing at run end"));
    };
    if viewer.audio_delivery_pct < min_pct {
        return Err(format!(
            "{id} audio={:.1}% < {min_pct:.1}%",
            viewer.audio_delivery_pct
        ));
    }
    Ok(())
}

/// Checks survival and window quality for a known [`ViewerReport`].
pub fn check_viewer_recovery_report(
    viewer: &ViewerReport,
    spec: RecoveryWindow<'_>,
) -> Result<(), String> {
    if !(viewer.connected && viewer.survived) {
        return Err(format!(
            "{} viewer dropped (conn={}, surv={})",
            spec.label, viewer.connected, viewer.survived
        ));
    }
    let window = viewer.window(
        Duration::from_secs(spec.start_s),
        Duration::from_secs(spec.end_s),
    );
    if let Err(reason) = check_window_quality(&window, spec) {
        return Err(format!(
            "{reason} (blocked_awaiting_kf={})",
            viewer.frames_blocked_awaiting_kf
        ));
    }
    Ok(())
}

/// Evaluates decodable frame ratio and worst-second p95 e2e latency on a [`WindowStats`].
pub fn check_window_quality(window: &WindowStats, spec: RecoveryWindow<'_>) -> Result<(), String> {
    let RecoveryWindow {
        label,
        start_s,
        end_s,
        min_decodable_pct,
        max_e2e_p95_ms,
    } = spec;
    if window.undetermined || window.total_expected_active == 0 {
        return Err(format!(
            "{label} window ({start_s}..{end_s}s) decodability undetermined (no expected span growth)"
        ));
    }
    let dec = window.decodable_expected_pct.unwrap_or(0.0);
    if dec < min_decodable_pct {
        let anomaly = if window.overcount {
            format!(", late/duplicate decodes: {}", window.late_or_duplicate)
        } else {
            String::new()
        };
        return Err(format!(
            "{label} window ({start_s}..{end_s}s) decodable={dec:.1}% < {min_decodable_pct:.1}%{anomaly}"
        ));
    }
    match window.worst_p95_e2e_ms {
        Some(ms) if ms <= max_e2e_p95_ms => Ok(()),
        Some(ms) => Err(format!(
            "{label} window ({start_s}..{end_s}s) e2e_p95={ms}ms > {max_e2e_p95_ms}ms"
        )),
        None => Err(format!(
            "{label} window ({start_s}..{end_s}s) has no e2e latency samples"
        )),
    }
}

struct SafetySnapshot {
    cleanup_ok: bool,
    unreaped_dead_handshakes: usize,
    mtu_drops: u64,
    whip_kf_mismatches: u64,
    packet_conservation: Result<(), (u64, u64)>,
    bitstream_invalid_total: u64,
}

impl SafetySnapshot {
    fn from_state(w: &World, bitstream_invalid_total: u64) -> Self {
        Self {
            cleanup_ok: w.cleanup_ok(),
            unreaped_dead_handshakes: w.unreaped_dead_handshakes(),
            mtu_drops: w.mtu_drops(),
            whip_kf_mismatches: w.whip_kf_mismatches(),
            packet_conservation: w.packet_conservation(),
            bitstream_invalid_total,
        }
    }

    fn from_summary(summary: &RunSummary) -> Self {
        Self {
            cleanup_ok: summary.cleanup_ok,
            unreaped_dead_handshakes: summary.unreaped_dead_handshakes,
            mtu_drops: summary.mtu_drops,
            whip_kf_mismatches: summary.whip_kf_mismatches,
            packet_conservation: summary.packet_conservation,
            bitstream_invalid_total: summary.bitstream_invalid_total,
        }
    }

    fn violations(&self, prefix: &str) -> Vec<String> {
        let mut errs = Vec::new();
        if !self.cleanup_ok {
            errs.push(format!(
                "{prefix}cleanup_ok=false (viewer/counter/addr/pacer leak)"
            ));
        }
        if self.unreaped_dead_handshakes != 0 {
            errs.push(format!(
                "{prefix}unreaped_dead_handshakes={}",
                self.unreaped_dead_handshakes
            ));
        }
        if self.mtu_drops != 0 {
            errs.push(format!("{prefix}mtu_drops={}", self.mtu_drops));
        }
        if self.whip_kf_mismatches != 0 {
            errs.push(format!(
                "{prefix}whip_kf_mismatches={}",
                self.whip_kf_mismatches
            ));
        }
        if let Err((entered, accounted)) = self.packet_conservation {
            errs.push(format!(
                "{prefix}packet_conservation_mismatch entered={entered} accounted={accounted}"
            ));
        }
        if self.bitstream_invalid_total != 0 {
            errs.push(format!(
                "bitstream_invalid_total={} (corrupted video/audio framing)",
                self.bitstream_invalid_total
            ));
        }
        errs
    }
}
