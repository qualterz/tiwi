use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use serde::Serialize;

use super::net::{LinkDrops, LinkModel};
use super::peers::{SimViewer, ViewerTelemetry};
use super::scenario::ScenarioAxes;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Warn,
    Fail,
}

#[derive(Debug, Clone, Serialize)]
pub struct Alert {
    pub code: &'static str,
    pub severity: Severity,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct TimelineEvent {
    pub t_ms: u64,
    pub kind: &'static str,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct TimelineSample {
    pub t_secs: u64,
    pub active_viewers: usize,
    pub tx_mbps: f64,
    pub frame_delivery_pct: f64,
    pub decodable_frame_pct: f64,
    pub pkt_delivery_pct: f64,
    pub rtt_p50_ms: Option<u64>,
    pub rtt_p95_ms: Option<u64>,
    pub e2e_p50_ms: Option<u64>,
    pub e2e_p95_ms: Option<u64>,
    pub max_freeze_ms: u64,
    pub host_queue_bytes: usize,
    pub host_drops_queue: u64,
    pub host_drops_mtu: u64,
    pub host_drops_loss: u64,
    pub relay_udp_drops: u64,
    pub relay_plis: u64,
    pub congested: bool,
}

/// Shared quality & connectivity metrics for both per-group and overall summaries.
#[derive(Debug, Clone, Serialize)]
pub struct QualityMetrics {
    pub viewers_total: usize,
    pub viewers_connected: usize,
    pub viewers_survived: usize,
    pub frame_delivery_pct: f64,
    pub decodable_frame_pct: f64,
    pub pkt_delivery_pct: f64,
    pub audio_delivery_pct: f64,
    pub rtt_p50_ms: Option<u64>,
    pub rtt_p95_ms: Option<u64>,
    pub e2e_p50_ms: Option<u64>,
    pub e2e_p95_ms: Option<u64>,
    pub ttff_p50_ms: Option<u64>,
    pub ttff_p95_ms: Option<u64>,
    pub max_freeze_ms: u64,
    pub freezes_over_250ms: u64,
    pub plis_sent: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct GroupSummary {
    pub group: String,
    pub baseline: bool,
    #[serde(flatten)]
    pub metrics: QualityMetrics,
}

#[derive(Debug, Clone, Serialize)]
pub struct ScenarioReport {
    pub name: String,
    pub description: String,
    pub axes: ScenarioAxes,
    pub host_uplink: LinkModel,
    pub actual_load_pct: Option<f64>,
    pub encoder_bitrate_kbps: u32,
    pub encoder_fps: u32,
    pub seed: u64,
    pub sim_secs: u64,
    pub wall_ms: u64,
    #[serde(flatten)]
    pub overall: QualityMetrics,
    pub relay_plis: u64,
    pub relay_udp_drops: u64,
    pub congested_pct: f64,
    pub host_uplink_drops_queue: u64,
    pub host_uplink_drops_mtu: u64,
    pub host_uplink_drops_loss: u64,
    pub host_downlink_drops_total: u64,
    pub viewer_link_drops_total: u64,
    pub groups: Vec<GroupSummary>,
    pub events: Vec<TimelineEvent>,
    pub timeline: Vec<TimelineSample>,
    pub alerts: Vec<Alert>,
}

impl ScenarioReport {
    pub fn has_fail(&self) -> bool {
        self.alerts.iter().any(|a| a.severity == Severity::Fail)
    }

    pub fn has_warn(&self) -> bool {
        self.alerts.iter().any(|a| a.severity == Severity::Warn)
    }

    pub fn status_label(&self) -> &'static str {
        if self.has_fail() {
            "FAIL"
        } else if self.has_warn() {
            "WARN"
        } else {
            "PASS"
        }
    }
}

/// Completed per-viewer telemetry collected on disconnect or at simulation end.
pub struct ViewerResult {
    pub group: String,
    pub baseline: bool,
    pub expect_connect: bool,
    pub survived: bool,
    pub telemetry: ViewerTelemetry,
}

/// Per-second snapshot inputs passed to `TimelineRecorder::record_tick`.
pub struct TickSnapshot<'a> {
    pub t_secs: u64,
    pub now: Instant,
    pub active_viewers: usize,
    pub out_bytes: u64,
    pub relay_udp_drops: u64,
    pub total_relay_plis: u64,
    pub congested: bool,
    pub sim_viewers: &'a BTreeMap<String, SimViewer>,
    pub retired_viewers: &'a [ViewerResult],
    pub host_queue_bytes: usize,
    pub cur_host_drops: LinkDrops,
}

/// Captures 1-second delta snapshots and chronological events during a simulation run.
pub struct TimelineRecorder {
    pub samples: Vec<TimelineSample>,
    pub events: Vec<TimelineEvent>,
    pub in_blackout_ticks: Vec<bool>,
    pub baseline_frame_pct_ticks: Vec<Option<f64>>,
    pub last_transient_fault_end_secs: Option<u64>,
    host_blackout: bool,
    host_blackout_in_tick: bool,
    viewer_blackouts: usize,
    prev_frames_completed: u64,
    prev_frames_decodable: u64,
    prev_frames_decodable_expected: u64,
    prev_frames_expected: u64,
    prev_baseline_frames_completed: u64,
    prev_baseline_frames_expected: u64,
    prev_pkts_unique: u64,
    prev_pkts_expected: u64,
    prev_host_drops: LinkDrops,
    prev_relay_plis: u64,
    prev_rtt_counts: HashMap<String, usize>,
    prev_e2e_counts: HashMap<String, usize>,
}

impl TimelineRecorder {
    pub fn new(duration: Duration) -> Self {
        let secs = duration.as_secs() as usize;
        Self {
            samples: Vec::with_capacity(secs + 1),
            events: Vec::new(),
            in_blackout_ticks: vec![false; secs + 2],
            baseline_frame_pct_ticks: Vec::with_capacity(secs + 1),
            last_transient_fault_end_secs: None,
            host_blackout: false,
            host_blackout_in_tick: false,
            viewer_blackouts: 0,
            prev_frames_completed: 0,
            prev_frames_decodable: 0,
            prev_frames_decodable_expected: 0,
            prev_frames_expected: 0,
            prev_baseline_frames_completed: 0,
            prev_baseline_frames_expected: 0,
            prev_pkts_unique: 0,
            prev_pkts_expected: 0,
            prev_host_drops: LinkDrops::default(),
            prev_relay_plis: 0,
            prev_rtt_counts: HashMap::new(),
            prev_e2e_counts: HashMap::new(),
        }
    }

    pub fn record_event(&mut self, t_ms: u64, kind: &'static str, detail: impl Into<String>) {
        self.events.push(TimelineEvent {
            t_ms,
            kind,
            detail: detail.into(),
        });
    }

    pub fn on_host_blackout_change(&mut self, was: bool, now_blackout: bool, t_secs: u64) {
        self.host_blackout = now_blackout;
        if now_blackout {
            self.host_blackout_in_tick = true;
        } else if was {
            self.last_transient_fault_end_secs = Some(t_secs);
        }
    }

    pub fn on_viewer_blackout_change(&mut self, was: bool, now_blackout: bool, t_secs: u64) {
        if now_blackout && !was {
            self.viewer_blackouts += 1;
        } else if !now_blackout && was {
            self.viewer_blackouts = self.viewer_blackouts.saturating_sub(1);
            self.last_transient_fault_end_secs = Some(t_secs);
        }
    }

    pub fn mark_transient_recovery(&mut self, t_secs: u64) {
        self.last_transient_fault_end_secs = Some(t_secs);
    }

    pub fn record_tick(&mut self, snap: TickSnapshot<'_>) {
        let sum_all = |f: fn(&ViewerTelemetry) -> u64| -> u64 {
            snap.sim_viewers
                .values()
                .map(|v| f(&v.telemetry))
                .sum::<u64>()
                + snap
                    .retired_viewers
                    .iter()
                    .map(|r| f(&r.telemetry))
                    .sum::<u64>()
        };
        let sum_baseline = |f: fn(&ViewerTelemetry) -> u64| -> u64 {
            snap.sim_viewers
                .values()
                .filter(|v| v.baseline)
                .map(|v| f(&v.telemetry))
                .sum::<u64>()
                + snap
                    .retired_viewers
                    .iter()
                    .filter(|r| r.baseline)
                    .map(|r| f(&r.telemetry))
                    .sum::<u64>()
        };

        let cur_fc = sum_all(|t| t.frames_completed);
        let cur_fd = sum_all(|t| t.frames_decodable);
        let cur_fde = sum_all(ViewerTelemetry::decodable_frames_expected);
        let cur_fe = sum_all(|t| t.frames_expected);
        let cur_bfc = sum_baseline(|t| t.frames_completed);
        let cur_bfe = sum_baseline(|t| t.frames_expected);
        let cur_pu = sum_all(|t| t.unique_rtp_pkts_rx);
        let cur_pe = sum_all(|t| t.pkts_expected);

        let d_fc = cur_fc.saturating_sub(self.prev_frames_completed);
        let d_fd = cur_fd.saturating_sub(self.prev_frames_decodable);
        let d_fde = cur_fde.saturating_sub(self.prev_frames_decodable_expected);
        let d_fe = cur_fe.saturating_sub(self.prev_frames_expected);
        let d_bfc = cur_bfc.saturating_sub(self.prev_baseline_frames_completed);
        let d_bfe = cur_bfe.saturating_sub(self.prev_baseline_frames_expected);
        let d_pu = cur_pu.saturating_sub(self.prev_pkts_unique);
        let d_pe = cur_pe.saturating_sub(self.prev_pkts_expected);
        self.prev_frames_completed = cur_fc;
        self.prev_frames_decodable = cur_fd;
        self.prev_frames_decodable_expected = cur_fde;
        self.prev_frames_expected = cur_fe;
        self.prev_baseline_frames_completed = cur_bfc;
        self.prev_baseline_frames_expected = cur_bfe;
        self.prev_pkts_unique = cur_pu;
        self.prev_pkts_expected = cur_pe;

        self.baseline_frame_pct_ticks
            .push((d_bfe > 0).then(|| pct(d_bfc, d_bfe)));

        let mut window_rtts: Vec<u64> = Vec::new();
        let mut window_e2e: Vec<u64> = Vec::new();
        let mut max_freeze_ms = 0u64;
        for (vid, v) in snap.sim_viewers {
            let prev_rtt = self.prev_rtt_counts.get(vid).copied().unwrap_or(0);
            let cur_rtt = v.telemetry.rtt_samples_ms.len();
            if cur_rtt > prev_rtt {
                window_rtts.extend_from_slice(&v.telemetry.rtt_samples_ms[prev_rtt..cur_rtt]);
                self.prev_rtt_counts.insert(vid.clone(), cur_rtt);
            } else if let Some(&last) = v.telemetry.rtt_samples_ms.last() {
                window_rtts.push(last);
            }

            let prev_e2e = self.prev_e2e_counts.get(vid).copied().unwrap_or(0);
            let cur_e2e = v.telemetry.e2e_latency_ms.len();
            if cur_e2e > prev_e2e {
                window_e2e.extend_from_slice(&v.telemetry.e2e_latency_ms[prev_e2e..cur_e2e]);
                self.prev_e2e_counts.insert(vid.clone(), cur_e2e);
            }
            max_freeze_ms = max_freeze_ms.max(v.current_freeze_ms(snap.now));
        }
        window_rtts.sort_unstable();
        window_e2e.sort_unstable();

        let d_q = snap
            .cur_host_drops
            .queue
            .saturating_sub(self.prev_host_drops.queue);
        let d_m = snap
            .cur_host_drops
            .mtu
            .saturating_sub(self.prev_host_drops.mtu);
        let d_l = snap
            .cur_host_drops
            .loss
            .saturating_sub(self.prev_host_drops.loss);
        self.prev_host_drops = snap.cur_host_drops;

        let d_plis = snap.total_relay_plis.saturating_sub(self.prev_relay_plis);
        self.prev_relay_plis = snap.total_relay_plis;

        if let Some(slot) = self.in_blackout_ticks.get_mut(snap.t_secs as usize) {
            let all_viewers_blacked_out =
                snap.active_viewers > 0 && self.viewer_blackouts >= snap.active_viewers;
            *slot = self.host_blackout || self.host_blackout_in_tick || all_viewers_blacked_out;
        }
        self.host_blackout_in_tick = self.host_blackout;

        self.samples.push(TimelineSample {
            t_secs: snap.t_secs,
            active_viewers: snap.active_viewers,
            tx_mbps: snap.out_bytes as f64 * 8.0 / 1_000_000.0,
            frame_delivery_pct: pct(d_fc, d_fe),
            decodable_frame_pct: pct(d_fd, d_fde),
            pkt_delivery_pct: pct(d_pu, d_pe),
            rtt_p50_ms: percentile(&window_rtts, 0.50),
            rtt_p95_ms: percentile(&window_rtts, 0.95),
            e2e_p50_ms: percentile(&window_e2e, 0.50),
            e2e_p95_ms: percentile(&window_e2e, 0.95),
            max_freeze_ms,
            host_queue_bytes: snap.host_queue_bytes,
            host_drops_queue: d_q,
            host_drops_mtu: d_m,
            host_drops_loss: d_l,
            relay_udp_drops: snap.relay_udp_drops,
            relay_plis: d_plis,
            congested: snap.congested,
        });
    }
}

pub fn summarize_group(name: &str, items: &[&ViewerResult]) -> GroupSummary {
    let baseline = !items.is_empty() && items.iter().all(|r| r.baseline);
    let viewers_total = items.len();
    let viewers_connected = items
        .iter()
        .filter(|r| r.telemetry.connected_at.is_some())
        .count();
    let viewers_survived = items.iter().filter(|r| r.survived).count();
    let frames_completed: u64 = items.iter().map(|r| r.telemetry.frames_completed).sum();
    let frames_decodable: u64 = items.iter().map(|r| r.telemetry.frames_decodable).sum();
    let frames_decodable_expected: u64 = items
        .iter()
        .map(|r| r.telemetry.decodable_frames_expected())
        .sum();
    let frames_expected: u64 = items.iter().map(|r| r.telemetry.frames_expected).sum();
    let pkts_unique: u64 = items.iter().map(|r| r.telemetry.unique_rtp_pkts_rx).sum();
    let pkts_expected: u64 = items.iter().map(|r| r.telemetry.pkts_expected).sum();
    let audio_rx: u64 = items.iter().map(|r| r.telemetry.audio_pkts_rx).sum();
    let audio_expected: u64 = items.iter().map(|r| r.telemetry.audio_pkts_expected).sum();
    let max_freeze_ms = items
        .iter()
        .map(|r| r.telemetry.max_freeze_ms)
        .max()
        .unwrap_or(0);
    let freezes_over_250ms: u64 = items.iter().map(|r| r.telemetry.freezes_over_250ms).sum();
    let plis_sent: u64 = items.iter().map(|r| r.telemetry.plis_sent).sum();

    let mut rtts: Vec<u64> = items
        .iter()
        .flat_map(|r| r.telemetry.rtt_samples_ms.iter().copied())
        .collect();
    rtts.sort_unstable();

    let mut e2es: Vec<u64> = items
        .iter()
        .flat_map(|r| r.telemetry.e2e_latency_ms.iter().copied())
        .collect();
    e2es.sort_unstable();

    let mut ttffs: Vec<u64> = items.iter().filter_map(|r| r.telemetry.ttff_ms).collect();
    ttffs.sort_unstable();

    GroupSummary {
        group: name.to_string(),
        baseline,
        metrics: QualityMetrics {
            viewers_total,
            viewers_connected,
            viewers_survived,
            frame_delivery_pct: pct(frames_completed, frames_expected),
            decodable_frame_pct: pct(frames_decodable, frames_decodable_expected),
            pkt_delivery_pct: pct(pkts_unique, pkts_expected),
            audio_delivery_pct: pct(audio_rx, audio_expected),
            rtt_p50_ms: percentile(&rtts, 0.50),
            rtt_p95_ms: percentile(&rtts, 0.95),
            e2e_p50_ms: percentile(&e2es, 0.50),
            e2e_p95_ms: percentile(&e2es, 0.95),
            ttff_p50_ms: percentile(&ttffs, 0.50),
            ttff_p95_ms: percentile(&ttffs, 0.95),
            max_freeze_ms,
            freezes_over_250ms,
            plis_sent,
        },
    }
}

/// Inputs required by post-run invariant checks.
pub struct CheckContext<'a> {
    pub expected_connects: usize,
    pub expected_survivors: usize,
    pub unreaped_dead_handshakes: usize,
    pub in_blackout_ticks: &'a [bool],
    pub baseline_frame_pct_ticks: &'a [Option<f64>],
    pub has_blackout_or_stall: bool,
    pub is_saturated_load: bool,
    pub last_transient_fault_end_secs: Option<u64>,
    pub sim_secs: u64,
    pub congested_pct: f64,
    pub relay_plis: u64,
    pub relay_udp_drops: u64,
    pub host_pkts_expected: u64,
    pub host_drops: &'a LinkDrops,
    pub host_downlink_drops: &'a LinkDrops,
    pub viewer_mtu_drops: u64,
    pub cleanup_ok: bool,
}

/// Evaluates all post-run invariants and returns every triggered alert (never exits early).
pub fn evaluate_checks(
    overall: &GroupSummary,
    groups: &[GroupSummary],
    timeline: &[TimelineSample],
    ctx: &CheckContext<'_>,
) -> Vec<Alert> {
    let mut alerts = Vec::new();
    let om = &overall.metrics;

    // 1. Cleanup invariant: viewer counters and address maps must stay in sync.
    if !ctx.cleanup_ok {
        alerts.push(Alert {
            code: "CLEANUP_LEAK",
            severity: Severity::Fail,
            detail: "Viewer map / counter mismatch after disconnects".to_string(),
        });
    }

    // 1b. Dead-handshake reaper invariant: ghost viewers must be reaped after VIEWER_HANDSHAKE_TIMEOUT.
    if ctx.unreaped_dead_handshakes > 0 {
        alerts.push(Alert {
            code: "DEAD_HANDSHAKE_LEAK",
            severity: Severity::Fail,
            detail: format!(
                "{} never-connected viewer(s) were not reaped after handshake timeout",
                ctx.unreaped_dead_handshakes
            ),
        });
    }

    // 2. Connectivity invariant: expected viewers must connect, and non-leaving viewers must survive.
    if om.viewers_connected < ctx.expected_connects || om.viewers_survived < ctx.expected_survivors
    {
        alerts.push(Alert {
            code: "CONNECT_OR_DROP_FAILED",
            severity: Severity::Fail,
            detail: format!(
                "connected {}/{} expected, survived {}/{} expected",
                om.viewers_connected,
                ctx.expected_connects,
                om.viewers_survived,
                ctx.expected_survivors
            ),
        });
    }

    // 3. Isolation invariant: healthy baseline groups must not degrade when a different group fails
    //    (skip when the shared host uplink itself is heavily dropping via queue/policer/loss/blackout).
    let host_impairment_drops =
        ctx.host_drops.queue + ctx.host_drops.loss + ctx.host_drops.blackout;
    let host_uplink_impaired = host_impairment_drops > 50
        && (host_impairment_drops as f64 / ctx.host_pkts_expected.max(1) as f64) > 0.02;
    if groups.len() >= 2 && !host_uplink_impaired {
        for g in groups {
            let gm = &g.metrics;
            let other_degraded = groups.iter().any(|other| {
                other.group != g.group
                    && (other.metrics.frame_delivery_pct < 80.0
                        || other.metrics.decodable_frame_pct < 80.0)
            });
            if g.baseline
                && other_degraded
                && (gm.frame_delivery_pct < 95.0
                    || gm.decodable_frame_pct < 93.0
                    || gm.max_freeze_ms > 500)
            {
                alerts.push(Alert {
                    code: "ISOLATION_VIOLATION",
                    severity: Severity::Fail,
                    detail: format!(
                        "Healthy group '{}' degraded ({:.1}% frames, {:.1}% decodable, {}ms max freeze)",
                        g.group, gm.frame_delivery_pct, gm.decodable_frame_pct, gm.max_freeze_ms
                    ),
                });
            }
        }
    }

    // 4. Recovery invariant: after a transient fault clears >=5s before end, last 3s should recover.
    //    Evaluate on baseline groups when present so an intentionally starved viewer doesn't trigger
    //    false recovery failures.
    if let Some(end_s) = ctx.last_transient_fault_end_secs
        && ctx.sim_secs >= end_s + 5
        && timeline.len() >= 3
    {
        let tail_start = timeline.len() - 3;
        let baseline_tail: Vec<f64> = ctx
            .baseline_frame_pct_ticks
            .get(tail_start..)
            .into_iter()
            .flatten()
            .copied()
            .flatten()
            .collect();
        let avg_tail_frames = if !baseline_tail.is_empty() {
            baseline_tail.iter().sum::<f64>() / baseline_tail.len() as f64
        } else {
            let tail = &timeline[tail_start..];
            tail.iter().map(|s| s.frame_delivery_pct).sum::<f64>() / tail.len() as f64
        };
        if avg_tail_frames < 80.0 {
            alerts.push(Alert {
                code: "RECOVERY_FAILED",
                severity: Severity::Fail,
                detail: format!(
                    "Post-fault recovery stalled (final 3s avg {:.1}% frames after fault cleared at t={}s)",
                    avg_tail_frames, end_s
                ),
            });
        }
    }

    // 5. Silent blackhole: >=3 consecutive 1s samples with 0% frames outside an active blackout.
    let mut zero_streak = 0usize;
    let mut blackhole_start = 0u64;
    for s in timeline {
        let in_blackout = ctx
            .in_blackout_ticks
            .get(s.t_secs as usize)
            .copied()
            .unwrap_or(false);
        if s.active_viewers > 0 && s.frame_delivery_pct == 0.0 && !in_blackout {
            if zero_streak == 0 {
                blackhole_start = s.t_secs;
            }
            zero_streak += 1;
        } else {
            zero_streak = 0;
        }
        if zero_streak == 3 {
            alerts.push(Alert {
                code: "SILENT_BLACKHOLE",
                severity: Severity::Fail,
                detail: format!(
                    "0% frames delivered for >=3s starting at t={}s while connected",
                    blackhole_start
                ),
            });
            break;
        }
    }

    // 6. MTU drop invariant: packetizer must stay under path MTU (including 1280-byte VPNs).
    let total_mtu_drops = ctx.host_drops.mtu + ctx.host_downlink_drops.mtu + ctx.viewer_mtu_drops;
    if total_mtu_drops > 0 {
        alerts.push(Alert {
            code: "MTU_DROP",
            severity: Severity::Fail,
            detail: format!("{total_mtu_drops} packet(s) dropped for exceeding path MTU"),
        });
    }

    // 7. Policer / uplink queue collapse warning.
    let host_queue_drop_rate = ctx.host_drops.queue as f64 / ctx.host_pkts_expected.max(1) as f64;
    if ctx.host_drops.queue > 50 && host_queue_drop_rate > 0.02 && om.frame_delivery_pct < 75.0 {
        alerts.push(Alert {
            code: "UPLINK_QUEUE_COLLAPSE",
            severity: Severity::Warn,
            detail: format!(
                "{} host uplink queue/policer drops ({:.1}% frames)",
                ctx.host_drops.queue, om.frame_delivery_pct
            ),
        });
    }

    // 8. Relay internal pacer/UDP drop warning.
    if ctx.relay_udp_drops > 0 {
        alerts.push(Alert {
            code: "RELAY_INTERNAL_DROP",
            severity: Severity::Warn,
            detail: format!(
                "{} packet(s) dropped inside relay pacer/egress",
                ctx.relay_udp_drops
            ),
        });
    }

    // 9. PLI storm warning (excessive keyframe requests hammering the streamer encoder).
    if ctx.sim_secs >= 5 {
        let plis_per_sec = ctx.relay_plis as f64 / ctx.sim_secs as f64;
        if plis_per_sec > 1.5 {
            alerts.push(Alert {
                code: "PLI_STORM",
                severity: Severity::Warn,
                detail: format!(
                    "{} PLIs forwarded in {}s ({plis_per_sec:.2}/s)",
                    ctx.relay_plis, ctx.sim_secs
                ),
            });
        }
    }

    // 10. False congestion warning (healthy video yet relay flags congestion >=25% of ticks).
    if ctx.congested_pct >= 25.0 && om.frame_delivery_pct >= 95.0 {
        alerts.push(Alert {
            code: "FALSE_CONGESTION",
            severity: Severity::Warn,
            detail: format!(
                "Congested {:.0}% of run despite {:.1}% frame delivery",
                ctx.congested_pct, om.frame_delivery_pct
            ),
        });
    }

    // 11. High glass-to-glass latency warning (catches bufferbloat hiding behind 100% delivery).
    if let Some(p95) = om.e2e_p95_ms
        && p95 >= 500
    {
        alerts.push(Alert {
            code: "HIGH_E2E_LATENCY",
            severity: Severity::Warn,
            detail: format!("Glass-to-glass frame latency p95 = {p95}ms (>=500ms)"),
        });
    }

    // Quality targets: if a scenario has healthy baseline groups alongside intentionally degraded
    // viewers (e.g. isolation/throttled), judge decode/freeze/TTFF on the baseline groups so
    // an intentionally starved viewer doesn't mask or fake baseline regressions.
    let baseline_groups: Vec<&GroupSummary> = groups.iter().filter(|g| g.baseline).collect();
    let quality_targets: Vec<&GroupSummary> = if !baseline_groups.is_empty() {
        baseline_groups
    } else {
        vec![overall]
    };

    // 12. Low decodable video frames (catches GOP breakage / unrecovered keyframe stalls).
    if !ctx.has_blackout_or_stall && !ctx.is_saturated_load {
        for target in &quality_targets {
            let tm = &target.metrics;
            if tm.viewers_connected > 0 && tm.decodable_frame_pct < 85.0 {
                let severity = if tm.decodable_frame_pct < 60.0 {
                    Severity::Fail
                } else {
                    Severity::Warn
                };
                alerts.push(Alert {
                    code: "LOW_DECODABLE_FRAMES",
                    severity,
                    detail: format!(
                        "group '{}': only {:.1}% decodable frames ({:.1}% completed)",
                        target.group, tm.decodable_frame_pct, tm.frame_delivery_pct
                    ),
                });
            }
        }
    }

    // 13. Excessive decoded-frame freeze (catches long stalls hiding behind high average delivery).
    let (freeze_warn_ms, freeze_fail_ms) = if ctx.has_blackout_or_stall {
        (u64::MAX, 6_000)
    } else if ctx.is_saturated_load {
        (2_500, u64::MAX)
    } else {
        (1_500, 3_500)
    };
    for target in &quality_targets {
        let tm = &target.metrics;
        if tm.viewers_connected == 0 {
            continue;
        }
        if tm.max_freeze_ms >= freeze_fail_ms {
            alerts.push(Alert {
                code: "EXCESSIVE_FREEZE",
                severity: Severity::Fail,
                detail: format!(
                    "group '{}': {}ms max decoded freeze (>={}ms)",
                    target.group, tm.max_freeze_ms, freeze_fail_ms
                ),
            });
        } else if tm.max_freeze_ms >= freeze_warn_ms {
            alerts.push(Alert {
                code: "EXCESSIVE_FREEZE",
                severity: Severity::Warn,
                detail: format!(
                    "group '{}': {}ms max decoded freeze (>={}ms)",
                    target.group, tm.max_freeze_ms, freeze_warn_ms
                ),
            });
        }
    }

    // 14. High Time-To-First-Decodable-Frame (catches slow joins / missing PLI-on-connect).
    if !ctx.has_blackout_or_stall && !ctx.is_saturated_load {
        for target in &quality_targets {
            if let Some(ttff) = target.metrics.ttff_p95_ms
                && ttff >= 2_500
            {
                alerts.push(Alert {
                    code: "HIGH_TTFF",
                    severity: Severity::Warn,
                    detail: format!("group '{}': TTFF p95 = {ttff}ms (>=2500ms)", target.group),
                });
            }
        }
    }

    // 15. Audio-specific drop check (catches Opus regressions when video itself is healthy).
    if om.viewers_connected > 0 && om.frame_delivery_pct >= 95.0 && om.audio_delivery_pct < 85.0 {
        alerts.push(Alert {
            code: "AUDIO_DROPPED",
            severity: Severity::Warn,
            detail: format!(
                "Audio delivery {:.1}% despite {:.1}% video frame delivery",
                om.audio_delivery_pct, om.frame_delivery_pct
            ),
        });
    }

    alerts
}

fn pct(num: u64, den: u64) -> f64 {
    if den > 0 {
        (num as f64 / den as f64 * 100.0).min(100.0)
    } else {
        0.0
    }
}

fn percentile(sorted: &[u64], p: f64) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    Some(sorted[idx])
}
