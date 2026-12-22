use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::time::Duration;

use crate::assertions::{check_final_invariants, check_live_invariants};
use crate::engine::{DropDirection, EventKind, Next, SimTime, World};
use crate::trace::ParquetWriter;

use super::report::ViewerReport;
use super::telemetry::TelemetryAggregates;

use super::{
    EndCheckCallback, FailureKind, MutCheckCallback, PhaseSchedule, RunConfig, RunFailure,
    RunSummary, Simulation,
};

const MAX_CLOSED_VIEWERS: usize = 256;

/// Recorded run abort: failure kind, human-readable reason, and virtual elapsed milliseconds.
type Abort = (FailureKind, String, u64);

pub(super) fn execute_simulation(
    mut sim: Simulation,
    cfg: &RunConfig,
    sample_interval: Option<Duration>,
    mut writer: Option<&mut ParquetWriter>,
) -> Result<RunSummary, RunFailure> {
    let seed = sim.seed().0;
    let duration_secs = sim.duration().as_secs();
    let horizon = SimTime::from_duration(sim.duration());

    if let Some(pw) = writer.as_deref_mut() {
        pw.begin_run(sim.env);
        if let Err(reason) = pw.push_event(
            seed,
            sim.phases.phase_at(0),
            0,
            "run_start",
            None,
            &sim.detail,
        ) {
            return Err(RunFailure {
                seed,
                kind: FailureKind::Trace,
                elapsed_ms: None,
                duration_secs,
                reason,
            });
        }
    }

    sim.engine.schedule(horizon, |_s| Next::Stop);

    let mut summary_state = SummaryState::new();
    let mut cadence = Cadence {
        sample_interval,
        next_sample: SimTime::ZERO,
        next_live: SimTime::from_secs(1),
        checks: sim
            .live_checks
            .into_iter()
            .map(|(period, cb)| (SimTime::from_duration(period), period, cb))
            .collect(),
    };
    let mut abort: Option<Abort> = None;

    loop {
        let continue_run = sim.engine.step();
        summary_state
            .aggregates
            .on_telemetry(sim.engine.telemetry_events());
        for (at, kind) in sim.engine.step_events() {
            summary_state.on_event(*at, kind);
            if let Some(pw) = writer.as_deref_mut()
                && let Err(err) = pw.push_event(
                    seed,
                    sim.phases.phase_at(at.as_millis()),
                    at.as_millis(),
                    kind.as_str(),
                    kind.target(),
                    &kind.detail(),
                )
            {
                abort = Some((FailureKind::Trace, err, at.as_millis()));
                break;
            }
        }
        if abort.is_some() || !continue_run {
            break;
        }
        if let Some(a) = observe_cadences(
            &mut writer,
            seed,
            &sim.phases,
            &mut cadence,
            sim.engine.world(),
            &mut summary_state.aggregates,
        ) {
            abort = Some(a);
            break;
        }
        if is_flag_set(&cfg.stop) || is_flag_set(&cfg.timeout) {
            break;
        }
    }
    let stopped = abort.is_none() && is_flag_set(&cfg.stop);
    let timed_out = abort.is_none() && !stopped && is_flag_set(&cfg.timeout);

    let summary =
        summary_state
            .take()
            .finish(seed, sim.env, sim.engine.world(), stopped, timed_out);
    finalize_simulation(
        summary,
        sim.end_checks,
        abort,
        duration_secs,
        &sim.phases,
        writer,
    )
}

fn is_flag_set(flag: &Option<Arc<AtomicBool>>) -> bool {
    flag.as_ref()
        .is_some_and(|f| f.load(AtomicOrdering::Relaxed))
}

pub(super) fn as_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

#[derive(Default)]
struct SummaryState {
    aggregates: TelemetryAggregates,
    closed_viewers: VecDeque<ViewerReport>,
    host_uplink_drops: u64,
    viewer_drops: u64,
    relay_plis: u64,
}

impl SummaryState {
    fn new() -> Self {
        Self {
            aggregates: TelemetryAggregates::default(),
            closed_viewers: VecDeque::with_capacity(MAX_CLOSED_VIEWERS),
            host_uplink_drops: 0,
            viewer_drops: 0,
            relay_plis: 0,
        }
    }

    fn take(&mut self) -> Self {
        Self {
            aggregates: std::mem::take(&mut self.aggregates),
            closed_viewers: std::mem::take(&mut self.closed_viewers),
            host_uplink_drops: self.host_uplink_drops,
            viewer_drops: self.viewer_drops,
            relay_plis: self.relay_plis,
        }
    }

    fn on_event(&mut self, at: SimTime, kind: &EventKind) {
        match kind {
            EventKind::ViewerJoin { id, .. } => self.aggregates.on_join(id, at),
            EventKind::ViewerLeave { id, survived } => {
                let Some(telemetry) = self.aggregates.leave(id) else {
                    return;
                };
                if self.closed_viewers.len() >= MAX_CLOSED_VIEWERS {
                    self.closed_viewers.pop_front();
                }
                self.closed_viewers
                    .push_back(ViewerReport::from_telemetry(id, &telemetry, *survived));
            }
            EventKind::NetDrop { direction, .. } => match direction {
                DropDirection::HostUplink => self.host_uplink_drops += 1,
                DropDirection::HostDownlink => {}
                DropDirection::ViewerUplink | DropDirection::ViewerDownlink => {
                    self.viewer_drops += 1
                }
            },
            EventKind::PliSent => self.relay_plis += 1,
            _ => {}
        }
    }

    fn finish(
        self,
        seed: u64,
        env: &'static str,
        w: &World,
        stopped: bool,
        timed_out: bool,
    ) -> RunSummary {
        let mut viewers: Vec<ViewerReport> = self.closed_viewers.into_iter().collect();
        for v in w.viewers() {
            if let Some(telemetry) = self.aggregates.live(v.id()) {
                viewers.push(ViewerReport::from_telemetry(
                    v.id(),
                    telemetry,
                    v.survived(),
                ));
            }
        }
        viewers.sort_by(|a, b| a.id.cmp(&b.id));

        RunSummary {
            seed,
            env,
            duration: w.now().to_duration(),
            host_uplink_drops: self.host_uplink_drops,
            viewer_drops: self.viewer_drops,
            relay_plis: self.relay_plis,
            cleanup_ok: w.cleanup_ok(),
            unreaped_dead_handshakes: w.unreaped_dead_handshakes(),
            mtu_drops: w.mtu_drops(),
            whip_kf_mismatches: w.whip_kf_mismatches(),
            relay_congested: w.relay().is_congested(),
            packet_conservation: w.packet_conservation(),
            bitstream_invalid_total: self.aggregates.bitstream_invalid_total(),
            viewers,
            stopped,
            timed_out,
        }
    }
}

/// Caller-driven observation cadences evaluated between engine steps.
struct Cadence {
    sample_interval: Option<Duration>,
    next_sample: SimTime,
    next_live: SimTime,
    checks: Vec<(SimTime, Duration, MutCheckCallback)>,
}

/// Runs sampling, universal live invariants, and `check_every` cadences against the current
/// state, returning the first recorded abort if any cadence fails.
fn observe_cadences(
    writer: &mut Option<&mut ParquetWriter>,
    seed: u64,
    phases: &PhaseSchedule,
    cadence: &mut Cadence,
    w: &World,
    aggregates: &mut TelemetryAggregates,
) -> Option<Abort> {
    let now = w.now();
    if let Some(interval) = cadence.sample_interval
        && now >= cadence.next_sample
    {
        cadence.next_sample = cadence.next_sample.saturating_add_duration(interval);
        if let Some(pw) = writer.as_deref_mut() {
            let phase = phases.phase_at(now.as_millis());
            if let Err(err) = pw.record_state(phase, w, aggregates) {
                return Some((FailureKind::Trace, err, now.as_millis()));
            }
        }
    }
    if now >= cadence.next_live {
        cadence.next_live = cadence
            .next_live
            .saturating_add_duration(Duration::from_secs(1));
        aggregates.tick();
        if let Some(err) = check_live_invariants(w, aggregates.bitstream_invalid_total()) {
            emit_invariant_fail(writer.as_deref_mut(), seed, phases, now, &err);
            return Some((FailureKind::Abort, err, now.as_millis()));
        }
    }
    for entry in cadence.checks.iter_mut() {
        let (deadline, period, check) = entry;
        if now < *deadline {
            continue;
        }
        *deadline = deadline.saturating_add_duration(*period);
        if let Err(err) = check(w) {
            emit_invariant_fail(writer.as_deref_mut(), seed, phases, now, &err);
            return Some((FailureKind::Abort, err, now.as_millis()));
        }
    }
    None
}

fn emit_invariant_fail(
    writer: Option<&mut ParquetWriter>,
    seed: u64,
    phases: &PhaseSchedule,
    now: SimTime,
    err: &str,
) {
    if let Some(pw) = writer {
        let elapsed_ms = now.as_millis();
        let _ = pw.push_event(
            seed,
            phases.phase_at(elapsed_ms),
            elapsed_ms,
            "invariant_fail",
            None,
            err,
        );
    }
}

fn finalize_simulation(
    summary: RunSummary,
    end_checks: Vec<EndCheckCallback>,
    abort: Option<Abort>,
    duration_secs: u64,
    phases: &PhaseSchedule,
    writer: Option<&mut ParquetWriter>,
) -> Result<RunSummary, RunFailure> {
    let seed = summary.seed;
    let elapsed_ms = match abort {
        Some((_, _, ms)) => ms,
        None => as_ms(summary.duration),
    };
    let phase = phases.phase_at(elapsed_ms);

    if let Some((FailureKind::Trace, reason, _)) = abort {
        return Err(make_failure(
            seed,
            FailureKind::Trace,
            elapsed_ms,
            duration_secs,
            reason,
        ));
    }

    let (target, detail, failure) = if let Some((kind, reason, _)) = abort {
        (kind.as_str(), reason.clone(), Some((kind, reason)))
    } else if summary.stopped {
        ("interrupt", "stopped by interrupt signal".to_string(), None)
    } else if summary.timed_out {
        ("timeout", "exceeded wall-clock timeout".to_string(), None)
    } else {
        let mut errs = check_final_invariants(&summary);
        for check in end_checks {
            if let Err(err) = check(&summary) {
                errs.push(err);
            }
        }
        if errs.is_empty() {
            ("ok", String::new(), None)
        } else {
            let reason = errs.join("; ");
            (
                FailureKind::Fail.as_str(),
                reason.clone(),
                Some((FailureKind::Fail, reason)),
            )
        }
    };

    if let Err(trace_err) = emit_run_end(writer, seed, phase, elapsed_ms, target, &detail) {
        let msg = match failure {
            Some((_, reason)) => format!("{reason}; trace write error: {trace_err}"),
            None => trace_err,
        };
        return Err(make_failure(
            seed,
            FailureKind::Trace,
            elapsed_ms,
            duration_secs,
            msg,
        ));
    }

    match failure {
        Some((kind, reason)) => Err(make_failure(seed, kind, elapsed_ms, duration_secs, reason)),
        None => Ok(summary),
    }
}

fn emit_run_end(
    writer: Option<&mut ParquetWriter>,
    seed: u64,
    phase: &str,
    elapsed_ms: u64,
    target: &str,
    detail: &str,
) -> Result<(), String> {
    if let Some(pw) = writer {
        pw.push_event(seed, phase, elapsed_ms, "run_end", Some(target), detail)?;
    }
    Ok(())
}

fn make_failure(
    seed: u64,
    kind: FailureKind,
    elapsed_ms: u64,
    duration_secs: u64,
    reason: String,
) -> RunFailure {
    RunFailure {
        seed,
        kind,
        elapsed_ms: Some(elapsed_ms),
        duration_secs,
        reason,
    }
}
