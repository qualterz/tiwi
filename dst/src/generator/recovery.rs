//! Post-fault heal-and-verify liveness probe restoring clean links and checking delivery.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use crate::assertions::{RecoveryWindow, check_window_quality, require_alive};
use crate::engine::{Link, MediaState, ViewerSpec, ViewerStall, ViewerView, World};
use crate::harness::{RunSummary, Simulation};

/// Configures clean recovery restoration, secondary probe spawning, and liveness checks.
#[derive(Debug, Clone)]
pub struct RecoveryProbe {
    /// Timestamp when faults stop and clean recovery begins.
    pub faults_end: Duration,
    /// Total simulation horizon defining the recovery evaluation window end.
    pub total_duration: Duration,
    /// Clean host uplink restored at `faults_end`.
    pub clean_uplink: Link,
    /// Clean host downlink restored at `faults_end`.
    pub clean_downlink: Link,
    /// Encoder target bitrate (kbps) restored at `faults_end`.
    pub restore_bitrate_kbps: u32,
    /// Seconds after `faults_end` before quality evaluation starts.
    pub eval_offset_s: u64,
    /// Minimum contiguous video decodability percentage during the recovery window.
    pub min_decodable_pct: f64,
    /// Maximum worst-second p95 end-to-end latency (ms) during the recovery window.
    pub max_e2e_p95_ms: u64,
    /// Minimum audio packet delivery percentage during the recovery window.
    pub min_audio_pct: f64,
    /// Optional maximum time-to-first-frame (ms) for the `"recovery"` probe.
    pub max_ttff_ms: Option<u64>,
}

impl RecoveryProbe {
    /// Creates a recovery probe starting at `faults_end` through `total_duration`.
    pub fn new(faults_end: Duration, total_duration: Duration) -> Self {
        Self {
            faults_end,
            total_duration,
            clean_uplink: Link::new().delay(5.0),
            clean_downlink: Link::new().delay(5.0),
            restore_bitrate_kbps: 8_000,
            eval_offset_s: 5,
            min_decodable_pct: 90.0,
            max_e2e_p95_ms: 300,
            min_audio_pct: 90.0,
            max_ttff_ms: Some(3_000),
        }
    }

    /// Sets clean recovery host `(uplink, downlink)` links restored at `faults_end`.
    pub fn clean_links(mut self, uplink: Link, downlink: Link) -> Self {
        self.clean_uplink = uplink;
        self.clean_downlink = downlink;
        self
    }

    /// Sets source bitrate (kbps) restored at `faults_end`.
    pub fn restore_bitrate(mut self, kbps: u32) -> Self {
        self.restore_bitrate_kbps = kbps;
        self
    }

    /// Sets warmup offset in seconds after `faults_end` before window evaluation starts.
    pub fn eval_offset_s(mut self, offset_s: u64) -> Self {
        self.eval_offset_s = offset_s;
        self
    }

    /// Sets the optional maximum TTFF (ms) required on the `"recovery"` probe.
    pub fn max_ttff_ms(mut self, ms: Option<u64>) -> Self {
        self.max_ttff_ms = ms;
        self
    }

    /// Registers restoration actions, probes, and recovery checks onto `sim`.
    pub fn install(&self, sim: &mut Simulation) {
        let faults_end = self.faults_end;
        let clean_up = self.clean_uplink.clone();
        let clean_down = self.clean_downlink.clone();
        let bitrate_kbps = self.restore_bitrate_kbps;
        let cfg = self.clone();

        let must_survive: Rc<RefCell<BTreeSet<String>>> = Rc::new(RefCell::new(BTreeSet::new()));
        let must_survive_end = Rc::clone(&must_survive);
        let healed_ids: Rc<RefCell<BTreeSet<String>>> = Rc::new(RefCell::new(BTreeSet::new()));
        let healed_at_end = Rc::clone(&healed_ids);
        let admit_saw_congested = Rc::new(Cell::new(false));
        let admit_saw_congested_end = Rc::clone(&admit_saw_congested);

        sim.phase_at(faults_end, "recovery")
            .at(faults_end, move |w| {
                heal_world(
                    w,
                    clean_up,
                    clean_down,
                    bitrate_kbps,
                    &healed_ids,
                    &must_survive,
                );
            })
            .at(faults_end.saturating_add(Duration::from_secs(1)), |w| {
                w.spawn_viewer(
                    ViewerSpec::new("recovery")
                        .bypass_admission(true)
                        .downlink(Link::new().delay(10.0))
                        .uplink(Link::new().delay(10.0)),
                );
            })
            .at(
                faults_end.saturating_add(Duration::from_secs(10)),
                move |w| {
                    if w.relay().is_congested() {
                        admit_saw_congested.set(true);
                    }
                    w.spawn_viewer(
                        ViewerSpec::new("recovery_admit")
                            .bypass_admission(false)
                            .downlink(Link::new().delay(10.0))
                            .uplink(Link::new().delay(10.0)),
                    );
                },
            )
            .check_every(
                Duration::from_secs(1),
                require_alive(
                    "recovery",
                    faults_end.saturating_add(Duration::from_secs(3)),
                ),
            )
            .on_end(move |report| {
                evaluate_recovery(
                    report,
                    &cfg,
                    &healed_at_end.borrow(),
                    &must_survive_end.borrow(),
                    admit_saw_congested_end.get(),
                )
            });
    }
}

fn evaluate_recovery(
    report: &RunSummary,
    cfg: &RecoveryProbe,
    healed_ids: &BTreeSet<String>,
    must_survive: &BTreeSet<String>,
    admit_saw_congested: bool,
) -> Result<(), String> {
    let rec_start = cfg.faults_end.as_secs() + cfg.eval_offset_s;
    let total_secs = cfg.total_duration.as_secs();
    if total_secs <= rec_start {
        return Err(format!(
            "recovery window ({rec_start}..{total_secs}s) is empty; total_duration must exceed faults_end + {}s",
            cfg.eval_offset_s
        ));
    }
    let mut errs = Vec::new();
    if report.relay_congested || admit_saw_congested {
        errs.push(format!(
            "relay congestion did not clear after heal (at_10s={admit_saw_congested}, at_end={})",
            report.relay_congested
        ));
    }
    check_probe(
        report,
        RecoveryWindow {
            label: "recovery",
            start_s: rec_start,
            end_s: total_secs,
            min_decodable_pct: cfg.min_decodable_pct,
            max_e2e_p95_ms: cfg.max_e2e_p95_ms,
        },
        cfg.min_audio_pct,
        cfg.max_ttff_ms,
        &mut errs,
    );
    for id in healed_ids {
        check_healed_viewer(
            report,
            id,
            must_survive.contains(id),
            RecoveryWindow {
                label: id,
                start_s: rec_start,
                end_s: total_secs,
                min_decodable_pct: cfg.min_decodable_pct,
                max_e2e_p95_ms: cfg.max_e2e_p95_ms,
            },
            cfg.min_audio_pct,
            &mut errs,
        );
    }
    if errs.is_empty() {
        Ok(())
    } else {
        Err(errs.join("; "))
    }
}

fn heal_world(
    w: &mut World,
    clean_up: Link,
    clean_down: Link,
    bitrate_kbps: u32,
    healed_ids: &Rc<RefCell<BTreeSet<String>>>,
    must_survive: &Rc<RefCell<BTreeSet<String>>>,
) {
    w.set_host_would_block(0.0);
    w.set_host_send_error(0.0);
    w.set_host_recv_error(0.0);
    w.set_host_blackout(false);
    w.set_host_uplink(clean_up);
    w.set_host_downlink(clean_down);
    w.set_encoder_bitrate(bitrate_kbps);
    let snapshot: Vec<(String, bool)> = w
        .viewers()
        .filter(ViewerView::expect_connect)
        .map(|v| {
            (
                v.id().to_owned(),
                v.survived() && v.stall() == ViewerStall::None,
            )
        })
        .collect();
    let mut recorded = healed_ids.borrow_mut();
    let mut required = must_survive.borrow_mut();
    for (id, alive_unstalled) in snapshot {
        if w.viewer(&id).is_some() {
            w.set_viewer_links(&id, Link::new().delay(10.0), Link::new().delay(10.0));
            w.set_viewer_media(&id, MediaState::PLAYING);
            w.set_viewer_stall(&id, ViewerStall::None);
            recorded.insert(id.clone());
            if alive_unstalled {
                required.insert(id);
            }
        }
    }
}

fn check_probe(
    report: &RunSummary,
    spec: RecoveryWindow<'_>,
    min_audio: f64,
    max_ttff_ms: Option<u64>,
    errs: &mut Vec<String>,
) {
    let Some(viewer) = report.try_viewer(spec.label) else {
        errs.push(format!("{} viewer missing at run end", spec.label));
        return;
    };
    if !(viewer.connected && viewer.survived) {
        errs.push(format!(
            "{} viewer dropped (conn={}, surv={})",
            spec.label, viewer.connected, viewer.survived
        ));
        return;
    }
    if let Some(limit_ms) = max_ttff_ms {
        match viewer.ttff_ms {
            Some(ms) if ms <= limit_ms => {}
            Some(ms) => errs.push(format!(
                "{} ttff={ms}ms > {limit_ms}ms (PLI/keyframe recovery too slow)",
                spec.label
            )),
            None => errs.push(format!("{} never decoded a first frame", spec.label)),
        }
    }
    let window = viewer.window(
        Duration::from_secs(spec.start_s),
        Duration::from_secs(spec.end_s),
    );
    if let Err(reason) = check_window_quality(&window, spec) {
        errs.push(format!(
            "{reason} (blocked_awaiting_kf={})",
            viewer.frames_blocked_awaiting_kf
        ));
    }
    match window.audio_delivery_pct {
        Some(pct) if pct < min_audio => errs.push(format!(
            "{} window ({}..{}s) audio={pct:.1}% < {min_audio:.1}%",
            spec.label, spec.start_s, spec.end_s
        )),
        None => errs.push(format!(
            "{} window ({}..{}s) has no expected audio packets",
            spec.label, spec.start_s, spec.end_s
        )),
        Some(_) => {}
    }
}

fn check_healed_viewer(
    report: &RunSummary,
    id: &str,
    must_survive: bool,
    spec: RecoveryWindow<'_>,
    min_audio: f64,
    errs: &mut Vec<String>,
) {
    let Some(viewer) = report.try_viewer(id) else {
        if must_survive {
            errs.push(format!("{id} healed viewer missing at run end"));
        }
        return;
    };
    if !(viewer.connected && viewer.survived) {
        if must_survive {
            errs.push(format!(
                "{id} healed viewer dropped during recovery (conn={}, surv={})",
                viewer.connected, viewer.survived
            ));
        }
        return;
    }
    let window = viewer.window(
        Duration::from_secs(spec.start_s),
        Duration::from_secs(spec.end_s),
    );
    if let Err(reason) = check_window_quality(&window, spec) {
        errs.push(format!(
            "{reason} (blocked_awaiting_kf={})",
            viewer.frames_blocked_awaiting_kf
        ));
    }
    match window.audio_delivery_pct {
        Some(pct) if pct < min_audio => errs.push(format!(
            "{id} window ({}..{}s) audio={pct:.1}% < {min_audio:.1}%",
            spec.start_s, spec.end_s
        )),
        None => errs.push(format!(
            "{id} window ({}..{}s) has no expected audio packets",
            spec.start_s, spec.end_s
        )),
        Some(_) => {}
    }
}
