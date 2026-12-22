//! Test harness over [`Engine`] adding checks, universal invariants, phases, and Ctrl-C.

pub mod report;
mod run;
pub(crate) mod telemetry;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use crate::engine::{EncoderProfile, Engine, Next, SimTime, World};
use crate::random::Seed;
use crate::trace::ParquetWriter;

use report::ViewerReport;

pub(super) type MutCheckCallback = Box<dyn FnMut(&World) -> Result<(), String>>;
pub(super) type EndCheckCallback = Box<dyn FnOnce(&RunSummary) -> Result<(), String>>;

/// Execution options passed into [`Simulation::run`] and [`Simulation::run_with_parquet`].
#[derive(Clone, Default)]
pub struct RunConfig {
    /// Optional external cancellation flag (set by `Ctrl-C`).
    pub stop: Option<Arc<AtomicBool>>,
    /// Optional per-run wall-clock timeout flag (checked cooperatively between steps).
    pub timeout: Option<Arc<AtomicBool>>,
}

/// Classification of how a simulated run failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// Aborted mid-run by a universal safety invariant or live check callback.
    Abort,
    /// Completed the run but failed a universal final invariant or `on_end` check.
    Fail,
    /// Parquet writer returned an I/O or serialization error.
    Trace,
    /// Panicked inside simulation or daemon code.
    Panic,
}

impl FailureKind {
    /// Stable lowercase identifier for logs and trace events.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Abort => "abort",
            Self::Fail => "fail",
            Self::Trace => "trace",
            Self::Panic => "panic",
        }
    }
}

/// Lightweight post-run summary assembled in-memory for assertions and CLI output.
#[derive(Debug, Clone)]
pub struct RunSummary {
    /// Root seed used for this simulation.
    pub seed: u64,
    /// Environment label (`"internet"`, `"lan_eth"`, `"custom"`, ...).
    pub env: &'static str,
    /// Actual virtual duration simulated.
    pub duration: Duration,
    /// Host uplink packet drop events tallied during the run.
    pub host_uplink_drops: u64,
    /// Viewer link packet drop events tallied during the run.
    pub viewer_drops: u64,
    /// Cumulative keyframe PLIs processed by the source.
    pub relay_plis: u64,
    /// Whether relay session/pacer/counter bookkeeping was clean at run end.
    pub cleanup_ok: bool,
    /// Dead-handshake sessions left unreaped past grace period at run end.
    pub unreaped_dead_handshakes: usize,
    /// Total unexpected MTU drops (`mtu >= 1280`) across links at run end.
    pub mtu_drops: u64,
    /// Cumulative `whip::ingest` keyframe-start detector mismatches on packet 0.
    pub whip_kf_mismatches: u64,
    /// Whether the relay remained in congested mode at run end.
    pub relay_congested: bool,
    /// Network packet conservation result (`entered == accounted`) at run end.
    pub packet_conservation: Result<(), (u64, u64)>,
    /// Total corrupted frames detected across all viewers.
    pub bitstream_invalid_total: u64,
    /// Per-viewer reports sorted by id.
    pub viewers: Vec<ViewerReport>,
    /// Whether the simulation was stopped early via observer or signal.
    pub stopped: bool,
    /// Whether the simulation stopped early because the wall-clock timeout flag fired.
    pub timed_out: bool,
}

impl RunSummary {
    /// Looks up the latest viewer report by identifier if present, preferring a live session
    /// over earlier closed snapshots with the same id (e.g. after `World::replace_viewer`).
    pub fn try_viewer(&self, id: &str) -> Option<&ViewerReport> {
        self.viewers.iter().rfind(|v| v.id == id)
    }
}

/// Failure details emitted when a [`Simulation`] fails an invariant, check, or trace write.
#[derive(Debug, Clone)]
pub struct RunFailure {
    /// Root seed of the failed run.
    pub seed: u64,
    /// Failure category.
    pub kind: FailureKind,
    /// Elapsed virtual milliseconds reached before failure (`None` before start).
    pub elapsed_ms: Option<u64>,
    /// Configured simulation horizon in seconds.
    pub duration_secs: u64,
    /// Human-readable failure reason.
    pub reason: String,
}

pub(super) struct PhaseSchedule {
    entries: Vec<(u64, &'static str)>,
}

impl PhaseSchedule {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    fn set(&mut self, at: Duration, phase: &'static str) {
        let ms = run::as_ms(at);
        self.entries.push((ms, phase));
        self.entries.sort_by_key(|(t, _)| *t);
    }

    pub(super) fn phase_at(&self, elapsed_ms: u64) -> &'static str {
        self.entries
            .iter()
            .rev()
            .find(|(at, _)| *at <= elapsed_ms)
            .map_or("run", |(_, phase)| *phase)
    }
}

/// Runnable simulation composing a pure [`Engine`] with invariants, phases, checks, and end assertions.
pub struct Simulation {
    engine: Engine,
    duration: Duration,
    env: &'static str,
    detail: String,
    phases: PhaseSchedule,
    live_checks: Vec<(Duration, MutCheckCallback)>,
    end_checks: Vec<EndCheckCallback>,
}

impl Simulation {
    /// Creates a new runnable simulation wrapping `Engine::new(seed, encoder)`.
    pub fn new(seed: Seed, duration: Duration, encoder: EncoderProfile) -> Self {
        Self::with_topology(seed, duration, encoder, 1, false)
    }

    /// Creates a new runnable simulation wrapping `Engine::with_topology`.
    pub fn with_topology(
        seed: Seed,
        duration: Duration,
        encoder: EncoderProfile,
        shard_count: usize,
        dual_stack: bool,
    ) -> Self {
        Self {
            engine: Engine::with_topology(seed, encoder, shard_count, dual_stack),
            duration,
            env: "custom",
            detail: "custom".into(),
            phases: PhaseSchedule::new(),
            live_checks: Vec::new(),
            end_checks: Vec::new(),
        }
    }

    /// Returns the simulation root seed.
    pub fn seed(&self) -> Seed {
        self.engine.seed()
    }

    /// Returns the configured simulation horizon.
    pub fn duration(&self) -> Duration {
        self.duration
    }

    /// Provides mutable access to the underlying pure [`Engine`] for generators and test builders.
    pub fn engine(&mut self) -> &mut Engine {
        &mut self.engine
    }

    /// Attaches environment and description metadata stamped onto reports and Parquet traces.
    pub fn with_meta(&mut self, env: &'static str, detail: impl Into<String>) -> &mut Self {
        self.env = env;
        self.detail = detail.into();
        self
    }

    /// Schedules a phase label transition stamped onto subsequent report and Parquet rows.
    pub fn phase_at(&mut self, at: Duration, phase: &'static str) -> &mut Self {
        self.phases.set(at, phase);
        self
    }

    /// Registers a one-shot action executed at elapsed timestamp `at`.
    pub fn at(&mut self, at: Duration, f: impl FnOnce(&mut World) + 'static) -> &mut Self {
        let mut opt = Some(f);
        self.engine.schedule(SimTime::from_duration(at), move |s| {
            if let Some(cb) = opt.take() {
                cb(s);
            }
            Next::Done
        });
        self
    }

    /// Registers a recurring check evaluated every `interval` after step physics.
    pub fn check_every(
        &mut self,
        interval: Duration,
        f: impl FnMut(&World) -> Result<(), String> + 'static,
    ) -> &mut Self {
        self.live_checks
            .push((interval.max(Duration::from_millis(1)), Box::new(f)));
        self
    }

    /// Registers a post-run check evaluated once against the finalized [`RunSummary`].
    pub fn on_end(
        &mut self,
        f: impl FnOnce(&RunSummary) -> Result<(), String> + 'static,
    ) -> &mut Self {
        self.end_checks.push(Box::new(f));
        self
    }

    /// Runs the simulation without Parquet tracing, returning [`RunSummary`] or [`RunFailure`].
    pub fn run(self, cfg: &RunConfig) -> Result<RunSummary, RunFailure> {
        run::execute_simulation(self, cfg, None, None)
    }

    /// Runs the simulation while streaming periodic samples and events into `writer`.
    pub fn run_with_parquet(
        self,
        cfg: &RunConfig,
        sample_interval: Duration,
        writer: &mut ParquetWriter,
    ) -> Result<RunSummary, RunFailure> {
        run::execute_simulation(
            self,
            cfg,
            Some(sample_interval.max(Duration::from_millis(1))),
            Some(writer),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use std::time::Duration;

    use arrow_array::{Array, RecordBatch, StringArray};

    use crate::engine::{EncoderProfile, ViewerSpec};
    use crate::random::Seed;
    use crate::trace::ParquetWriter;

    use super::{FailureKind, RunConfig, Simulation};

    fn str_col<'a>(batch: &'a RecordBatch, name: &str) -> &'a StringArray {
        batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("missing column {name}"))
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap_or_else(|| panic!("expected Utf8 column {name}"))
    }

    #[test]
    fn check_every_abort_and_on_end_failure_report_correct_kind() {
        let mut abort_sim = Simulation::new(
            Seed(7),
            Duration::from_secs(10),
            EncoderProfile::cbr(8_000, 60),
        );
        abort_sim
            .at(Duration::ZERO, |w| {
                w.spawn_viewer(ViewerSpec::new("v0"));
            })
            .check_every(Duration::from_secs(1), |w| {
                if w.now().to_duration() >= Duration::from_secs(2) {
                    return Err("forced live check failure".into());
                }
                Ok(())
            });
        let abort_err = abort_sim
            .run(&RunConfig::default())
            .expect_err("expected live abort");
        assert_eq!(abort_err.kind, FailureKind::Abort);
        assert_eq!(abort_err.elapsed_ms, Some(2_000));
        assert!(abort_err.reason.contains("forced live check failure"));

        let mut fail_sim = Simulation::new(
            Seed(7),
            Duration::from_secs(5),
            EncoderProfile::cbr(8_000, 60),
        );
        fail_sim
            .at(Duration::ZERO, |w| {
                w.spawn_viewer(ViewerSpec::new("v0"));
            })
            .on_end(|_| Err("forced post-run failure".into()));
        let fail_err = fail_sim
            .run(&RunConfig::default())
            .expect_err("expected final fail");
        assert_eq!(fail_err.kind, FailureKind::Fail);
        assert_eq!(fail_err.elapsed_ms, Some(5_000));
        assert!(fail_err.reason.contains("forced post-run failure"));
    }

    #[test]
    fn stop_flag_halts_simulation_and_parquet_streams_cleanly() {
        let tmp = std::env::temp_dir().join("tiwi_dst_harness_stop.parquet");
        let _ = fs::remove_file(&tmp);

        let stop = Arc::new(AtomicBool::new(false));
        let stop_trigger = Arc::clone(&stop);
        let mut sim = Simulation::new(
            Seed(9),
            Duration::from_secs(10),
            EncoderProfile::cbr(8_000, 60),
        );
        sim.with_meta("custom", "stop_test")
            .phase_at(Duration::ZERO, "warmup")
            .at(Duration::ZERO, |w| {
                w.spawn_viewer(ViewerSpec::new("v0"));
            })
            .at(Duration::from_secs(2), move |_| {
                stop_trigger.store(true, AtomicOrdering::Relaxed);
            });

        let mut writer = ParquetWriter::create(&tmp).expect("create writer");
        let report = sim
            .run_with_parquet(
                &RunConfig {
                    stop: Some(stop),
                    timeout: None,
                },
                Duration::from_millis(250),
                &mut writer,
            )
            .expect("stopped simulation succeeds cleanly");
        assert!(report.stopped);
        assert!(!report.timed_out);
        assert!(report.duration >= Duration::from_secs(2));
        assert!(report.duration < Duration::from_millis(2_100));
        let sum = writer.finish().expect("finish parquet");
        assert!(sum.rows >= 9);

        let file = fs::File::open(&sum.path).expect("open written parquet");
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("read parquet")
            .build()
            .expect("build reader");
        let mut saw_run_start = false;
        let mut saw_sample = false;
        let mut saw_run_end_warmup = false;
        for batch in reader {
            let batch = batch.expect("batch");
            assert!(batch.column_by_name("run_id").is_some());
            let row_kinds = str_col(&batch, "row_kind");
            let phases = str_col(&batch, "phase");
            let event_kinds = str_col(&batch, "event_kind");
            for i in 0..batch.num_rows() {
                if row_kinds.value(i) == "sample" {
                    saw_sample = true;
                } else if !event_kinds.is_null(i) {
                    match event_kinds.value(i) {
                        "run_start" => saw_run_start = true,
                        "run_end" => {
                            assert_eq!(phases.value(i), "warmup");
                            saw_run_end_warmup = true;
                        }
                        _ => {}
                    }
                }
            }
        }
        assert!(saw_run_start);
        assert!(saw_sample);
        assert!(saw_run_end_warmup);
        let _ = fs::remove_file(&sum.path);
    }

    #[test]
    fn timeout_flag_halts_simulation_separately_from_stop() {
        let timeout = Arc::new(AtomicBool::new(false));
        let timeout_trigger = Arc::clone(&timeout);
        let mut sim = Simulation::new(
            Seed(11),
            Duration::from_secs(10),
            EncoderProfile::cbr(8_000, 60),
        );
        sim.at(Duration::ZERO, |w| {
            w.spawn_viewer(ViewerSpec::new("v0"));
        })
        .at(Duration::from_secs(1), move |_| {
            timeout_trigger.store(true, AtomicOrdering::Relaxed);
        });

        let report = sim
            .run(&RunConfig {
                stop: None,
                timeout: Some(timeout),
            })
            .expect("timed-out simulation returns cleanly");
        assert!(!report.stopped);
        assert!(report.timed_out);
        assert!(report.duration >= Duration::from_secs(1));
        assert!(report.duration < Duration::from_millis(1_100));
    }

    #[test]
    fn try_viewer_returns_latest_report_after_replace() {
        let mut sim = Simulation::new(
            Seed(13),
            Duration::from_secs(6),
            EncoderProfile::cbr(8_000, 60),
        );
        sim.at(Duration::ZERO, |w| {
            w.spawn_viewer(ViewerSpec::new("v0"));
        })
        .at(Duration::from_secs(3), |w| {
            w.replace_viewer(ViewerSpec::new("v0"));
        });

        let summary = sim.run(&RunConfig::default()).expect("run succeeds");
        assert!(
            summary.viewers.iter().filter(|v| v.id == "v0").count() >= 2,
            "expected closed + live snapshots for replaced viewer"
        );
        let latest = summary.try_viewer("v0").expect("latest v0 report");
        let tail = latest.window(Duration::from_secs(4), Duration::from_secs(6));
        assert!(
            !tail.undetermined && tail.total_expected_active > 0,
            "try_viewer must return the live replacement active during 4..6s"
        );
    }
}
