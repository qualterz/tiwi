//! Multi-seed deterministic swarm-test CLI entrypoint for `tiwi-dst`.

mod cli;

use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use clap::Parser;
use rand::RngCore;
use rand::rngs::OsRng;

use tiwi_dst::{
    COMMIT, FailureKind, ParquetWriter, RunConfig, RunFailure, RunSummary, Seed, TraceSummary,
    generate, generate_run_id, run_with_virtual_logger,
};

use cli::{CliArgs, CountArg, SeedArg};

fn main() -> ExitCode {
    let args = CliArgs::parse();

    let root_seed = match args.seed {
        SeedArg::Fixed(s) => s,
        SeedArg::Random => OsRng.next_u64(),
    };
    let writer = match &args.trace_file {
        Some(path) => match ParquetWriter::create(path) {
            Ok(w) => Some(w),
            Err(err) => {
                eprintln!("[DST] error: trace init failed: {err}");
                return ExitCode::from(1);
            }
        },
        None => None,
    };
    let run_id = writer.as_ref().map_or_else(
        || generate_run_id(SystemTime::now()),
        |w| w.run_id().to_owned(),
    );

    run_batch(&args, &run_id, root_seed, writer)
}

fn run_batch(
    args: &CliArgs,
    run_id: &str,
    root_seed: u64,
    mut writer: Option<ParquetWriter>,
) -> ExitCode {
    let stop = install_ctrlc_flag();
    let duration_secs = args.duration_secs;
    let commit = COMMIT.unwrap_or("unknown");
    let timeout_suffix = args
        .timeout_secs
        .map_or_else(String::new, |s| format!("  timeout={s}s"));
    let trace_suffix = writer
        .as_ref()
        .map_or_else(String::new, |w| format!("  trace={}", w.path().display()));
    let count_label = args.count.label();
    eprintln!(
        "[DST] start  run_id={run_id}  commit={commit}  count={count_label}  seed={root_seed}  duration={duration_secs}s{timeout_suffix}  sample_ms={}{trace_suffix}",
        args.sample_interval_ms
    );

    let mut interrupted = false;
    let mut failed = false;
    let mut i = 0u64;
    while args.count.allows(i) {
        if stop.load(Ordering::Relaxed) {
            interrupted = true;
            break;
        }
        let seed = root_seed.wrapping_add(i);
        i = i.wrapping_add(1);
        let timer = args
            .timeout_secs
            .map(|s| SeedTimeout::start(Duration::from_secs(s)));
        let run_cfg = RunConfig {
            stop: Some(Arc::clone(&stop)),
            timeout: timer.as_ref().map(SeedTimeout::flag),
        };
        let started = Instant::now();
        let outcome = run_one_seed(seed, args, &run_cfg, writer.as_mut());
        let wall = started.elapsed();
        drop(timer);
        match outcome {
            Ok(summary) if summary.stopped => {
                interrupted = true;
                break;
            }
            Ok(summary) if summary.timed_out => {
                print_timeout(&summary, wall);
                failed = true;
            }
            Ok(summary) => {
                print_pass(&summary, wall);
            }
            Err(fail) => {
                let fail_kind = fail.kind;
                print_fail(
                    fail.seed,
                    fail_kind,
                    fail.elapsed_ms,
                    Some(wall),
                    &fail.reason,
                );
                failed = true;
                if fail_kind == FailureKind::Trace {
                    break;
                }
            }
        }
    }

    let trace_res = writer.map(ParquetWriter::finish).transpose();
    let trace_failed = report_trace_outcome(args, root_seed, !failed, trace_res);

    if failed || trace_failed {
        ExitCode::from(1)
    } else if interrupted {
        ExitCode::from(130)
    } else {
        ExitCode::SUCCESS
    }
}

fn run_one_seed(
    seed: u64,
    args: &CliArgs,
    run_cfg: &RunConfig,
    mut writer: Option<&mut ParquetWriter>,
) -> Result<RunSummary, RunFailure> {
    let duration_secs = args.duration_secs;
    let duration = Duration::from_secs(duration_secs);
    let sample_interval = Duration::from_millis(args.sample_interval_ms);
    let mut sim_started = false;
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
        let sim = generate(Seed(seed), duration);
        sim_started = true;
        run_with_virtual_logger(args.log_level, || {
            if let Some(w) = writer.as_deref_mut() {
                sim.run_with_parquet(run_cfg, sample_interval, w)
            } else {
                sim.run(run_cfg)
            }
        })
    }));
    match outcome {
        Ok(res) => res,
        Err(payload) => {
            let reason = panic_reason(payload);
            if sim_started && let Some(pw) = writer {
                let _ = pw.push_event(
                    seed,
                    "panic",
                    0,
                    "run_end",
                    Some(FailureKind::Panic.as_str()),
                    &reason,
                );
            }
            Err(RunFailure {
                seed,
                kind: FailureKind::Panic,
                elapsed_ms: None,
                duration_secs,
                reason,
            })
        }
    }
}

fn panic_reason(payload: Box<dyn Any + Send>) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_string())
}

fn install_ctrlc_flag() -> Arc<AtomicBool> {
    let stop = Arc::new(AtomicBool::new(false));
    let stop_handler = Arc::clone(&stop);
    let _ = ctrlc::set_handler(move || {
        stop_handler.store(true, Ordering::Relaxed);
    });
    stop
}

struct SeedTimeout {
    flag: Arc<AtomicBool>,
    cancel: Option<mpsc::Sender<()>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl SeedTimeout {
    fn start(duration: Duration) -> Self {
        let flag = Arc::new(AtomicBool::new(false));
        let flag_thread = Arc::clone(&flag);
        let (tx, rx) = mpsc::channel();
        let thread = thread::spawn(move || {
            if rx.recv_timeout(duration) == Err(mpsc::RecvTimeoutError::Timeout) {
                flag_thread.store(true, Ordering::Relaxed);
            }
        });
        Self {
            flag,
            cancel: Some(tx),
            thread: Some(thread),
        }
    }

    fn flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.flag)
    }
}

impl Drop for SeedTimeout {
    fn drop(&mut self) {
        drop(self.cancel.take());
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

fn fmt_wall(d: Duration) -> String {
    if d < Duration::from_secs(1) {
        format!("{}ms", d.as_millis())
    } else {
        format!("{:.2}s", d.as_secs_f64())
    }
}

fn print_pass(summary: &RunSummary, wall: Duration) {
    println!(
        "[DST] PASS  seed={}  env={}  duration={}s  wall={}  plis={}  viewers={}",
        summary.seed,
        summary.env,
        summary.duration.as_secs(),
        fmt_wall(wall),
        summary.relay_plis,
        summary.viewers.len()
    );
}

fn print_timeout(summary: &RunSummary, wall: Duration) {
    println!(
        "[DST] TIMEOUT  seed={}  env={}  duration={}s  wall={}  plis={}  viewers={}",
        summary.seed,
        summary.env,
        summary.duration.as_secs(),
        fmt_wall(wall),
        summary.relay_plis,
        summary.viewers.len()
    );
}

fn print_fail(
    seed: u64,
    kind: FailureKind,
    elapsed_ms: Option<u64>,
    wall: Option<Duration>,
    reason: &str,
) {
    let elapsed = elapsed_ms.map_or_else(|| "none".into(), |ms| format!("{ms}ms"));
    let wall_suffix = wall.map_or_else(String::new, |w| format!("  wall={}", fmt_wall(w)));
    let clean_reason = reason.replace('"', "\\\"").replace(['\n', '\r'], " ");
    println!(
        "[DST] FAIL  seed={}  kind={}  elapsed={}{wall_suffix}  reason=\"{}\"",
        seed,
        kind.as_str(),
        elapsed,
        clean_reason
    );
}

fn report_trace_outcome(
    args: &CliArgs,
    root_seed: u64,
    no_run_failures: bool,
    trace_res: Result<Option<TraceSummary>, String>,
) -> bool {
    match trace_res {
        Ok(Some(sum)) => {
            eprintln!(
                "[DST] trace  path={}  rows={}  bytes={}",
                sum.path.display(),
                sum.rows,
                sum.file_bytes
            );
            false
        }
        Ok(None) => false,
        Err(err) => {
            if no_run_failures && args.count == CountArg::Finite(1) {
                print_fail(root_seed, FailureKind::Trace, None, None, &err);
            } else {
                eprintln!("[DST] trace finish error: {err}");
            }
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::thread;
    use std::time::Duration;

    use super::{SeedTimeout, fmt_wall};

    #[test]
    fn fmt_wall_switches_from_ms_to_secs() {
        assert_eq!(fmt_wall(Duration::from_millis(0)), "0ms");
        assert_eq!(fmt_wall(Duration::from_millis(42)), "42ms");
        assert_eq!(fmt_wall(Duration::from_millis(1_234)), "1.23s");
    }

    #[test]
    fn seed_timeout_sets_flag_on_expiry_and_cancels_on_drop() {
        let cancelled = SeedTimeout::start(Duration::from_secs(60));
        let cancelled_flag = cancelled.flag();
        drop(cancelled);
        assert!(!cancelled_flag.load(Ordering::Relaxed));

        let expired = SeedTimeout::start(Duration::from_millis(15));
        let expired_flag = expired.flag();
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        while !expired_flag.load(Ordering::Relaxed) && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(expired_flag.load(Ordering::Relaxed));
    }
}
