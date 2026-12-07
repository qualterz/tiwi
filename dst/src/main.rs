use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime};

use rand::RngCore;
use rand::rngs::OsRng;
use tiwi_daemon::format_utc_filename_ts;
use tiwi_dst::{RunConfig, TraceWriter, run_seed};

fn fmt_clock(secs: u64) -> String {
    if secs >= 3600 {
        format!(
            "{:02}:{:02}:{:02}",
            secs / 3600,
            (secs % 3600) / 60,
            secs % 60
        )
    } else {
        format!("{:02}:{:02}", secs / 60, secs % 60)
    }
}

fn fmt_sim(secs: u64) -> String {
    if secs >= 86_400 {
        format!("{}d{:02}h", secs / 86_400, (secs % 86_400) / 3600)
    } else if secs >= 3600 {
        format!("{}h{:02}m", secs / 3600, (secs % 3600) / 60)
    } else if secs >= 60 {
        format!("{}m{:02}s", secs / 60, secs % 60)
    } else {
        format!("{secs}s")
    }
}

fn env_parse<T: FromStr>(name: &str) -> Option<T> {
    std::env::var(name).ok().and_then(|s| s.parse().ok())
}

fn resolve_trace_path(
    raw: PathBuf,
    root_seed: u64,
    seeds_label: &str,
    sim_secs: u64,
    now: SystemTime,
) -> PathBuf {
    let raw_str = raw.to_string_lossy();
    let ends_with_sep = raw_str.ends_with('/') || raw_str.ends_with('\\');
    let is_parquet_file = !ends_with_sep
        && !raw.is_dir()
        && raw
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("parquet"));
    if is_parquet_file {
        return raw;
    }
    let ts = format_utc_filename_ts(now);
    raw.join(format!(
        "dst-{ts}-s{root_seed}-n{seeds_label}-{sim_secs}s.parquet"
    ))
}

fn main() {
    let mut sim_secs: u64 = env_parse("DST_DURATION").unwrap_or(600);
    let mut root_seed: Option<u64> = env_parse("DST_SEED");
    let mut random_seed = false;
    let mut seeds_arg: usize = env_parse("DST_SEEDS").unwrap_or(64);
    let mut workers_arg: Option<usize> = env_parse("DST_WORKERS").filter(|&n| n > 0);
    let mut trace_path: Option<PathBuf> = std::env::var("DST_TRACE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    let mut sample_interval_ms: u64 = env_parse("DST_SAMPLE_INTERVAL_MS")
        .filter(|&n| n > 0)
        .unwrap_or(100);

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--duration" => {
                sim_secs = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .expect("--duration requires a u64 (seconds)");
            }
            "--seed" => {
                root_seed = Some(
                    args.next()
                        .and_then(|v| v.parse().ok())
                        .expect("--seed requires a u64"),
                );
                random_seed = false;
            }
            "--random" => {
                root_seed = None;
                random_seed = true;
            }
            "--seeds" => {
                seeds_arg = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .expect("--seeds requires a usize (0 = infinite)");
            }
            "--workers" => {
                let w: usize = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .expect("--workers requires a positive usize");
                assert!(w > 0, "--workers must be > 0");
                workers_arg = Some(w);
            }
            "--trace" => {
                let p = args
                    .next()
                    .filter(|s| !s.trim().is_empty())
                    .expect("--trace requires a .parquet file path or output directory");
                trace_path = Some(PathBuf::from(p));
            }
            "--sample-interval" => {
                let ms: u64 = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .expect("--sample-interval requires a positive u64 (milliseconds)");
                assert!(ms > 0, "--sample-interval must be > 0");
                sample_interval_ms = ms;
            }
            "-h" | "--help" => {
                println!(
                    "Usage: tiwi-dst [--duration <secs>] [--seeds <n|0=inf>] [--seed <u64> | --random] [--workers <n>] [--trace <file.parquet|dir>] [--sample-interval <ms>]"
                );
                return;
            }
            other => {
                eprintln!("Unknown argument: {other}");
                std::process::exit(2);
            }
        }
    }

    let duration = Duration::from_secs(sim_secs);
    let seed_limit = if seeds_arg == 0 {
        None
    } else {
        Some(seeds_arg)
    };
    let root_seed = root_seed.unwrap_or_else(|| {
        if random_seed || seed_limit.is_none() {
            OsRng.next_u64()
        } else {
            0
        }
    });
    let workers = workers_arg
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(2)
        })
        .min(seed_limit.unwrap_or(usize::MAX).max(1));

    let seeds_label = seed_limit.map_or_else(|| "inf".to_string(), |n| n.to_string());
    let trace_path = trace_path
        .map(|p| resolve_trace_path(p, root_seed, &seeds_label, sim_secs, SystemTime::now()));

    let trace_writer = trace_path.as_ref().map(|p| {
        TraceWriter::create(p).unwrap_or_else(|e| {
            eprintln!("[DST] Failed to open trace {}: {e}", p.display());
            std::process::exit(2);
        })
    });
    let run_cfg = RunConfig {
        trace: trace_writer.clone(),
        sample_interval: Duration::from_millis(sample_interval_ms),
    };

    if let Some(p) = &trace_path {
        eprintln!(
            "[DST] duration={sim_secs}s seeds={seeds_label} seed={root_seed} workers={workers} trace={} sample_interval={sample_interval_ms}ms",
            p.display()
        );
    } else {
        eprintln!(
            "[DST] duration={sim_secs}s seeds={seeds_label} seed={root_seed} workers={workers}"
        );
    }

    let next_idx = AtomicUsize::new(0);
    let completed = AtomicUsize::new(0);
    let sim_secs_done = AtomicU64::new(0);
    let stop = AtomicBool::new(false);
    let active_workers = Mutex::new(workers);
    let all_done = Condvar::new();
    let started = Instant::now();

    let mut failures: Vec<(u64, String)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut local_failures = Vec::new();
                    loop {
                        if stop.load(Ordering::Relaxed) {
                            break;
                        }
                        let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                        if let Some(limit) = seed_limit
                            && idx >= limit
                        {
                            break;
                        }
                        let seed = root_seed.wrapping_add(idx as u64);
                        match run_seed(seed, duration, &sim_secs_done, &run_cfg) {
                            Ok(()) => {
                                completed.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(msg) => {
                                stop.store(true, Ordering::Relaxed);
                                local_failures.push((seed, msg));
                                break;
                            }
                        }
                    }
                    let mut guard = active_workers.lock().unwrap();
                    *guard -= 1;
                    if *guard == 0 {
                        all_done.notify_all();
                    }
                    local_failures
                })
            })
            .collect();

        let seed_secs = sim_secs.max(26);
        let target_sim_secs = seed_limit.map(|limit| limit as u64 * seed_secs);
        let target_sim_str = target_sim_secs.map(fmt_sim);
        let seed_dur_str = fmt_sim(seed_secs);
        let seeds_col_w = seed_limit.map_or(21, |limit| 17 + limit.to_string().len() * 2);
        let sim_col_w = match &target_sim_str {
            Some(t) => 5 + t.len().max(6) + t.len(),
            None => 5 + seed_dur_str.len().max(6) + seed_dur_str.len(),
        };
        let mut guard = active_workers.lock().unwrap();
        while *guard > 0 {
            let (g, _) = all_done
                .wait_timeout(guard, Duration::from_secs(1))
                .unwrap();
            guard = g;
            if *guard == 0 {
                break;
            }
            let now = Instant::now();
            let sim_total = sim_secs_done.load(Ordering::Relaxed);
            let done = completed.load(Ordering::Relaxed);
            let elapsed = now.duration_since(started).as_secs_f64();
            let avg_s_per_s = sim_total as f64 / elapsed.max(1e-6);
            let seeds_per_min = done as f64 * 60.0 / elapsed.max(1e-6);
            let elapsed_str = fmt_clock(elapsed as u64);
            let speed_col = format!("speed={avg_s_per_s:.1}s/s");

            if let (Some(limit), Some(target_secs), Some(target_str)) =
                (seed_limit, target_sim_secs, &target_sim_str)
            {
                let est_str = if sim_total > 0 && elapsed > 0.0 {
                    let total_secs = (target_secs as f64 / (sim_total as f64 / elapsed))
                        .round()
                        .max(elapsed) as u64;
                    fmt_clock(total_secs)
                } else {
                    "--:--".to_string()
                };
                let seeds_col = format!("seeds={done}/{limit} ({seeds_per_min:.1}/m)");
                let sim_col = format!("sim={}/{target_str}", fmt_sim(sim_total));
                eprintln!(
                    "[DST] {seeds_col:<seeds_col_w$}  {sim_col:<sim_col_w$}  {speed_col:<15}  time={elapsed_str}/{est_str}"
                );
            } else {
                let in_flight_sim = sim_total.saturating_sub(done as u64 * seed_secs);
                let avg_cur = (in_flight_sim / (*guard as u64).max(1)).min(seed_secs);
                let seeds_col = format!("seeds={done} ({seeds_per_min:.1}/m)");
                let sim_col = format!("sim={}/{seed_dur_str}", fmt_sim(avg_cur));
                eprintln!(
                    "[DST] {seeds_col:<seeds_col_w$}  {sim_col:<sim_col_w$}  {speed_col:<15}  time={elapsed_str}"
                );
            }
        }

        handles
            .into_iter()
            .flat_map(|h| h.join().expect("dst worker panicked"))
            .collect()
    });

    if let Some(writer) = trace_writer {
        match writer.finish() {
            Ok(s) => {
                let ratio = if s.final_bytes > 0 {
                    s.online_bytes as f64 / s.final_bytes as f64
                } else {
                    1.0
                };
                eprintln!(
                    "[DST] trace={} rows={} online={:.1}KB final={:.1}KB (recompress {ratio:.2}x)",
                    s.path.display(),
                    s.rows,
                    s.online_bytes as f64 / 1024.0,
                    s.final_bytes as f64 / 1024.0
                );
            }
            Err(e) => {
                eprintln!("[DST] Failed to finalize trace: {e}");
                std::process::exit(1);
            }
        }
    }

    failures.sort_by_key(|(seed, _)| *seed);
    if !failures.is_empty() {
        let failing_seeds: Vec<String> = failures.iter().map(|(s, _)| s.to_string()).collect();
        eprintln!(
            "\n{}/{seeds_label} DST seeds failed (ordered by seed: [{}]). First failure:\n{}",
            failures.len(),
            failing_seeds.join(", "),
            failures[0].1
        );
        std::process::exit(1);
    }

    let done = completed.load(Ordering::Relaxed);
    let elapsed = started.elapsed().as_secs_f64();
    eprintln!("[DST] OK: {done} seeds passed in {elapsed:.1}s");
}

#[cfg(test)]
mod tests {
    use std::time::UNIX_EPOCH;

    use super::*;

    #[test]
    fn resolves_trace_file_vs_dir_with_utc_timestamp() {
        let leap_day = UNIX_EPOCH + Duration::from_secs(1_709_210_096);

        let exact = resolve_trace_path(PathBuf::from("out/run.parquet"), 0, "64", 120, UNIX_EPOCH);
        assert_eq!(exact, PathBuf::from("out/run.parquet"));

        let dir = resolve_trace_path(PathBuf::from("traces"), 42, "16", 300, leap_day);
        assert_eq!(
            dir,
            PathBuf::from("traces").join("dst-2024-02-29T12-34-56Z-s42-n16-300s.parquet")
        );

        let inf = resolve_trace_path(PathBuf::from("traces/"), 7, "inf", 600, UNIX_EPOCH);
        assert_eq!(
            inf,
            PathBuf::from("traces/").join("dst-1970-01-01T00-00-00Z-s7-ninf-600s.parquet")
        );
    }
}
