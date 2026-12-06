use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use rand::RngCore;
use rand::rngs::OsRng;
use tiwi_daemon::dst::run_seed;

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

fn main() {
    let mut sim_secs: u64 = std::env::var("DST_DURATION")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(600);
    let mut root_seed: Option<u64> = std::env::var("DST_SEED").ok().and_then(|s| s.parse().ok());
    let mut random_seed = false;
    let mut seeds_arg: usize = std::env::var("DST_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(64);
    let mut workers_arg: Option<usize> = std::env::var("DST_WORKERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0);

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
            "-h" | "--help" => {
                println!(
                    "Usage: dst [--duration <secs>] [--seeds <n|0=inf>] [--seed <u64> | --random] [--workers <n>]"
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
    eprintln!("[DST] duration={sim_secs}s seeds={seeds_label} seed={root_seed} workers={workers}");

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
                        match run_seed(seed, duration, &sim_secs_done) {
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
