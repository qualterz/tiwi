use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use clap::Parser;
use tiwi_daemon::sim::report::ScenarioReport;
use tiwi_daemon::sim::runner::run_scenario;
use tiwi_daemon::sim::scenario::{
    ALL_CHURNS, ALL_FAULTS, ALL_MEDIA, Bitrate, Churn, Fault, Load, Uplink, ViewerMix,
};
use tiwi_daemon::sim::suite::{ALL_SUITES, AxisGrid, ExplosionResult, Suite, SuiteEntry};

/// Deterministic multi-axis streaming simulator for tiwi's real WebRTC relay.
#[derive(Parser, Debug)]
#[command(
    name = "tiwi-sim",
    about = "Composable deterministic WebRTC relay simulator"
)]
struct Args {
    /// Named scenario suite: common (default when no axes given), isp-capacity, viewer-mix,
    /// churn, faults, mobile, pairwise, comprehensive.
    #[arg(long)]
    suite: Option<String>,

    /// Host uplink(s) in `[<medium>][-<queue>][-<speed>]` format (comma-separated, or 'all').
    /// Media: 3g, 4g, 5g, starlink, vdsl, cable, copper, wifi24, wifi, vpn, fiber.
    /// Queues: fifo, aqm/pie, policed. Examples: 4g-30m, copper-100m, fiber-policed-300m, 1g.
    #[arg(long)]
    uplink: Option<String>,

    /// Stream bitrate(s) (comma-separated, or 'all': 2m,4m,8m,16m,24m,32m). Also accepts e.g. 6000k.
    #[arg(long)]
    bitrate: Option<String>,

    /// Stream frame rate(s) (comma-separated, or 'all': 30,60). Defaults to 60.
    #[arg(long)]
    fps: Option<String>,

    /// Target viewer load (comma-separated, or 'all': 1/5..5/5). Accepts fractions (1/5, 3/5),
    /// percentages (60%), or exact viewer counts (1v, 5v, 10v).
    #[arg(long)]
    load: Option<String>,

    /// Viewer audience mix(es) (comma-separated, or 'all'): wired, wifi, mobile, mixed, diverse,
    /// global, intl, peering, isolation, throttled, vpn-1280, asym-rtcp, or `isp:<uplink>[@<metro|regional|intl|peering>]`.
    #[arg(long)]
    viewers: Option<String>,

    /// Viewer churn pattern(s) (comma-separated, or 'all'): steady, burst, low, high, empty-to-join, dead-handshake.
    #[arg(long)]
    churn: Option<String>,

    /// Mid-stream fault schedule(s) (comma-separated, or 'all'): none, encoder-stall, blackout,
    /// host-blackout, bg-tab, cgnat-rebind, contention, starlink-handoff, chaos.
    #[arg(long)]
    fault: Option<String>,

    /// Use a feasibility-constrained 2-way pairwise covering array across the selected axes.
    /// If no axis flags are provided, sweeps all 7 realistic axes pairwise.
    #[arg(long)]
    pairwise: bool,

    /// Prune unrealistic combinations in ad-hoc Cartesian axis sweeps using the realism validator.
    #[arg(long)]
    realistic: bool,

    /// Print the resolved scenario plan and pruning stats without running simulations.
    #[arg(long)]
    dry_run: bool,

    /// Maximum viewers per run when scaling by uplink load fraction.
    #[arg(long, default_value_t = 24)]
    max_viewers: usize,

    /// Simulated duration per run in seconds (use e.g. 30 or 60 for long-horizon soak runs).
    #[arg(long, default_value_t = 15)]
    duration: u64,

    /// Starting PRNG seed for deterministic replay.
    #[arg(long, default_value_t = 42)]
    seed: u64,

    /// Number of consecutive seeds to run per scenario for DST bug hunting (seed..seed+N).
    #[arg(long, default_value_t = 1)]
    seeds: u64,

    /// Parallel worker threads (defaults to available CPU cores).
    #[arg(long)]
    jobs: Option<usize>,

    /// Write full JSON report (including axes, 1s timelines, events, and alerts) to a file.
    #[arg(long)]
    json: Option<PathBuf>,

    /// Print per-second timeline, host LinkModel factors, events, and alert details for each run.
    #[arg(long)]
    trace: bool,

    /// List all suites, generated ISP profiles, and axis presets, then exit.
    #[arg(long)]
    list: bool,
}

fn main() {
    let args = Args::parse();

    if args.list {
        print_axis_catalog();
        return;
    }

    let any_axis_explicit = args.uplink.is_some()
        || args.bitrate.is_some()
        || args.fps.is_some()
        || args.load.is_some()
        || args.viewers.is_some()
        || args.churn.is_some()
        || args.fault.is_some();

    if args.suite.is_some() && (any_axis_explicit || args.pairwise) {
        eprintln!("Cannot combine --suite with explicit axis flags or --pairwise. Pick one mode.");
        std::process::exit(1);
    }

    let mut is_2d_matrix = false;
    let mut axes_meta: Vec<(&str, Vec<String>)> = Vec::new();
    let mode_label: String;

    let explosion: ExplosionResult = if let Some(suite_raw) = args.suite.as_deref() {
        let suite = match Suite::parse(suite_raw) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1);
            }
        };
        mode_label = format!("suite:{}", suite.id());
        suite.generate(args.max_viewers, args.seed)
    } else if !any_axis_explicit && !args.pairwise {
        mode_label = "suite:common (default)".to_string();
        Suite::Common.generate(args.max_viewers, args.seed)
    } else {
        let default_all = args.pairwise && !any_axis_explicit;

        let uplinks = parse_list(
            args.uplink.as_deref(),
            default_all,
            Uplink::all,
            || vec![Uplink::default_spec()],
            Uplink::parse,
        );
        let bitrates = parse_list(
            args.bitrate.as_deref(),
            default_all,
            Bitrate::all,
            || vec![Bitrate::default_spec()],
            Bitrate::parse,
        );
        let fps_list = parse_list(
            args.fps.as_deref(),
            default_all,
            || vec![30u32, 60u32],
            || vec![60u32],
            parse_fps,
        );
        let loads = parse_list(
            args.load.as_deref(),
            default_all,
            Load::all,
            || vec![Load::default_spec()],
            Load::parse,
        );
        let viewers_list = parse_list(
            args.viewers.as_deref(),
            default_all,
            ViewerMix::all,
            || vec![ViewerMix::Wired],
            ViewerMix::parse,
        );
        let churns = parse_list(
            args.churn.as_deref(),
            default_all,
            Churn::all,
            || vec![Churn::Steady],
            Churn::parse,
        );
        let faults = parse_list(
            args.fault.as_deref(),
            default_all,
            Fault::all,
            || vec![Fault::None],
            Fault::parse,
        );

        axes_meta = vec![
            ("uplink", uplinks.iter().map(Uplink::id).collect()),
            ("bitrate", bitrates.iter().map(Bitrate::label).collect()),
            ("fps", fps_list.iter().map(|f| format!("{f}fps")).collect()),
            ("load", loads.iter().map(Load::label).collect()),
            ("viewers", viewers_list.iter().map(ViewerMix::id).collect()),
            ("churn", churns.iter().map(|c| c.id().to_string()).collect()),
            ("fault", faults.iter().map(|f| f.id().to_string()).collect()),
        ];

        let grid = AxisGrid {
            uplinks: &uplinks,
            bitrates: &bitrates,
            fps: &fps_list,
            loads: &loads,
            viewers: &viewers_list,
            churns: &churns,
            faults: &faults,
        };

        if args.pairwise {
            mode_label = "pairwise (realistic)".to_string();
            grid.constrained_pairwise(args.max_viewers, args.seed)
        } else if args.realistic {
            mode_label = "cartesian (realistic)".to_string();
            let res = grid.explode_realistic("custom", args.max_viewers);
            if res.entries.len() > 600 && !args.dry_run {
                eprintln!(
                    "Refusing to run {} realistic combinations (>600). Narrow axes, pass --dry-run, or add --pairwise.",
                    res.entries.len()
                );
                std::process::exit(1);
            }
            is_2d_matrix = axes_meta.iter().filter(|(_, v)| v.len() > 1).count() == 2;
            res
        } else {
            let total = grid.total();
            if total > 600 && !args.dry_run {
                eprintln!(
                    "Refusing to run {total} Cartesian combinations (>600). Narrow axes, add --realistic, or add --pairwise."
                );
                std::process::exit(1);
            }
            mode_label = "cartesian".to_string();
            is_2d_matrix = axes_meta.iter().filter(|(_, v)| v.len() > 1).count() == 2;
            grid.explode_all("custom")
        }
    };

    if explosion.entries.is_empty() {
        eprintln!("No realistic scenarios matched the selected axes.");
        print_pruning_summary(&explosion);
        std::process::exit(1);
    }

    if args.dry_run {
        print_dry_run(&mode_label, &explosion, args.max_viewers);
        return;
    }

    let duration = Duration::from_secs(args.duration.max(5));
    let num_seeds = args.seeds.max(1);
    let total_runs = explosion.entries.len() * num_seeds as usize;

    let jobs = args
        .jobs
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        })
        .clamp(1, total_runs.max(1));

    if num_seeds > 1 {
        println!(
            "Running {} simulation(s) ({} scenarios x {} seeds: {}..{}) [{}] (sim={}s, max_viewers={}, jobs={})...",
            total_runs,
            explosion.entries.len(),
            num_seeds,
            args.seed,
            args.seed.wrapping_add(num_seeds),
            mode_label,
            duration.as_secs(),
            args.max_viewers,
            jobs,
        );
    } else {
        println!(
            "Running {} simulation(s) [{}] (sim={}s, seed={}, max_viewers={}, jobs={})...",
            total_runs,
            mode_label,
            duration.as_secs(),
            args.seed,
            args.max_viewers,
            jobs,
        );
    }
    if explosion.pruned_total() > 0 || explosion.deduped > 0 {
        println!(
            "Space: {} raw -> {} pruned (unrealistic), {} deduped -> {} selected.\n",
            explosion.raw_candidates,
            explosion.pruned_total(),
            explosion.deduped,
            explosion.entries.len(),
        );
    } else {
        println!();
    }

    let t_start = Instant::now();
    let reports = run_parallel(
        &explosion.entries,
        duration,
        args.seed,
        num_seeds,
        args.max_viewers,
        jobs,
    );
    let wall_total = t_start.elapsed();

    let varying: Vec<(&str, Vec<String>)> = axes_meta
        .into_iter()
        .filter(|(_, vals)| vals.len() > 1)
        .collect();

    if num_seeds == 1 && is_2d_matrix && varying.len() == 2 {
        let (row_axis, row_vals) = &varying[0];
        let (col_axis, col_vals) = &varying[1];
        print_2d_matrix(row_axis, row_vals, col_axis, col_vals, &reports);
    } else if num_seeds == 1 {
        let tags: Vec<Option<&str>> = explosion.entries.iter().map(|e| e.tag.as_deref()).collect();
        print_table(&reports, &varying, &tags);
    } else {
        print_multi_seed_summary(&explosion.entries, &reports, args.seed, num_seeds, duration);
    }

    let fail_runs = reports.iter().filter(|r| r.has_fail()).count();
    let warn_runs = reports
        .iter()
        .filter(|r| !r.has_fail() && r.has_warn())
        .count();
    let clean_runs = reports.len() - fail_runs - warn_runs;

    println!(
        "\nCompleted {} run(s) in {:.2}s wall time (sim total {}s, {:.1}x real-time) — {} OK, {} warn, {} fail.",
        reports.len(),
        wall_total.as_secs_f64(),
        reports.len() as u64 * duration.as_secs(),
        (reports.len() as f64 * duration.as_secs_f64()) / wall_total.as_secs_f64().max(0.001),
        clean_runs,
        warn_runs,
        fail_runs,
    );

    if args.trace {
        let n_scenarios = explosion.entries.len();
        for (idx, r) in reports.iter().enumerate() {
            let tag = explosion.entries[idx % n_scenarios].tag.as_deref();
            print_trace(tag, r);
        }
    }

    if let Some(json_path) = &args.json {
        match serde_json::to_string_pretty(&reports) {
            Ok(data) => {
                if let Err(e) = std::fs::write(json_path, data) {
                    eprintln!("Failed to write JSON to {}: {e}", json_path.display());
                    std::process::exit(1);
                }
                println!("Wrote JSON report to {}", json_path.display());
            }
            Err(e) => {
                eprintln!("Failed to serialize JSON: {e}");
                std::process::exit(1);
            }
        }
    }
}

fn print_dry_run(mode_label: &str, res: &ExplosionResult, max_viewers: usize) {
    let has_tags = res.entries.iter().any(|e| e.tag.is_some());
    println!(
        "Dry run [{}]: {} scenario(s) (raw={}, pruned={}, deduped={})\n",
        mode_label,
        res.entries.len(),
        res.raw_candidates,
        res.pruned_total(),
        res.deduped,
    );
    print!("{:>3} {:<14}", "#", if has_tags { "TIER" } else { "SLICE" });
    if has_tags {
        print!(" {:<26}", "SCENARIO");
    }
    println!(
        " {:<18} {:<8} {:<6} {:>4} {:>5} {:<22} {:<7} FAULT",
        "UPLINK", "STREAM", "LOAD", "VIEW", "UTIL", "VIEWERS", "CHURN"
    );
    println!("{}", "-".repeat(if has_tags { 134 } else { 107 }));

    for (idx, e) in res.entries.iter().enumerate() {
        let s = &e.spec;
        let v = s
            .load
            .resolve_viewers(s.uplink.mbps, s.bitrate.kbps, max_viewers);
        let util = (v as f64 * (s.bitrate.kbps as f64 / 1_000.0)) / s.uplink.mbps.max(0.1) * 100.0;
        let stream = format!("{}@{}", s.bitrate.label(), s.fps);
        print!("{:>3} {:<14}", idx + 1, e.tier);
        if has_tags {
            print!(" {:<26}", e.tag.as_deref().unwrap_or("-"));
        }
        println!(
            " {:<18} {:<8} {:<6} {:>3}v {:>4.0}% {:<22} {:<7} {}",
            s.uplink.id(),
            stream,
            s.load.label(),
            v,
            util,
            s.viewers.id(),
            s.churn.id(),
            s.fault.id(),
        );
    }

    print_pruning_summary(res);
}

fn print_pruning_summary(res: &ExplosionResult) {
    if res.pruned_by_reason.is_empty() {
        return;
    }
    println!(
        "\nPruned unrealistic combinations ({}):",
        res.pruned_total()
    );
    let mut items: Vec<(&&str, &usize)> = res.pruned_by_reason.iter().collect();
    items.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
    for (reason, count) in items {
        println!("  {count:>7}  {reason}");
    }
}

fn parse_list<T, FAll, FDef, FParse>(
    arg: Option<&str>,
    default_all: bool,
    all_fn: FAll,
    default_fn: FDef,
    parse_fn: FParse,
) -> Vec<T>
where
    FAll: FnOnce() -> Vec<T>,
    FDef: FnOnce() -> Vec<T>,
    FParse: Fn(&str) -> Result<T, String>,
{
    match arg {
        Some(raw) if raw.eq_ignore_ascii_case("all") => all_fn(),
        Some(raw) => {
            let mut out = Vec::new();
            for token in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                match parse_fn(token) {
                    Ok(v) => out.push(v),
                    Err(e) => {
                        eprintln!("{e}");
                        std::process::exit(1);
                    }
                }
            }
            if out.is_empty() { default_fn() } else { out }
        }
        None if default_all => all_fn(),
        None => default_fn(),
    }
}

fn parse_fps(raw: &str) -> Result<u32, String> {
    let cleaned = raw.trim().to_ascii_lowercase();
    let cleaned = cleaned.trim_end_matches("fps");
    match cleaned.parse::<u32>() {
        Ok(v) if (15..=240).contains(&v) => Ok(v),
        _ => Err(format!(
            "Invalid fps '{raw}'. Expected integer 15..=240 (e.g. 30, 60)."
        )),
    }
}

fn run_parallel(
    entries: &[SuiteEntry],
    duration: Duration,
    start_seed: u64,
    num_seeds: u64,
    max_viewers: usize,
    jobs: usize,
) -> Vec<ScenarioReport> {
    let n_scenarios = entries.len();
    let total = n_scenarios * num_seeds as usize;
    let run_one = |idx: usize| -> ScenarioReport {
        let s_off = (idx / n_scenarios) as u64;
        let sc_idx = idx % n_scenarios;
        let seed = start_seed.wrapping_add(s_off);
        let cfg = entries[sc_idx].spec.build(duration, seed, max_viewers);
        run_scenario(&cfg, seed)
    };

    if jobs <= 1 || total <= 1 {
        return (0..total).map(run_one).collect();
    }

    let next_idx = AtomicUsize::new(0);
    let mut slots: Vec<Option<ScenarioReport>> = vec![None; total];
    let slots_mutex = std::sync::Mutex::new(&mut slots);

    std::thread::scope(|s| {
        for _ in 0..jobs {
            s.spawn(|| {
                loop {
                    let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                    if idx >= total {
                        break;
                    }
                    let report = run_one(idx);
                    slots_mutex.lock().unwrap()[idx] = Some(report);
                }
            });
        }
    });

    slots.into_iter().map(Option::unwrap).collect()
}

fn print_multi_seed_summary(
    entries: &[SuiteEntry],
    reports: &[ScenarioReport],
    start_seed: u64,
    num_seeds: u64,
    duration: Duration,
) {
    let n_scenarios = entries.len();
    println!(
        "{:<26} {:<16} {:>7} {:>7} {:>7} {:>7} {:>8} ALERTS SEEN",
        "SCENARIO", "UPLINK", "PASS", "WARN", "FAIL", "WORST%", "MAXFRZ"
    );
    println!("{}", "-".repeat(120));

    let mut repros: Vec<(String, u64, String, String)> = Vec::new();
    for sc_idx in 0..n_scenarios {
        let tag = entries[sc_idx]
            .tag
            .clone()
            .unwrap_or_else(|| reports[sc_idx].name.clone());
        let uplink = reports[sc_idx].axes.uplink.clone();
        let mut ok = 0u64;
        let mut warn = 0u64;
        let mut fail = 0u64;
        let mut worst_decode = 100.0f64;
        let mut max_freeze = 0u64;
        let mut alert_counts: BTreeMap<&str, u64> = BTreeMap::new();

        for s_off in 0..num_seeds {
            let idx = s_off as usize * n_scenarios + sc_idx;
            let r = &reports[idx];
            let seed = start_seed.wrapping_add(s_off);
            worst_decode = worst_decode.min(r.overall.decodable_frame_pct);
            max_freeze = max_freeze.max(r.overall.max_freeze_ms);
            for a in &r.alerts {
                *alert_counts.entry(a.code).or_insert(0) += 1;
            }
            if r.has_fail() {
                fail += 1;
                if repros.len() < 25 {
                    let codes = r
                        .alerts
                        .iter()
                        .map(|a| a.code)
                        .collect::<Vec<_>>()
                        .join(",");
                    let cmd = format!(
                        "tiwi-sim --uplink {} --bitrate {} --fps {} --load {} --viewers {} --churn {} --fault {} --duration {} --seed {}",
                        r.axes.uplink,
                        r.axes.bitrate,
                        r.axes.fps,
                        r.axes.load,
                        r.axes.viewers,
                        r.axes.churn,
                        r.axes.fault,
                        duration.as_secs(),
                        seed,
                    );
                    repros.push((tag.clone(), seed, codes, cmd));
                }
            } else if r.has_warn() {
                warn += 1;
            } else {
                ok += 1;
            }
        }

        let alerts_str = if alert_counts.is_empty() {
            "OK".to_string()
        } else {
            alert_counts
                .iter()
                .map(|(k, c)| format!("{k}({c}/{num_seeds})"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        println!(
            "{:<26} {:<16} {:>7} {:>7} {:>7} {:>6.1}% {:>6}ms {}",
            tag, uplink, ok, warn, fail, worst_decode, max_freeze, alerts_str
        );
    }

    if !repros.is_empty() {
        println!(
            "\nDeterministic failure reproducers (first {}):",
            repros.len()
        );
        for (tag, seed, codes, cmd) in repros {
            println!("  [{tag} seed={seed}] {codes}\n    {cmd}");
        }
    }
}

fn axis_value(r: &ScenarioReport, axis: &str) -> String {
    match axis {
        "uplink" => r.axes.uplink.clone(),
        "bitrate" => r.axes.bitrate.clone(),
        "fps" => format!("{}fps", r.axes.fps),
        "load" => r.axes.load.clone(),
        "viewers" => r.axes.viewers.clone(),
        "churn" => r.axes.churn.clone(),
        "fault" => r.axes.fault.clone(),
        _ => String::new(),
    }
}

fn format_p50_p95(p50: Option<u64>, p95: Option<u64>, suffix: &str) -> String {
    match (p50, p95) {
        (Some(a), Some(b)) => format!("{a}/{b}{suffix}"),
        _ => "-".to_string(),
    }
}

fn print_2d_matrix(
    row_axis: &str,
    row_vals: &[String],
    col_axis: &str,
    col_vals: &[String],
    reports: &[ScenarioReport],
) {
    let header_left = format!("{row_axis} \\ {col_axis}");
    let row_w = row_vals
        .iter()
        .map(String::len)
        .max()
        .unwrap_or(10)
        .max(header_left.len())
        + 2;
    let col_w = col_vals.iter().map(String::len).max().unwrap_or(8).max(9) + 2;

    print!("{:<width$}", header_left, width = row_w);
    for col in col_vals {
        print!(" {:>width$}", col, width = col_w);
    }
    println!();
    println!("{}", "-".repeat(row_w + col_vals.len() * (col_w + 1)));

    let mut alert_notes: Vec<String> = Vec::new();
    for row in row_vals {
        print!("{:<width$}", row, width = row_w);
        for col in col_vals {
            let cell = reports
                .iter()
                .find(|r| axis_value(r, row_axis) == *row && axis_value(r, col_axis) == *col);
            if let Some(r) = cell {
                let marker = if r.has_fail() {
                    "X"
                } else if r.has_warn() {
                    "!"
                } else {
                    ""
                };
                let text = format!("{:.1}%{}", r.overall.frame_delivery_pct, marker);
                print!(" {:>width$}", text, width = col_w);
                if !r.alerts.is_empty() {
                    let codes: Vec<&str> = r.alerts.iter().map(|a| a.code).collect();
                    alert_notes.push(format!(
                        "  {row} x {col} ({}v): {}",
                        r.overall.viewers_total,
                        codes.join(", ")
                    ));
                }
            } else {
                print!(" {:>width$}", "-", width = col_w);
            }
        }
        println!();
    }

    println!(
        "\nLegend: <pct>% = frame delivery | '!' = warning alert | 'X' = fail alert | '-' = pruned"
    );
    if !alert_notes.is_empty() {
        println!("\nAlerts ({}):", alert_notes.len());
        for note in alert_notes.iter().take(25) {
            println!("{note}");
        }
        if alert_notes.len() > 25 {
            println!("  ... and {} more", alert_notes.len() - 25);
        }
    }
}

fn print_table(reports: &[ScenarioReport], varying: &[(&str, Vec<String>)], tags: &[Option<&str>]) {
    let has_tags = tags.iter().any(Option::is_some);
    let show_axes: Vec<&str> = if varying.is_empty() {
        vec!["uplink", "bitrate", "load", "viewers", "churn", "fault"]
    } else {
        varying.iter().map(|(name, _)| *name).collect()
    };

    if has_tags {
        print!(
            "{:<26} {:<18} {:<8} {:<20} ",
            "SCENARIO", "UPLINK", "STREAM", "VIEWERS"
        );
    } else {
        for &ax in &show_axes {
            print!("{:<16} ", ax.to_uppercase());
        }
    }
    println!(
        "{:>5} {:>7} {:>7} {:>11} {:>11} {:>6} {:>7} {:>11} ALERTS",
        "VIEW", "FRAMES", "DECODE", "RTT p50/95", "E2E p50/95", "TTFF95", "FREEZE", "DROPS(Q/L)",
    );
    println!(
        "{}",
        "-".repeat(if has_tags {
            163
        } else {
            show_axes.len() * 17 + 85
        })
    );

    for (idx, r) in reports.iter().enumerate() {
        if has_tags {
            let stream = format!("{}@{}", r.axes.bitrate, r.axes.fps);
            print!(
                "{:<26} {:<18} {:<8} {:<20} ",
                tags[idx].unwrap_or("-"),
                r.axes.uplink,
                stream,
                r.axes.viewers,
            );
        } else {
            for &ax in &show_axes {
                print!("{:<16} ", axis_value(r, ax));
            }
        }
        let om = &r.overall;
        let rtt = format_p50_p95(om.rtt_p50_ms, om.rtt_p95_ms, "ms");
        let e2e = format_p50_p95(om.e2e_p50_ms, om.e2e_p95_ms, "ms");
        let ttff = om
            .ttff_p95_ms
            .map(|ms| format!("{ms}ms"))
            .unwrap_or_else(|| "-".to_string());
        let drops = format!("{}/{}", r.host_uplink_drops_queue, r.host_uplink_drops_loss);
        let alerts = if r.alerts.is_empty() {
            "OK".to_string()
        } else {
            r.alerts
                .iter()
                .map(|a| a.code)
                .collect::<Vec<_>>()
                .join(",")
        };
        println!(
            "{:>5} {:>6.1}% {:>6.1}% {:>11} {:>11} {:>6} {:>5}ms {:>11} {}",
            format!("{}/{}", om.viewers_survived, om.viewers_total),
            om.frame_delivery_pct,
            om.decodable_frame_pct,
            rtt,
            e2e,
            ttff,
            om.max_freeze_ms,
            drops,
            alerts,
        );
    }
}

fn print_trace(tag: Option<&str>, r: &ScenarioReport) {
    let label = tag.unwrap_or(&r.name);
    let m = &r.host_uplink;
    println!(
        "\n=== TRACE: {label} (seed={}, {}s, {}) ===",
        r.seed,
        r.sim_secs,
        r.status_label()
    );
    println!(
        "  Host LinkModel: rate={:.1}M delay={:.1}ms jitter={:.1}ms(tail={:.2}) buf={:.1}/{:.1}ms loss={:.2}%(burst={:.1}) reorder={:.2}% mtu={}",
        m.rate_mbps,
        m.base_delay_ms,
        m.jitter_ms,
        m.jitter_tail,
        m.soft_buffer_ms,
        m.max_buffer_ms,
        m.loss_rate * 100.0,
        m.loss_burst_len,
        m.reorder_prob * 100.0,
        m.mtu,
    );
    for a in &r.alerts {
        println!("  [{:?}] {}: {}", a.severity, a.code, a.detail);
    }
    println!(
        "  {:>3} {:>4} {:>7} {:>7} {:>7} {:>7} {:>9} {:>7} {:>8} {:>5} {:>4} {:>4}",
        "T",
        "VIEW",
        "TX_MBPS",
        "FRAME%",
        "DECODE%",
        "PKT%",
        "RTT50/95",
        "Q_KB",
        "DROP Q/L",
        "UDP_D",
        "PLI",
        "CONG"
    );
    for s in &r.timeline {
        let rtt = format_p50_p95(s.rtt_p50_ms, s.rtt_p95_ms, "");
        println!(
            "  {:>2}s {:>4} {:>7.1} {:>6.1}% {:>6.1}% {:>6.1}% {:>9} {:>6}K {:>8} {:>5} {:>4} {:>4}",
            s.t_secs,
            s.active_viewers,
            s.tx_mbps,
            s.frame_delivery_pct,
            s.decodable_frame_pct,
            s.pkt_delivery_pct,
            rtt,
            s.host_queue_bytes / 1024,
            format!("{}/{}", s.host_drops_queue, s.host_drops_loss),
            s.relay_udp_drops,
            s.relay_plis,
            if s.congested { "YES" } else { "-" },
        );
    }
    if !r.events.is_empty() {
        println!("  Events:");
        for e in &r.events {
            println!("    {:>6}ms [{}] {}", e.t_ms, e.kind, e.detail);
        }
    }
}

fn print_axis_catalog() {
    println!("Named suites (`tiwi-sim --suite <name>`, bare `tiwi-sim` runs `common`):\n");
    for &s in ALL_SUITES {
        let count = s.generate(24, 42).entries.len();
        println!("  {:<15} ({:>3} runs)  {}", s.id(), count, s.summary());
    }

    let isps = Uplink::all();
    println!(
        "\nGenerated realistic ISP catalog ({} profiles; up/down Mbps):\n",
        isps.len()
    );
    for &m in ALL_MEDIA {
        let matching: Vec<String> = isps
            .iter()
            .filter(|u| u.medium == m)
            .map(|u| format!("{} ({:.0}/{:.0}M)", u.id(), u.mbps, u.downlink_mbps()))
            .collect();
        println!("  {:<9} {}", m.id(), matching.join(", "));
    }

    println!(
        "\nComposable axes (combine any flags, add --realistic or --pairwise, or --dry-run):\n"
    );
    println!(
        "  --uplink   format: [<medium>][-<queue>][-<speed>]\n             media:  {}\n             queues: fifo (default), aqm/pie, policed\n",
        ALL_MEDIA
            .iter()
            .map(|m| m.id())
            .collect::<Vec<_>>()
            .join(", "),
    );
    println!(
        "  --bitrate  presets: {} (or any <N>m / <N>k)\n",
        Bitrate::all()
            .iter()
            .map(Bitrate::label)
            .collect::<Vec<_>>()
            .join(", ")
    );
    println!("  --fps      values:  30, 60 (or any 15..=240)\n");
    println!(
        "  --load     presets: {} (or %, n/d, or fixed counts like 1v, 5v)\n",
        Load::all()
            .iter()
            .map(Load::label)
            .collect::<Vec<_>>()
            .join(", ")
    );
    println!(
        "  --viewers  presets: {}\n             custom:  isp:<uplink>[@<metro|regional|intl|peering>]\n                      e.g. isp:4g-30m, isp:vdsl-20m@regional, isp:fiber-100m@peering\n",
        ViewerMix::preset_ids().join(", ")
    );
    println!(
        "  --churn    values:  {}\n",
        ALL_CHURNS
            .iter()
            .map(|c| c.id())
            .collect::<Vec<_>>()
            .join(", ")
    );
    println!(
        "  --fault    values:  {}\n",
        ALL_FAULTS
            .iter()
            .map(|f| f.id())
            .collect::<Vec<_>>()
            .join(", ")
    );
    println!("Examples:");
    println!("  tiwi-sim                                # Run default ordered common suite");
    println!(
        "  tiwi-sim --duration 30                  # Long-horizon 30s soak run (20s handshake reap, multi-handoff)"
    );
    println!(
        "  tiwi-sim --suite common --seeds 5       # Multi-seed DST hunt with deterministic reproducers"
    );
    println!("  tiwi-sim --suite common --dry-run       # Inspect default suite without running");
    println!("  tiwi-sim --suite pairwise               # Constrained 2-way covering array");
    println!("  tiwi-sim --uplink all --bitrate all --realistic");
    println!(
        "  tiwi-sim --uplink fiber-100m,cable-50m --viewers mixed,global,peering,isp:4g-30m@intl"
    );
}
