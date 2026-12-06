use super::*;

struct Scenario {
    world: World,
    duration: Duration,
    faults_end_secs: u64,
    healthy_stays: bool,
    clean_window_end_secs: Option<u64>,
    expect_pli: bool,
}

/// Builds a randomized DST scenario scaled to `duration` for a given seed.
///
/// Schedules a duration-scaled mix of network conditions and viewer events (clean baseline
/// windows, oversubscribed shapers, bufferbloat, AQM, strict policers, 1280 MTU, burst
/// loss/reordering, host blackouts with PLI, `WouldBlock` bursts, encoder stalls, viewer churn,
/// mid-handshake disconnects, unresponsive handshakes, NAT port rebinds, and viewer read stalls).
/// All host faults clear at `faults_end_secs` and a fresh `"recovery"` viewer joins 1s later.
fn build_scenario(duration: Duration, seed: u64) -> Scenario {
    let mut rng = StdRng::seed_from_u64(derive_seed(seed, "scenario"));
    let total_secs = duration.as_secs().max(26);
    let duration = Duration::from_secs(total_secs);
    let faults_end_secs = total_secs - 10;
    let faults_end_ms = faults_end_secs * 1000;

    let bitrates_kbps = [4_000u32, 6_000, 8_000, 10_000, 12_000];
    let bitrate_kbps = bitrates_kbps[rng.gen_range(0..bitrates_kbps.len())];
    let bitrate_mbps = bitrate_kbps as f64 / 1000.0;
    let fps = if rng.gen_bool(0.75) { 60 } else { 30 };
    let pli_enabled = rng.gen_bool(0.5);

    let mut source = Source::cbr(bitrate_kbps, fps)
        .keyframe_mult(rng.gen_range(5.0..=12.0))
        .frame_jitter_ms(rng.gen_range(2.0..=10.0))
        .stall_every(
            Duration::from_secs(rng.gen_range(3..=6)),
            Duration::from_millis(rng.gen_range(150..=400)),
        )
        .stall_stop_at(Duration::from_secs(faults_end_secs));
    if pli_enabled {
        source = source.pli_cooldown(Duration::from_secs(1));
    }

    // Drain all pre-recovery viewers to 0 on ~35% of seeds to exercise empty-shard reset;
    // otherwise keep `"healthy"` connected through the entire simulation and recovery.
    let drain_all_viewers = rng.gen_bool(0.35);
    let healthy_stays = !drain_all_viewers;

    let initial_viewers = rng.gen_range(3usize..=6);
    let churn_viewers = ((faults_end_secs / 12) as usize).clamp(2, 60);
    let total_viewers = 1 + initial_viewers + churn_viewers;
    let mut viewers: Vec<ViewerSpec> = Vec::with_capacity(total_viewers);
    let mut viewer_lifetimes: Vec<(String, u64, u64)> = Vec::with_capacity(total_viewers);

    let mut healthy_downlink = Link::new().delay_uniform(10.0, 2.0);
    if rng.gen_bool(0.4) {
        healthy_downlink = healthy_downlink.mtu(1280);
    }
    let mut healthy_spec = ViewerSpec::new("healthy")
        .join_at(Duration::ZERO)
        .downlink(healthy_downlink)
        .uplink(Link::new().delay_uniform(10.0, 2.0));
    let healthy_leave_ms = if drain_all_viewers {
        let leave_ms = rng.gen_range(3_000..=(faults_end_ms - 1_000));
        healthy_spec = healthy_spec.leave_at(Duration::from_millis(leave_ms));
        leave_ms
    } else {
        total_secs * 1000
    };
    viewers.push(healthy_spec);
    viewer_lifetimes.push(("healthy".into(), 0, healthy_leave_ms));

    for i in 0..(initial_viewers + churn_viewers) {
        let id = format!("v{i}");
        let join_ms = if i < initial_viewers {
            if rng.gen_bool(0.6) {
                0
            } else {
                rng.gen_range(0..=2_000)
            }
        } else {
            let max_join_ms = (faults_end_secs.saturating_sub(3) * 1000).max(3_001);
            rng.gen_range(3_000..=max_join_ms)
        };
        let is_degraded = rng.gen_bool(0.45);
        let mut downlink = Link::new()
            .delay_uniform(rng.gen_range(5.0..=60.0), rng.gen_range(1.0..=15.0))
            .reorder(rng.gen_range(0.0..=0.03));
        let uplink = Link::new()
            .delay_uniform(rng.gen_range(5.0..=60.0), rng.gen_range(1.0..=15.0))
            .burst_loss(rng.gen_range(0.0..=0.10), 2.5);
        if is_degraded {
            downlink = downlink
                .shaper(bitrate_mbps * rng.gen_range(0.3..=0.75), 180.0)
                .burst_loss(rng.gen_range(0.02..=0.08), 4.0);
        } else {
            downlink = downlink.burst_loss(rng.gen_range(0.0..=0.02), 2.5);
        }
        if rng.gen_bool(0.4) {
            downlink = downlink.mtu(1280);
        }

        let mut spec = ViewerSpec::new(id.clone())
            .join_at(Duration::from_millis(join_ms))
            .downlink(downlink)
            .uplink(uplink);

        let max_leave_ms = faults_end_ms - 500;
        let leave_ms = if rng.gen_bool(0.20) {
            // Mid-handshake or immediate disconnect.
            let leave_ms = (join_ms + rng.gen_range(50..=450)).min(max_leave_ms);
            spec = spec.leave_at(Duration::from_millis(leave_ms));
            leave_ms
        } else if drain_all_viewers || rng.gen_bool(0.80) {
            let leave_min = (join_ms + 8_000).min(max_leave_ms);
            let leave_max = (join_ms + 55_000).min(max_leave_ms);
            let leave_ms = if leave_min >= leave_max {
                leave_max
            } else {
                rng.gen_range(leave_min..=leave_max)
            };
            spec = spec.leave_at(Duration::from_millis(leave_ms));
            leave_ms
        } else {
            total_secs * 1000
        };
        viewer_lifetimes.push((id, join_ms, leave_ms));
        viewers.push(spec);
    }

    // Compute peak concurrent viewers so the clean/recovery uplink has enough headroom while
    // the faulted uplink can deliberately oversubscribe.
    let mut concurrency_events: Vec<(u64, i32)> =
        Vec::with_capacity(viewer_lifetimes.len() * 2 + 2);
    for &(_, join_ms, leave_ms) in &viewer_lifetimes {
        concurrency_events.push((join_ms, 1));
        concurrency_events.push((leave_ms, -1));
    }
    concurrency_events.push(((faults_end_secs + 1) * 1000, 1));
    concurrency_events.sort_unstable();
    let (mut concurrent, mut peak_concurrent) = (0i32, 1usize);
    for (_, delta) in concurrency_events {
        concurrent += delta;
        peak_concurrent = peak_concurrent.max(concurrent.max(1) as usize);
    }

    let demand_mbps = bitrate_mbps * peak_concurrent.min(8) as f64;
    let clean_uplink = Link::new()
        .shaper(
            (bitrate_mbps * peak_concurrent as f64 * 2.5).max(160.0),
            60.0,
        )
        .delay(5.0);
    let clean_downlink = Link::new().delay(5.0);

    // Randomize whether the run opens with a clean baseline window or starts directly on a
    // constrained/lossy host uplink.
    let start_clean = rng.gen_bool(0.30);
    let (host_uplink, host_downlink, base_uplink) = if start_clean {
        (
            clean_uplink.clone(),
            clean_downlink.clone(),
            clean_uplink.clone(),
        )
    } else {
        let base_mbps = if rng.gen_bool(0.65) {
            (demand_mbps * rng.gen_range(0.35..=0.95)).max(4.0)
        } else {
            (demand_mbps * rng.gen_range(1.0..=1.6)).max(16.0)
        };
        let mut uplink = match rng.gen_range(0..4) {
            0 => Link::new().shaper(base_mbps, rng.gen_range(40.0..=120.0)),
            1 => Link::new().shaper(base_mbps, rng.gen_range(250.0..=550.0)), // bufferbloat
            2 => {
                let max_queue_ms = rng.gen_range(60.0..=200.0);
                Link::new().aqm(base_mbps, max_queue_ms * 0.35, max_queue_ms)
            }
            _ => Link::new().policer(base_mbps, rng.gen_range(32..=128) * 1024),
        };
        if rng.gen_bool(0.5) {
            uplink = uplink.mtu(1280);
        }
        uplink = uplink
            .delay_lognormal(
                rng.gen_range(4.0..=20.0),
                rng.gen_range(2.0..=12.0),
                rng.gen_range(0.4..=1.1),
            )
            .burst_loss(rng.gen_range(0.0..=0.05), rng.gen_range(1.5..=5.0))
            .reorder(rng.gen_range(0.0..=0.03));

        // Heavy RTCP / return-path loss stresses NACK/RR/ICE keepalive paths.
        let downlink = Link::new()
            .delay_uniform(rng.gen_range(4.0..=25.0), rng.gen_range(2.0..=12.0))
            .burst_loss(rng.gen_range(0.0..=0.12), rng.gen_range(1.5..=4.0))
            .reorder(rng.gen_range(0.0..=0.03));
        (uplink.clone(), downlink, uplink)
    };
    let base_rate = base_uplink.rate;

    let mut world = World::new(duration, seed)
        .source(source)
        .host_uplink(host_uplink)
        .host_downlink(host_downlink);

    for spec in viewers {
        world = world.add_viewer(spec);
    }

    // Unresponsive handshakes joining at least 25s before `total_secs` so reaping is guaranteed.
    let dead_handshakes = ((faults_end_secs / 45) as usize).clamp(1, 12);
    let max_dead_join_ms = (total_secs - 25) * 1000;
    for i in 0..dead_handshakes {
        let join_ms = rng.gen_range(0..=max_dead_join_ms);
        world = world.add_viewer(
            ViewerSpec::new(format!("dead{i}"))
                .join_at(Duration::from_millis(join_ms))
                .blackholed_handshake(),
        );
    }

    let (clean_window_end_secs, fault_start_ms) = if start_clean {
        let end_secs = rng.gen_range(6..=8).min(faults_end_secs - 6);
        (healthy_stays.then_some(end_secs), end_secs * 1000)
    } else {
        (None, 1_000)
    };
    let mut expect_pli = false;

    // Scale random fault events proportionally to `faults_end_secs`.
    let min_faults = ((faults_end_secs / 6) as usize).max(3);
    let max_faults = ((faults_end_secs / 3) as usize).max(6);
    for _ in 0..rng.gen_range(min_faults..=max_faults) {
        let start_ms = rng.gen_range(fault_start_ms..=(faults_end_ms - 2_000));
        let end_ms = (start_ms + rng.gen_range(1_200..=3_500)).min(faults_end_ms - 200);
        let start = Duration::from_millis(start_ms);
        let end = Duration::from_millis(end_ms);
        match rng.gen_range(0..7) {
            0 => {
                let prob = rng.gen_range(0.15..=0.55);
                world = world
                    .at(start, Action::SetHostWouldBlock(prob))
                    .at(end, Action::SetHostWouldBlock(0.0));
            }
            1 => {
                world = world
                    .at(start, Action::SetHostBlackout(true))
                    .at(end, Action::SetHostBlackout(false));
                if pli_enabled && healthy_stays && start_ms >= 2_500 && end_ms - start_ms >= 1_500 {
                    expect_pli = true;
                }
            }
            2 => {
                let dip_mbps = rng.gen_range(2.0..=6.0);
                world = world
                    .at(
                        start,
                        Action::SetHostUplinkRate(RateLimit::shaper(dip_mbps, 80.0)),
                    )
                    .at(end, Action::SetHostUplinkRate(base_rate));
            }
            3 => {
                let mut reshaped = match rng.gen_range(0..3) {
                    0 => Link::new().shaper(rng.gen_range(4.0..=14.0), 500.0),
                    1 => Link::new().aqm(rng.gen_range(4.0..=14.0), 60.0, 180.0),
                    _ => Link::new()
                        .policer(rng.gen_range(8.0..=24.0), rng.gen_range(32..=128) * 1024),
                };
                if rng.gen_bool(0.5) {
                    reshaped = reshaped.mtu(1280);
                }
                world = world
                    .at(
                        start,
                        Action::SetHostUplink(
                            reshaped
                                .delay_lognormal(15.0, 10.0, 0.9)
                                .burst_loss(0.04, 3.0),
                        ),
                    )
                    .at(end, Action::SetHostUplink(base_uplink.clone()));
            }
            4 => {
                world = world
                    .at(
                        start,
                        Action::SetHostUplinkLoss(Loss::Burst {
                            rate: rng.gen_range(0.05..=0.22),
                            mean_len: rng.gen_range(2.5..=6.0),
                        }),
                    )
                    .at(end, Action::SetHostUplinkLoss(base_uplink.loss));
            }
            5 => {
                let active: Vec<_> = viewer_lifetimes
                    .iter()
                    .filter(|(_, join_ms, leave_ms)| {
                        *join_ms <= start_ms && *leave_ms > start_ms + 500
                    })
                    .collect();
                if !active.is_empty() {
                    let target = active[rng.gen_range(0..active.len())];
                    let at = if target.0 != "healthy" && rng.gen_bool(0.35) {
                        Duration::from_millis(target.1 + rng.gen_range(10..=80))
                    } else {
                        start
                    };
                    let new_port = rng.gen_range(45_000..=59_000);
                    world = world.at(
                        at,
                        Action::RebindViewer {
                            id: target.0.clone(),
                            new_port,
                        },
                    );
                }
            }
            _ => {
                let active: Vec<_> = viewer_lifetimes
                    .iter()
                    .filter(|(_, join_ms, leave_ms)| *join_ms <= start_ms && *leave_ms > end_ms)
                    .collect();
                if !active.is_empty() {
                    let target = active[rng.gen_range(0..active.len())];
                    world = world
                        .at(
                            start,
                            Action::StallViewerRead {
                                id: target.0.clone(),
                                stalled: true,
                            },
                        )
                        .at(
                            end,
                            Action::StallViewerRead {
                                id: target.0.clone(),
                                stalled: false,
                            },
                        );
                }
            }
        }
    }

    // Clear all host faults at `faults_end_secs` and spawn a fresh `"recovery"` viewer.
    let clear_at = Duration::from_secs(faults_end_secs);
    world = world
        .at(clear_at, Action::SetHostWouldBlock(0.0))
        .at(clear_at, Action::SetHostBlackout(false))
        .at(clear_at, Action::SetHostUplink(clean_uplink))
        .at(clear_at, Action::SetHostDownlink(clean_downlink))
        .add_viewer(
            ViewerSpec::new("recovery")
                .join_at(Duration::from_secs(faults_end_secs + 1))
                .downlink(Link::new().delay(10.0))
                .uplink(Link::new().delay(10.0)),
        );

    Scenario {
        world,
        duration,
        faults_end_secs,
        healthy_stays,
        clean_window_end_secs,
        expect_pli,
    }
}

pub fn run_seed(
    seed: u64,
    duration: Duration,
    sim_secs_done: &std::sync::atomic::AtomicU64,
) -> Result<(), String> {
    let scenario = build_scenario(duration, seed);
    let duration = scenario.duration;
    let faults_end_secs = scenario.faults_end_secs;
    let healthy_stays = scenario.healthy_stays;
    let clean_window_end_secs = scenario.clean_window_end_secs;
    let expect_pli = scenario.expect_pli;

    let replay_cmd = format!(
        "cargo dst --seed {seed} --seeds 1 --duration {}",
        duration.as_secs()
    );

    let report = match scenario.world.run_checked(|live| {
        sim_secs_done.fetch_add(1, AtomicOrdering::Relaxed);
        if !live.cleanup_ok {
            return Err(format!(
                "t={}s: cleanup_ok=false (viewer/counter/addr leak)",
                live.t_secs
            ));
        }
        if live.unreaped_dead_handshakes != 0 {
            return Err(format!(
                "t={}s: unreaped_dead_handshakes={}",
                live.t_secs, live.unreaped_dead_handshakes
            ));
        }
        if live.mtu_drops != 0 {
            return Err(format!("t={}s: mtu_drops={}", live.t_secs, live.mtu_drops));
        }
        if healthy_stays && live.t_secs >= 3 && !live.viewer_alive("healthy") {
            return Err(format!("t={}s: healthy viewer dropped", live.t_secs));
        }
        if live.t_secs >= faults_end_secs + 3 && !live.viewer_alive("recovery") {
            return Err(format!("t={}s: recovery viewer dropped", live.t_secs));
        }
        if let Some(end_secs) = clean_window_end_secs
            && live.t_secs == end_secs
            && let Some(window) = live.viewer_window("healthy", 3, end_secs)
        {
            if window.decodable_frame_pct < 95.0 {
                return Err(format!(
                    "t={}s: healthy baseline window (3..{end_secs}s) decodable={:.1}% < 95.0%",
                    live.t_secs, window.decodable_frame_pct
                ));
            }
            if !window.e2e_p95_ms.is_some_and(|ms| ms < 450) {
                return Err(format!(
                    "t={}s: healthy baseline window (3..{end_secs}s) e2e_p95={:?}ms >= 450ms",
                    live.t_secs, window.e2e_p95_ms
                ));
            }
        }
        Ok(())
    }) {
        Ok(report) => report,
        Err((err, report)) => {
            return Err(format!(
                "seed={seed} failed [{err}]\nReplay: {replay_cmd}\n{}",
                report.summary()
            ));
        }
    };

    let recovery = report.viewer("recovery");
    let recovery_check_start = Duration::from_secs(faults_end_secs + 5);
    let recovery_window = recovery.window(recovery_check_start, duration);

    let mut errs = Vec::new();
    if !(recovery.connected && recovery.survived) {
        errs.push(format!(
            "recovery viewer dropped (conn={}, surv={})",
            recovery.connected, recovery.survived
        ));
    }
    if recovery_window.decodable_frame_pct < 80.0 {
        errs.push(format!(
            "recovery window decodable={:.1}% < 80.0%",
            recovery_window.decodable_frame_pct
        ));
    }
    if recovery.audio_delivery_pct < 80.0 {
        errs.push(format!(
            "recovery audio={:.1}% < 80.0%",
            recovery.audio_delivery_pct
        ));
    }
    if healthy_stays {
        let healthy = report.viewer("healthy");
        if !(healthy.connected && healthy.survived) {
            errs.push(format!(
                "healthy viewer dropped (conn={}, surv={})",
                healthy.connected, healthy.survived
            ));
        }
        let healthy_recovery = healthy.window(recovery_check_start, duration);
        if healthy_recovery.decodable_frame_pct < 80.0 {
            errs.push(format!(
                "healthy recovery window decodable={:.1}% < 80.0%",
                healthy_recovery.decodable_frame_pct
            ));
        }
    }
    if expect_pli && report.relay_plis == 0 {
        errs.push("expected relay_plis > 0 after blackout with PLI enabled".to_string());
    }
    if errs.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "seed={seed} failed [{}]\nReplay: {replay_cmd}\n{}",
            errs.join("; "),
            report.summary()
        ))
    }
}
