//! Swarm-testing simulation generator and composable stochastic sub-generators.

mod config;
pub mod faults;
pub mod links;
pub mod recovery;
pub mod viewers;

pub use faults::{
    BitrateWalk, DownlinkBursts, MediaToggles, NatRebinds, SocketErrorFaults, StreamRestarts,
    UplinkFaults, ViewerLinkFaults, ViewerStalls, WouldBlockFaults,
};
pub use links::{
    Environment, INTERNET_BITRATES_KBPS, LAN_BITRATES_KBPS, sample_host_downlink,
    sample_host_uplink, sample_non_playing_media, sample_viewer_links,
};
pub use recovery::RecoveryProbe;
pub use viewers::{DeadHandshakes, ViewerChurn};

use std::time::Duration;

use rand::rngs::StdRng;

use crate::engine::Link;
use crate::harness::Simulation;
use crate::random::{Chance, Range, Seed, UsizeRange};

use config::{EnvConfig, SourceConfig, sample_env_cfg, sample_source_cfg};
use links::sample_viewer_spec;

const RECOVERY_TAIL_SECS: u64 = 15;
const MIN_HEAL_RUN_SECS: u64 = 22;

/// Generates an unconstrained, deterministic swarm-testing [`Simulation`] for `seed` and `duration`.
pub fn generate(seed: Seed, duration: Duration) -> Simulation {
    let total_secs = duration.as_secs().max(1);
    let total_duration = Duration::from_secs(total_secs);

    let heal_tail = total_secs >= MIN_HEAL_RUN_SECS;
    let chaos_end = if heal_tail {
        Duration::from_secs(total_secs - RECOVERY_TAIL_SECS)
    } else {
        total_duration
    };

    let mut env_rng = seed.stream("gen_env");
    let env = Environment::sample(&mut env_rng);

    let mut source_rng = seed.stream("gen_source");
    let stall_stop_at = heal_tail.then(|| chaos_end.saturating_sub(Duration::from_secs(2)));
    let src_cfg = sample_source_cfg(&mut source_rng, env, total_secs, stall_stop_at);

    let env_cfg = sample_env_cfg(&mut env_rng, env, src_cfg.bitrate_mbps);

    let mut sim = Simulation::with_topology(
        seed,
        total_duration,
        src_cfg.encoder.clone(),
        env_cfg.shard_count,
        env_cfg.dual_stack,
    );
    sim.phase_at(Duration::ZERO, "chaos");
    setup_host(&mut sim, &env_cfg);

    let churn_enabled = install_viewers(
        seed,
        &mut sim,
        &env_cfg,
        src_cfg.bitrate_mbps,
        chaos_end,
        total_duration,
    );
    let active_faults = install_faults(seed, &mut sim, &src_cfg, &env_cfg, chaos_end, total_secs);

    if heal_tail {
        let delay = if env.is_lan() { 1.0 } else { 5.0 };
        let eval_offset_s = if src_cfg.pli_enabled {
            5
        } else {
            src_cfg.gop_secs + 2
        };
        let max_ttff_ms = if src_cfg.pli_enabled {
            3_000
        } else {
            (src_cfg.gop_secs + 3) * 1_000
        };
        RecoveryProbe::new(chaos_end, total_duration)
            .clean_links(Link::new().delay(delay), Link::new().delay(delay))
            .restore_bitrate(src_cfg.base_kbps)
            .eval_offset_s(eval_offset_s)
            .max_ttff_ms(Some(max_ttff_ms))
            .install(&mut sim);
    }

    let detail = format_detail(&src_cfg, &env_cfg, heal_tail, churn_enabled, &active_faults);
    sim.with_meta(env.as_str(), detail);
    sim
}

fn setup_host(sim: &mut Simulation, env_cfg: &EnvConfig) {
    let up = env_cfg.nominal_up.clone();
    let down = env_cfg.nominal_down.clone();
    let max_peers = env_cfg.max_peers;
    let max_uplink_mbps = env_cfg.max_uplink_mbps;
    sim.at(Duration::ZERO, move |w| {
        w.set_host_uplink(up);
        w.set_host_downlink(down);
        w.set_relay_admission(max_peers, max_uplink_mbps);
    });
}

fn install_viewers(
    seed: Seed,
    sim: &mut Simulation,
    env_cfg: &EnvConfig,
    bitrate_mbps: f64,
    chaos_end: Duration,
    total_duration: Duration,
) -> bool {
    let mut rng = seed.stream("gen_viewers");
    let churn_enabled = Chance::new(0.75).hit(&mut rng);
    if churn_enabled {
        ViewerChurn::default()
            .env(env_cfg.env)
            .bitrate_mbps(bitrate_mbps)
            .constrained_prob(env_cfg.constrained_prob)
            .rtcp_loss_scale(env_cfg.rtcp_loss_scale)
            .initial_bg_prob(env_cfg.initial_bg_prob)
            .drain_all(Chance::new(0.25).hit(&mut rng))
            .start_at(Duration::from_secs(2).min(chaos_end))
            .steady_mean_s(Range::new(2.0, 22.0).sample(&mut rng))
            .burst_prob(Range::new(0.10, 0.60).sample(&mut rng))
            .uptime_median_s(Range::new(4.0, 45.0).sample(&mut rng))
            .until(chaos_end)
            .install(sim.engine());
    } else {
        spawn_static_cohort(&mut rng, sim, env_cfg, bitrate_mbps);
    }

    if total_duration >= Duration::from_secs(26) && Chance::new(0.60).hit(&mut rng) {
        let dead_until = total_duration.saturating_sub(Duration::from_secs(25));
        DeadHandshakes::default()
            .mean_interval_s(Range::new(5.0, 25.0).sample(&mut rng))
            .until(dead_until)
            .install(sim.engine());
    }
    churn_enabled
}

fn spawn_static_cohort(
    rng: &mut StdRng,
    sim: &mut Simulation,
    env_cfg: &EnvConfig,
    bitrate_mbps: f64,
) {
    let count = UsizeRange::new(1, 6).sample(rng);
    let stagger = Chance::new(0.50).hit(rng);
    for idx in 0..count {
        let spec = sample_viewer_spec(
            rng,
            idx,
            env_cfg.env,
            bitrate_mbps,
            env_cfg.constrained_prob,
            env_cfg.rtcp_loss_scale,
            env_cfg.initial_bg_prob,
        );
        let delay = if stagger {
            Duration::from_millis(UsizeRange::new(0, 500).sample(rng) as u64)
        } else {
            Duration::ZERO
        };
        sim.at(delay, move |w| w.spawn_viewer(spec));
    }
}

fn install_faults(
    seed: Seed,
    sim: &mut Simulation,
    src_cfg: &SourceConfig,
    env_cfg: &EnvConfig,
    chaos_end: Duration,
    total_secs: u64,
) -> Vec<&'static str> {
    let mut rng = seed.stream("gen_faults");
    let engine = sim.engine();
    let mut active = Vec::new();

    if Chance::new(0.65).hit(&mut rng) {
        active.push("uplink");
        let allow_blackouts = Chance::new(0.60).hit(&mut rng);
        let allow_loss = Chance::new(0.65).hit(&mut rng);
        let start_immediate = Chance::new(0.30).hit(&mut rng);
        let long_blackouts = allow_blackouts && Chance::new(0.35).hit(&mut rng);
        let (min_blk, max_blk) = if long_blackouts {
            (3.0, 18.0)
        } else {
            (0.5, 3.5)
        };
        UplinkFaults::default()
            .nominal(env_cfg.nominal_up.clone())
            .capacity_mbps(env_cfg.base_mbps, env_cfg.demand_mbps)
            .allow_blackouts(allow_blackouts)
            .allow_loss(allow_loss)
            .blackout_range_s(min_blk, max_blk)
            .start_immediate(start_immediate)
            .nominal_dwell_s(Range::new(2.0, 30.0).sample(&mut rng))
            .between(Duration::ZERO, chaos_end)
            .install(engine);
    }
    if Chance::new(0.50).hit(&mut rng) {
        active.push("bitrate");
        BitrateWalk::default()
            .bitrates_kbps(src_cfg.base_kbps, src_cfg.max_spike_kbps)
            .init_mean_s(Range::new(2.0, 20.0).sample(&mut rng))
            .between(Duration::ZERO, chaos_end)
            .install(engine);
    }
    if Chance::new(0.45).hit(&mut rng) {
        active.push("downlink");
        DownlinkBursts::default()
            .nominal(env_cfg.nominal_down.clone())
            .mean_interval_s(Range::new(5.0, 45.0).sample(&mut rng))
            .between(Duration::ZERO, chaos_end)
            .install(engine);
    }
    if Chance::new(0.45).hit(&mut rng) {
        active.push("wouldblock");
        WouldBlockFaults::default()
            .mean_interval_s(Range::new(5.0, 45.0).sample(&mut rng))
            .between(Duration::ZERO, chaos_end)
            .install(engine);
    }
    if Chance::new(0.55).hit(&mut rng) {
        active.push("nat");
        NatRebinds::default()
            .mean_interval_s(Range::new(3.0, 40.0).sample(&mut rng))
            .between(Duration::ZERO, chaos_end)
            .install(engine);
    }
    if Chance::new(0.55).hit(&mut rng) {
        active.push("stalls");
        ViewerStalls::default()
            .mean_interval_s(Range::new(4.0, 40.0).sample(&mut rng))
            .between(Duration::ZERO, chaos_end)
            .install(engine);
    }
    if Chance::new(0.60).hit(&mut rng) {
        active.push("media");
        MediaToggles::default()
            .coordinated(Chance::new(0.55).hit(&mut rng))
            .between(Duration::ZERO, chaos_end)
            .install(engine);
    }
    if Chance::new(0.40).hit(&mut rng) {
        active.push("sockerr");
        SocketErrorFaults::default()
            .mean_interval_s(Range::new(10.0, 55.0).sample(&mut rng))
            .between(Duration::ZERO, chaos_end)
            .install(engine);
    }
    if Chance::new(0.55).hit(&mut rng) {
        active.push("vlinks");
        ViewerLinkFaults::default()
            .env_and_bitrate(env_cfg.env, src_cfg.bitrate_mbps)
            .mean_interval_s(Range::new(6.0, 35.0).sample(&mut rng))
            .between(Duration::ZERO, chaos_end)
            .install(engine);
    }
    if total_secs >= 60 && Chance::new(0.30).hit(&mut rng) {
        active.push("restart");
        StreamRestarts::default()
            .mean_interval_s(Range::new(90.0, 300.0).sample(&mut rng))
            .between(Duration::from_secs(20), chaos_end)
            .install(engine);
    }
    active
}

fn format_detail(
    src_cfg: &SourceConfig,
    env_cfg: &EnvConfig,
    heal_tail: bool,
    churn_enabled: bool,
    active_faults: &[&'static str],
) -> String {
    let faults = if active_faults.is_empty() {
        "none".to_string()
    } else {
        active_faults.join(",")
    };
    format!(
        "env={} codec={:?} shards={} ds={} bitrate_kbps={} fps={} gop_s={} pli={} heal={} churn={} max_peers={} max_uplink_mbps={:.1} faults={}",
        env_cfg.env.as_str(),
        src_cfg.encoder.codec,
        env_cfg.shard_count,
        env_cfg.dual_stack,
        src_cfg.encoder.bitrate_kbps,
        src_cfg.encoder.fps,
        src_cfg.gop_secs,
        src_cfg.pli_enabled,
        heal_tail,
        churn_enabled,
        env_cfg.max_peers,
        env_cfg.max_uplink_mbps,
        faults
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::harness::RunConfig;
    use crate::log::{LogLevel, run_with_virtual_logger};
    use crate::random::Seed;

    use super::generate;

    #[test]
    fn generate_builds_for_short_and_long_durations() {
        for secs in [5, 26] {
            let sim = generate(Seed(77), Duration::from_secs(secs));
            assert_eq!(sim.seed(), Seed(77));
            assert_eq!(sim.duration(), Duration::from_secs(secs));
        }
    }

    #[test]
    fn generate_is_deterministic_for_same_seed() {
        run_with_virtual_logger(LogLevel::Off, || {
            // Use Seed(1) (blackout-free lan_eth where initial SCTP handshakes complete on
            // the first INIT) as a workaround for `sctp-proto-0.10.9`'s `Endpoint::connect`
            // calling `Instant::now()` instead of using the passed simulation timestamp.
            // On seeds whose first INIT is dropped (e.g. Seed(42)'s host blackout), `t1_init`
            // fires at `wall_spawn + 3s` and can shift timestamps by a few ms across runs.
            let r1 = generate(Seed(1), Duration::from_secs(4))
                .run(&RunConfig::default())
                .expect("seed 1 run 1 succeeds");
            let r2 = generate(Seed(1), Duration::from_secs(4))
                .run(&RunConfig::default())
                .expect("seed 1 run 2 succeeds");

            assert_eq!(r1.env, r2.env);
            assert_eq!(r1.duration, r2.duration);
            assert_eq!(r1.relay_plis, r2.relay_plis);
            assert_eq!(r1.host_uplink_drops, r2.host_uplink_drops);
            assert_eq!(r1.viewer_drops, r2.viewer_drops);
            assert_eq!(r1.viewers.len(), r2.viewers.len());

            // Per-viewer behavioral identity: frame, audio, PLI, and freeze facts must
            // match exactly, not just totals. Two in-process runs share the str0m
            // process-random HashMap order, so this guards the DST layer against
            // order-dependent iteration creeping back in.
            for (v1, v2) in r1.viewers.iter().zip(&r2.viewers) {
                assert_eq!(v1.id, v2.id);
                assert_eq!(v1.connected, v2.connected);
                assert_eq!(v1.survived, v2.survived);
                assert_eq!(v1.frames_expected, v2.frames_expected);
                assert_eq!(v1.frames_expected_active, v2.frames_expected_active);
                assert_eq!(v1.frames_decodable, v2.frames_decodable);
                assert_eq!(
                    v1.frames_decodable_contiguous,
                    v2.frames_decodable_contiguous
                );
                assert_eq!(v1.frames_blocked_awaiting_kf, v2.frames_blocked_awaiting_kf);
                assert_eq!(v1.frames_dropped_late, v2.frames_dropped_late);
                assert_eq!(v1.frames_dropped_incomplete, v2.frames_dropped_incomplete);
                assert_eq!(v1.frames_bitstream_invalid, v2.frames_bitstream_invalid);
                assert_eq!(v1.audio_pkts_rx, v2.audio_pkts_rx);
                assert_eq!(v1.plis_sent, v2.plis_sent);
                assert_eq!(v1.freeze_count, v2.freeze_count);
                assert_eq!(v1.total_freeze_ms, v2.total_freeze_ms);
            }
        });
    }
}
