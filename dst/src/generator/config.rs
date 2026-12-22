use std::time::Duration;

use rand::rngs::StdRng;
use tiwi_daemon::direct::packetize::VideoCodec;

use crate::engine::{EncoderProfile, Link};
use crate::random::{Chance, Range, UsizeRange, Weighted};

use super::links::{
    Environment, INTERNET_BITRATES_KBPS, LAN_BITRATES_KBPS, sample_host_downlink,
    sample_host_uplink,
};

pub(super) struct SourceConfig {
    pub(super) encoder: EncoderProfile,
    pub(super) base_kbps: u32,
    pub(super) max_spike_kbps: u32,
    pub(super) bitrate_mbps: f64,
    pub(super) pli_enabled: bool,
    pub(super) gop_secs: u64,
}

pub(super) struct EnvConfig {
    pub(super) env: Environment,
    pub(super) shard_count: usize,
    pub(super) dual_stack: bool,
    pub(super) constrained_prob: f64,
    pub(super) rtcp_loss_scale: f64,
    pub(super) initial_bg_prob: f64,
    pub(super) base_mbps: f64,
    pub(super) demand_mbps: f64,
    pub(super) nominal_up: Link,
    pub(super) nominal_down: Link,
    pub(super) max_peers: usize,
    pub(super) max_uplink_mbps: f64,
}

pub(super) fn sample_source_cfg(
    rng: &mut StdRng,
    env: Environment,
    total_secs: u64,
    stall_stop_at: Option<Duration>,
) -> SourceConfig {
    let pool = if env.is_lan() {
        LAN_BITRATES_KBPS
    } else {
        INTERNET_BITRATES_KBPS
    };
    let max_spike_kbps = if env.is_lan() { 50_000 } else { 30_000 };
    let base_kbps = pool[UsizeRange::new(0, pool.len() - 1).sample(rng)];
    let bitrate_mbps = base_kbps as f64 / 1_000.0;
    let fps = if env.is_lan() {
        Weighted::new(&[(30u32, 25), (60u32, 75)]).pick(rng)
    } else {
        Weighted::new(&[(15u32, 10), (24u32, 10), (30u32, 25), (60u32, 55)]).pick(rng)
    };
    let codec = Weighted::new(&[
        (VideoCodec::H264, 60),
        (VideoCodec::H265, 20),
        (VideoCodec::Av1, 20),
    ])
    .pick(rng);
    let pli_enabled = Chance::new(0.55).hit(rng);
    let gop_secs = sample_gop_secs(rng, pli_enabled, total_secs);
    let vbr_sigma = if Chance::new(0.20).hit(rng) {
        0.0
    } else {
        Range::new(0.08, 0.40).sample(rng)
    };
    let mut encoder = EncoderProfile::cbr(base_kbps, fps)
        .codec(codec)
        .gop_frames(fps.saturating_mul(gop_secs as u32))
        .keyframe_mult(Range::new(4.5, 12.0).sample(rng))
        .vbr_sigma(vbr_sigma)
        .frame_jitter(Duration::from_secs_f64(
            Range::new(1.5, 9.0).sample(rng) / 1_000.0,
        ));
    if let Some(stop_at) = stall_stop_at {
        encoder = encoder.stall_stop_at(stop_at);
    }
    if Chance::new(0.55).hit(rng) {
        let mean_s = Range::new(5.0, 45.0).sample(rng);
        let med_ms = Range::new(80.0, 350.0).sample(rng);
        encoder = encoder.stall_poisson(
            Duration::from_secs_f64(mean_s),
            Duration::from_secs_f64(med_ms / 1_000.0),
            0.60,
        );
    }
    if pli_enabled {
        let cooldown = if Chance::new(0.35).hit(rng) {
            Duration::from_millis(500)
        } else {
            Duration::from_secs(1)
        };
        let delay_frames = UsizeRange::new(0, 2).sample(rng) as u32;
        encoder = encoder
            .pli_cooldown(cooldown)
            .pli_delay_frames(delay_frames);
    }
    SourceConfig {
        encoder,
        base_kbps,
        max_spike_kbps,
        bitrate_mbps,
        pli_enabled,
        gop_secs,
    }
}

fn sample_gop_secs(rng: &mut StdRng, pli_enabled: bool, total_secs: u64) -> u64 {
    if pli_enabled {
        Weighted::new(&[(2u64, 30), (4, 25), (6, 20), (10, 15), (15, 10)]).pick(rng)
    } else if total_secs >= 30 {
        Weighted::new(&[(2u64, 60), (4, 40)]).pick(rng)
    } else {
        2
    }
}

pub(super) fn sample_env_cfg(rng: &mut StdRng, env: Environment, bitrate_mbps: f64) -> EnvConfig {
    let shard_count = UsizeRange::new(1, 4).sample(rng);
    let dual_stack = Chance::new(0.50).hit(rng);
    let constrained_prob = Range::new(0.15, 0.50).sample(rng);
    let rtcp_loss_scale = if Chance::new(0.45).hit(rng) {
        Range::new(0.3, 1.2).sample(rng)
    } else {
        0.0
    };
    let initial_bg_prob = if Chance::new(0.65).hit(rng) {
        Range::new(0.15, 0.55).sample(rng)
    } else {
        0.0
    };
    let demand_mbps = bitrate_mbps * 4.0;
    let base_mbps = sample_base_mbps(rng, env, demand_mbps);
    let nominal_up = sample_host_uplink(rng, env, base_mbps);
    let nominal_down = sample_host_downlink(rng, env, rtcp_loss_scale);
    let (max_peers, max_uplink_mbps) = sample_admission(rng, base_mbps, bitrate_mbps);
    EnvConfig {
        env,
        shard_count,
        dual_stack,
        constrained_prob,
        rtcp_loss_scale,
        initial_bg_prob,
        base_mbps,
        demand_mbps,
        nominal_up,
        nominal_down,
        max_peers,
        max_uplink_mbps,
    }
}

fn sample_base_mbps(rng: &mut StdRng, env: Environment, demand_mbps: f64) -> f64 {
    match env {
        Environment::LanEthernet => Range::new(500.0, 900.0).sample(rng),
        Environment::LanWifi5g => Range::new(150.0, 500.0).sample(rng),
        Environment::Internet => {
            let headroom = if Chance::new(0.45).hit(rng) {
                Range::new(0.40, 0.95).sample(rng)
            } else {
                Range::new(1.05, 2.20).sample(rng)
            };
            (demand_mbps * headroom).max(4.0)
        }
    }
}

fn sample_admission(rng: &mut StdRng, base_mbps: f64, bitrate_mbps: f64) -> (usize, f64) {
    if !Chance::new(0.50).hit(rng) {
        return (0, 0.0);
    }
    if Chance::new(0.75).hit(rng) {
        let cap = (base_mbps * Range::new(0.80, 1.0).sample(rng)).max(bitrate_mbps * 2.0);
        (0, cap)
    } else {
        (UsizeRange::new(4, 12).sample(rng), 0.0)
    }
}
