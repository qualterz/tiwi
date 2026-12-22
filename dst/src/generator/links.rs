//! Reusable statistical link builders, environment classes, and sampling helpers.

use std::time::Duration;

use rand::rngs::StdRng;

use crate::engine::{Link, MediaState, ViewerSpec};
use crate::random::{Chance, Exp, LogNormal, Range, UsizeRange, Weighted};

/// Bitrate pools (kbps) for gigabit and Wi-Fi LAN environments.
pub const LAN_BITRATES_KBPS: &[u32] = &[12_000, 18_000, 25_000, 35_000, 50_000];
/// Bitrate pools (kbps) for Internet streaming environments (including low-bitrate streams).
pub const INTERNET_BITRATES_KBPS: &[u32] = &[
    1_000, 2_000, 2_500, 4_000, 6_000, 8_000, 10_000, 12_000, 16_000, 20_000,
];

/// Simulated network environment driving bitrate, frame rate, and link physics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Environment {
    /// Wide-area Internet with 4-250 ms RTT, burst loss, reorder, and MTU constraints.
    Internet,
    /// Wired gigabit LAN with sub-2 ms delay and minimal jitter.
    LanEthernet,
    /// 5 GHz Wi-Fi LAN with 2-12 ms delay, moderate jitter, and occasional burst loss.
    LanWifi5g,
}

impl Environment {
    /// Stable lowercase label used in reports, Parquet traces, and logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Internet => "internet",
            Self::LanEthernet => "lan_eth",
            Self::LanWifi5g => "lan_wifi5g",
        }
    }

    /// Returns true for both wired Ethernet and 5 GHz Wi-Fi LAN environments.
    pub fn is_lan(self) -> bool {
        matches!(self, Self::LanEthernet | Self::LanWifi5g)
    }

    /// Weighted prior distribution over simulated environments (78% Internet, 11% LAN each).
    pub fn sample(rng: &mut StdRng) -> Self {
        Weighted::new(&[
            (Self::Internet, 78),
            (Self::LanEthernet, 11),
            (Self::LanWifi5g, 11),
        ])
        .pick(rng)
    }
}

/// Draws an exponential waiting time with mean `mean_s` seconds as a [`Duration`].
pub fn sample_exp_dur(rng: &mut StdRng, mean_s: f64) -> Duration {
    Duration::from_secs_f64((Exp::with_mean(mean_s).sample(rng)).max(0.001))
}

/// Draws a uniform element from `items`, returning `None` if empty.
pub fn pick_one<'a, T>(rng: &mut StdRng, items: &'a [T]) -> Option<&'a T> {
    (!items.is_empty()).then(|| &items[UsizeRange::new(0, items.len() - 1).sample(rng)])
}

/// Draws an MTU value for Internet links (70% standard, 15% 1420, 15% 1280).
pub fn sample_mtu(rng: &mut StdRng) -> Option<usize> {
    Weighted::new(&[(None, 70), (Some(1420), 15), (Some(1280), 15)]).pick(rng)
}

/// Draws a non-playing [`MediaState`] (55% audio-only, 30% paused, 15% video-only).
pub fn sample_non_playing_media(rng: &mut StdRng) -> MediaState {
    Weighted::new(&[
        (MediaState::AUDIO_ONLY, 55),
        (MediaState::PAUSED, 30),
        (MediaState::VIDEO_ONLY, 15),
    ])
    .pick(rng)
}

/// Samples one uplink queue discipline (`shaper`, bufferbloat `shaper`, `aqm`, or `policer`).
pub fn sample_uplink_discipline(rng: &mut StdRng, mbps: f64) -> Link {
    let kind = UsizeRange::new(0, 3).sample(rng);
    match kind {
        0 => Link::new().shaper(mbps, Range::new(40.0, 120.0).sample(rng)),
        1 => Link::new().shaper(mbps, Range::new(250.0, 550.0).sample(rng)),
        2 => {
            let max_q = Range::new(60.0, 200.0).sample(rng);
            Link::new().aqm(mbps, max_q * 0.35, max_q)
        }
        _ => {
            let burst_kib = Range::new(32.0, 128.0).sample(rng).round() as usize;
            Link::new().policer(mbps, burst_kib * 1024)
        }
    }
}

/// Samples a viewer's asymmetric `(downlink, uplink)` [`Link`] pair from `env` priors.
pub fn sample_viewer_links(
    rng: &mut StdRng,
    env: Environment,
    bitrate_mbps: f64,
    constrained_prob: f64,
    rtcp_loss_scale: f64,
) -> (Link, Link) {
    match env {
        Environment::LanEthernet => {
            let base = Range::new(0.5, 2.0).sample(rng);
            let cap = Range::new(500.0, 900.0).sample(rng);
            let down = Link::new()
                .shaper(cap, 20.0)
                .delay_lognormal(base, 0.2, 0.35);
            let up = Link::new().delay_lognormal(base, 0.2, 0.35);
            (down, up)
        }
        Environment::LanWifi5g => sample_wifi_viewer_links(rng, rtcp_loss_scale),
        Environment::Internet => {
            sample_internet_viewer_links(rng, bitrate_mbps, constrained_prob, rtcp_loss_scale)
        }
    }
}

/// Samples the host's nominal uplink link from `env` priors.
pub fn sample_host_uplink(rng: &mut StdRng, env: Environment, base_mbps: f64) -> Link {
    match env {
        Environment::LanEthernet => Link::new().shaper(base_mbps, 20.0).delay_lognormal(
            Range::new(0.5, 2.0).sample(rng),
            0.2,
            0.35,
        ),
        Environment::LanWifi5g => {
            let mut l = Link::new()
                .shaper(base_mbps, Range::new(30.0, 100.0).sample(rng))
                .delay_lognormal(
                    Range::new(2.0, 12.0).sample(rng),
                    Range::new(1.0, 6.0).sample(rng),
                    0.65,
                );
            if Chance::new(0.40).hit(rng) {
                l = l.burst_loss(
                    Range::new(0.002, 0.03).sample(rng),
                    Range::new(1.5, 3.5).sample(rng),
                );
            }
            l
        }
        Environment::Internet => {
            let mut l = sample_uplink_discipline(rng, base_mbps).delay_lognormal(
                Range::new(4.0, 20.0).sample(rng),
                Range::new(1.5, 10.0).sample(rng),
                Range::new(0.35, 0.95).sample(rng),
            );
            if let Some(m) = sample_mtu(rng) {
                l = l.mtu(m);
            }
            if Chance::new(0.45).hit(rng) {
                l = l.burst_loss(
                    Range::new(0.002, 0.04).sample(rng),
                    Range::new(1.5, 4.0).sample(rng),
                );
            }
            if Chance::new(0.35).hit(rng) {
                l = l.reorder(Range::new(0.002, 0.03).sample(rng));
            }
            if Chance::new(0.20).hit(rng) {
                l = l.dup(Range::new(0.001, 0.015).sample(rng));
            }
            l
        }
    }
}

/// Samples the host's nominal return-path downlink from `env` priors.
pub fn sample_host_downlink(rng: &mut StdRng, env: Environment, rtcp_loss_scale: f64) -> Link {
    match env {
        Environment::LanEthernet => {
            Link::new().delay_lognormal(Range::new(0.5, 2.0).sample(rng), 0.2, 0.35)
        }
        Environment::LanWifi5g => Link::new().delay_lognormal(
            Range::new(2.0, 12.0).sample(rng),
            Range::new(1.0, 5.0).sample(rng),
            0.60,
        ),
        Environment::Internet => {
            let mut l = Link::new().delay_lognormal(
                Range::new(4.0, 20.0).sample(rng),
                Range::new(1.5, 10.0).sample(rng),
                Range::new(0.35, 0.90).sample(rng),
            );
            if rtcp_loss_scale > 0.0 {
                l = l
                    .burst_loss(
                        (Range::new(0.01, 0.12).sample(rng) * rtcp_loss_scale).min(0.16),
                        Range::new(1.5, 4.0).sample(rng),
                    )
                    .reorder(Range::new(0.002, 0.03).sample(rng));
            }
            l
        }
    }
}

fn sample_wifi_viewer_links(rng: &mut StdRng, rtcp_loss_scale: f64) -> (Link, Link) {
    let base = Range::new(2.0, 12.0).sample(rng);
    let cap = Range::new(150.0, 500.0).sample(rng);
    let jitter_med = LogNormal::new(2.5, 0.6).sample(rng).clamp(0.5, 15.0);
    let mut down = Link::new()
        .shaper(cap, Range::new(30.0, 100.0).sample(rng))
        .delay_lognormal(base, jitter_med, 0.65);
    if Chance::new(0.45).hit(rng) {
        down = down.burst_loss(
            Range::new(0.002, 0.03).sample(rng),
            Range::new(1.5, 3.5).sample(rng),
        );
    }
    if Chance::new(0.20).hit(rng) {
        down = down.dup(Range::new(0.001, 0.012).sample(rng));
    }
    let mut up = Link::new().delay_lognormal(base, jitter_med * 0.8, 0.6);
    if rtcp_loss_scale > 0.0 && Chance::new(0.35).hit(rng) {
        let up_loss = (Range::new(0.002, 0.03).sample(rng) * rtcp_loss_scale).min(0.16);
        up = up.burst_loss(up_loss, 2.0);
    }
    (down, up)
}

fn sample_internet_viewer_links(
    rng: &mut StdRng,
    bitrate_mbps: f64,
    constrained_prob: f64,
    rtcp_loss_scale: f64,
) -> (Link, Link) {
    let base_rtt = LogNormal::new(22.0, 0.70).sample(rng).clamp(4.0, 250.0);
    let down_base = base_rtt * Range::new(0.45, 0.55).sample(rng);
    let up_base = (base_rtt - down_base).max(2.0);
    let jitter_med = LogNormal::new(3.0, 0.65).sample(rng).clamp(0.5, 25.0);
    let jitter_sigma = Range::new(0.35, 0.90).sample(rng);

    let mut downlink = Link::new().delay_lognormal(down_base, jitter_med, jitter_sigma);
    if Chance::new(0.35).hit(rng) {
        downlink = downlink.reorder(Range::new(0.002, 0.03).sample(rng));
    }
    if Chance::new(0.25).hit(rng) {
        downlink = downlink.dup(Range::new(0.001, 0.015).sample(rng));
    }
    if let Some(m) = sample_mtu(rng) {
        downlink = downlink.mtu(m);
    }
    if Chance::new(constrained_prob).hit(rng) {
        let cap = bitrate_mbps * Range::new(0.35, 0.85).sample(rng);
        let disc = UsizeRange::new(0, 2).sample(rng);
        downlink = match disc {
            0 => downlink.shaper(cap, Range::new(80.0, 260.0).sample(rng)),
            1 => downlink.aqm(cap, 45.0, 160.0),
            _ => {
                let burst_kib = Range::new(24.0, 96.0).sample(rng).round() as usize;
                downlink.policer(cap, burst_kib * 1024)
            }
        };
        downlink = downlink.burst_loss(
            Range::new(0.01, 0.08).sample(rng),
            Range::new(2.0, 4.5).sample(rng),
        );
    } else if Chance::new(0.55).hit(rng) {
        downlink = downlink.burst_loss(
            Range::new(0.001, 0.018).sample(rng),
            Range::new(1.5, 3.0).sample(rng),
        );
    }

    let mut uplink = Link::new().delay_lognormal(up_base, jitter_med * 0.8, jitter_sigma);
    if rtcp_loss_scale > 0.0 && Chance::new(0.65).hit(rng) {
        let up_loss = (Range::new(0.01, 0.14).sample(rng) * rtcp_loss_scale).min(0.16);
        uplink = uplink.burst_loss(up_loss, Range::new(1.5, 3.5).sample(rng));
    }
    (downlink, uplink)
}

pub(super) fn sample_viewer_spec(
    rng: &mut StdRng,
    idx: usize,
    env: Environment,
    bitrate_mbps: f64,
    constrained_prob: f64,
    rtcp_loss_scale: f64,
    initial_bg_prob: f64,
) -> ViewerSpec {
    let (downlink, uplink) =
        sample_viewer_links(rng, env, bitrate_mbps, constrained_prob, rtcp_loss_scale);
    let initial_media = if Chance::new(initial_bg_prob).hit(rng) {
        sample_non_playing_media(rng)
    } else {
        MediaState::PLAYING
    };
    ViewerSpec::new(format!("v{idx}"))
        .initial_media(initial_media)
        .downlink(downlink)
        .uplink(uplink)
}
