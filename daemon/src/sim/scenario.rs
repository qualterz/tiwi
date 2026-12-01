use std::time::Duration;

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::Serialize;

use super::net::LinkModel;
use super::peers::EncoderConfig;

/// Structured 7-axis coordinates describing how a scenario was composed.
#[derive(Debug, Clone, Serialize)]
pub struct ScenarioAxes {
    pub uplink: String,
    pub bitrate: String,
    pub fps: u32,
    pub load: String,
    pub viewers: String,
    pub churn: String,
    pub fault: String,
}

#[derive(Debug, Clone)]
pub struct ViewerSpec {
    pub id: String,
    pub group: String,
    /// True if this viewer belongs to a healthy baseline group (used by isolation checks).
    pub baseline: bool,
    /// False for intentionally blackholed dead-handshake probes (tests 20s handshake reaper).
    pub expect_connect: bool,
    pub join_at: Duration,
    pub leave_at: Option<Duration>,
    pub downlink: LinkModel,
    pub uplink: LinkModel,
}

/// Scheduled runtime action applied by the simulation loop (lifecycle + fault injection).
#[derive(Debug, Clone)]
pub enum SimAction {
    /// Change host uplink rate cap (Mbps).
    SetHostUplinkRate(f64),
    /// Change host uplink statistical loss `(loss_rate, loss_burst_len)`.
    SetHostUplinkLoss { loss_rate: f64, loss_burst_len: f64 },
    /// Change host downlink statistical loss `(loss_rate, loss_burst_len)`.
    SetHostDownlinkLoss { loss_rate: f64, loss_burst_len: f64 },
    /// Change host base one-way delay in ms (symmetric uplink + downlink).
    SetHostUplinkDelayMs(f64),
    /// Toggle host blackout (bidirectional).
    SetHostBlackout(bool),
    /// Toggle a specific viewer's bidirectional blackout.
    SetViewerBlackout { viewer_id: String, blackout: bool },
    /// Change a viewer's NAT public port mid-stream.
    RebindViewer { viewer_id: String, new_port: u16 },
    /// Toggle viewer read-stall (backgrounded/frozen browser tab).
    SetViewerStalled { viewer_id: String, stalled: bool },
    /// Dynamically spawn a new viewer mid-stream.
    SpawnViewer(Box<ViewerSpec>),
    /// Disconnect a viewer cleanly.
    DisconnectViewer { viewer_id: String },
}

#[derive(Debug, Clone)]
pub struct ScheduledAction {
    pub at: Duration,
    pub action: SimAction,
}

#[derive(Debug, Clone)]
pub struct ScenarioConfig {
    pub name: String,
    pub description: String,
    pub axes: ScenarioAxes,
    pub duration: Duration,
    pub encoder: EncoderConfig,
    pub host_uplink: LinkModel,
    pub host_downlink: LinkModel,
    pub viewers: Vec<ViewerSpec>,
    pub actions: Vec<ScheduledAction>,
}

impl ScenarioConfig {
    /// Peak concurrent viewers expected to be online simultaneously.
    pub fn peak_concurrent_viewers(&self) -> usize {
        let mut deltas: Vec<(Duration, i32)> = Vec::with_capacity(self.viewers.len() * 2);
        for v in &self.viewers {
            if !v.expect_connect {
                continue;
            }
            deltas.push((v.join_at, 1));
            if let Some(leave) = v.leave_at {
                deltas.push((leave, -1));
            }
        }
        // Apply leaves before joins at identical timestamps so instantaneous swaps don't double-count.
        deltas.sort_by_key(|&(t, d)| (t, d));
        let mut cur = 0i32;
        let mut peak = 0i32;
        for (_, d) in deltas {
            cur += d;
            peak = peak.max(cur);
        }
        peak.max(0) as usize
    }
}

/// Physical last-mile access medium (delay, jitter, reordering, burst loss, MTU, typical buffer).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LinkMedium {
    ThreeG,
    FourG,
    FiveG,
    Starlink,
    Vdsl,
    Cable,
    Copper,
    Wifi24,
    Wifi,
    Vpn,
    Fiber,
}

pub const ALL_MEDIA: &[LinkMedium] = &[
    LinkMedium::ThreeG,
    LinkMedium::FourG,
    LinkMedium::FiveG,
    LinkMedium::Starlink,
    LinkMedium::Vdsl,
    LinkMedium::Cable,
    LinkMedium::Copper,
    LinkMedium::Wifi24,
    LinkMedium::Wifi,
    LinkMedium::Vpn,
    LinkMedium::Fiber,
];

/// Unified physical & ISP catalog parameters for each `LinkMedium`.
struct MediumProfile {
    id: &'static str,
    default_mbps: f64,
    max_bitrate_mbps: f64,
    realistic_speeds: &'static [f64],
    realistic_queues: &'static [QueueMode],
    base_delay_ms: f64,
    jitter_ms: f64,
    jitter_tail: f64,
    buffer_ms: f64,
    loss_rate: f64,
    loss_burst_len: f64,
    reorder_prob: f64,
    mtu: usize,
}

const Q_FIFO: &[QueueMode] = &[QueueMode::Fifo];
const Q_FIFO_POLICED: &[QueueMode] = &[QueueMode::Fifo, QueueMode::Policed];
const Q_ALL: &[QueueMode] = &[QueueMode::Fifo, QueueMode::Aqm, QueueMode::Policed];

impl LinkMedium {
    const fn profile(self) -> &'static MediumProfile {
        match self {
            Self::ThreeG => &MediumProfile {
                id: "3g",
                default_mbps: 10.0,
                max_bitrate_mbps: 4.0,
                realistic_speeds: &[10.0],
                realistic_queues: Q_FIFO,
                base_delay_ms: 60.0,
                jitter_ms: 18.0,
                jitter_tail: 0.85,
                buffer_ms: 180.0,
                loss_rate: 0.028,
                loss_burst_len: 4.0,
                reorder_prob: 0.010,
                mtu: 1420,
            },
            Self::FourG => &MediumProfile {
                id: "4g",
                default_mbps: 30.0,
                max_bitrate_mbps: 8.0,
                realistic_speeds: &[15.0, 30.0],
                realistic_queues: Q_FIFO_POLICED,
                base_delay_ms: 35.0,
                jitter_ms: 12.0,
                jitter_tail: 0.80,
                buffer_ms: 100.0,
                loss_rate: 0.015,
                loss_burst_len: 3.0,
                reorder_prob: 0.008,
                mtu: 1420,
            },
            Self::FiveG => &MediumProfile {
                id: "5g",
                default_mbps: 50.0,
                max_bitrate_mbps: 16.0,
                realistic_speeds: &[50.0, 100.0],
                realistic_queues: Q_FIFO_POLICED,
                base_delay_ms: 22.0,
                jitter_ms: 8.0,
                jitter_tail: 0.75,
                buffer_ms: 60.0,
                loss_rate: 0.008,
                loss_burst_len: 2.5,
                reorder_prob: 0.005,
                mtu: 1420,
            },
            Self::Starlink => &MediumProfile {
                id: "starlink",
                default_mbps: 20.0,
                max_bitrate_mbps: 8.0,
                realistic_speeds: &[20.0],
                realistic_queues: Q_FIFO,
                base_delay_ms: 28.0,
                jitter_ms: 8.0,
                jitter_tail: 0.70,
                buffer_ms: 60.0,
                loss_rate: 0.003,
                loss_burst_len: 1.8,
                reorder_prob: 0.003,
                mtu: 1500,
            },
            Self::Vdsl => &MediumProfile {
                id: "vdsl",
                default_mbps: 20.0,
                max_bitrate_mbps: 8.0,
                realistic_speeds: &[10.0, 20.0, 40.0],
                realistic_queues: Q_FIFO_POLICED,
                base_delay_ms: 14.0,
                jitter_ms: 2.5,
                jitter_tail: 0.45,
                buffer_ms: 100.0,
                loss_rate: 0.0005,
                loss_burst_len: 1.3,
                reorder_prob: 0.0005,
                mtu: 1492,
            },
            Self::Cable => &MediumProfile {
                id: "cable",
                default_mbps: 50.0,
                max_bitrate_mbps: 16.0,
                realistic_speeds: &[10.0, 20.0, 35.0, 50.0, 100.0],
                realistic_queues: Q_ALL,
                base_delay_ms: 12.0,
                jitter_ms: 3.0,
                jitter_tail: 0.45,
                buffer_ms: 200.0,
                loss_rate: 0.0005,
                loss_burst_len: 1.2,
                reorder_prob: 0.0005,
                mtu: 1500,
            },
            Self::Copper => &MediumProfile {
                id: "copper",
                default_mbps: 100.0,
                max_bitrate_mbps: 16.0,
                realistic_speeds: &[100.0],
                realistic_queues: Q_ALL,
                base_delay_ms: 7.0,
                jitter_ms: 1.5,
                jitter_tail: 0.40,
                buffer_ms: 50.0,
                loss_rate: 0.0,
                loss_burst_len: 1.0,
                reorder_prob: 0.0,
                mtu: 1500,
            },
            Self::Wifi24 => &MediumProfile {
                id: "wifi24",
                default_mbps: 50.0,
                max_bitrate_mbps: 16.0,
                realistic_speeds: &[50.0, 100.0],
                realistic_queues: Q_FIFO,
                base_delay_ms: 10.0,
                jitter_ms: 8.0,
                jitter_tail: 0.85,
                buffer_ms: 60.0,
                loss_rate: 0.025,
                loss_burst_len: 3.5,
                reorder_prob: 0.008,
                mtu: 1500,
            },
            Self::Wifi => &MediumProfile {
                id: "wifi",
                default_mbps: 100.0,
                max_bitrate_mbps: 16.0,
                realistic_speeds: &[50.0, 100.0, 300.0],
                realistic_queues: Q_FIFO_POLICED,
                base_delay_ms: 7.0,
                jitter_ms: 3.0,
                jitter_tail: 0.70,
                buffer_ms: 40.0,
                loss_rate: 0.0025,
                loss_burst_len: 2.2,
                reorder_prob: 0.002,
                mtu: 1500,
            },
            Self::Vpn => &MediumProfile {
                id: "vpn",
                default_mbps: 100.0,
                max_bitrate_mbps: 16.0,
                realistic_speeds: &[100.0, 300.0],
                realistic_queues: Q_FIFO,
                base_delay_ms: 14.0,
                jitter_ms: 2.5,
                jitter_tail: 0.45,
                buffer_ms: 50.0,
                loss_rate: 0.0,
                loss_burst_len: 1.0,
                reorder_prob: 0.0,
                mtu: 1280,
            },
            Self::Fiber => &MediumProfile {
                id: "fiber",
                default_mbps: 100.0,
                max_bitrate_mbps: 32.0,
                realistic_speeds: &[100.0, 300.0, 1_000.0],
                realistic_queues: Q_ALL,
                base_delay_ms: 5.0,
                jitter_ms: 0.8,
                jitter_tail: 0.35,
                buffer_ms: 40.0,
                loss_rate: 0.0,
                loss_burst_len: 1.0,
                reorder_prob: 0.0,
                mtu: 1500,
            },
        }
    }

    pub const fn id(self) -> &'static str {
        self.profile().id
    }

    pub fn parse_token(s: &str) -> Option<Self> {
        ALL_MEDIA.iter().copied().find(|m| m.id() == s)
    }

    pub const fn default_mbps(self) -> f64 {
        self.profile().default_mbps
    }

    /// Maximum realistic single-stream bitrate (Mbps) for this medium at the given uplink cap.
    pub fn max_bitrate_mbps(self, cap_mbps: f64) -> f64 {
        match self {
            Self::Wifi | Self::Vpn if cap_mbps >= 300.0 => 24.0,
            _ => self.profile().max_bitrate_mbps,
        }
    }

    /// Realistic ISP upload tiers (Mbps) for this access medium.
    pub const fn realistic_speeds(self) -> &'static [f64] {
        self.profile().realistic_speeds
    }

    /// Realistic queue/shaping policies deployed by ISPs on this access medium.
    pub const fn realistic_queues(self) -> &'static [QueueMode] {
        self.profile().realistic_queues
    }

    /// Realistic asymmetric ISP downlink speed (Mbps) given its upload tier `up_mbps`.
    pub fn downlink_mbps(self, up_mbps: f64) -> f64 {
        match self {
            Self::ThreeG => (up_mbps * 1.5).max(10.0),
            Self::FourG => (up_mbps * 2.5).max(30.0),
            Self::FiveG => (up_mbps * 4.0).max(150.0),
            Self::Starlink => (up_mbps * 5.0).max(100.0),
            Self::Vdsl => (up_mbps * 3.0).clamp(40.0, 100.0),
            Self::Cable => (up_mbps * 10.0).clamp(100.0, 1_000.0),
            Self::Copper | Self::Vpn | Self::Fiber => up_mbps,
            Self::Wifi24 | Self::Wifi => up_mbps.max(100.0),
        }
    }

    /// Statistical baseline `LinkModel` for this access medium at the given bandwidth (Mbps).
    pub fn link_model(self, rate_mbps: f64) -> LinkModel {
        let p = self.profile();
        LinkModel {
            rate_mbps,
            base_delay_ms: p.base_delay_ms,
            jitter_ms: p.jitter_ms,
            jitter_tail: p.jitter_tail,
            soft_buffer_ms: p.buffer_ms,
            max_buffer_ms: p.buffer_ms,
            loss_rate: p.loss_rate,
            loss_burst_len: p.loss_burst_len,
            reorder_prob: p.reorder_prob,
            mtu: p.mtu,
        }
    }
}

/// Statistical buffer / congestion-ramp profile applied to a `LinkModel`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueueMode {
    /// Deep tail-drop buffer (`soft == max`, models router/modem bufferbloat).
    Fifo,
    /// Active Queue Management ramp (`soft = 15ms`, `max = 60ms`, models DOCSIS-PIE / fq_codel).
    Aqm,
    /// Tight burst ceiling (`soft == max == 2.5ms`, models strict ISP rate policing).
    Policed,
}

impl QueueMode {
    pub fn parse_token(s: &str) -> Option<Self> {
        match s {
            "fifo" => Some(Self::Fifo),
            "pie" | "aqm" => Some(Self::Aqm),
            "policed" => Some(Self::Policed),
            _ => None,
        }
    }

    fn apply(self, model: LinkModel) -> LinkModel {
        match self {
            Self::Fifo => model,
            Self::Aqm => model.with_buffer(15.0, 60.0),
            Self::Policed => model.with_buffer(2.5, 2.5),
        }
    }
}

/// Composable ISP access profile: `[<medium>][-<queue>][-<speed>]` (speed = upload Mbps).
/// When used as a host uplink, `link_model()` applies `mbps`; when used as a viewer ISP,
/// `viewer_links()` applies asymmetric `(downlink_mbps, up_mbps)`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Uplink {
    pub medium: LinkMedium,
    pub queue: QueueMode,
    pub mbps: f64,
}

/// Prunes physically unrealistic or redundant `(medium, queue, upload_mbps)` ISP combinations.
pub fn is_realistic_isp(medium: LinkMedium, queue: QueueMode, mbps: f64) -> bool {
    match (medium, queue) {
        // DOCSIS 3.0 10m/20m/35m are legacy FIFO; DOCSIS 3.1 mid-split 100m ships with PIE AQM.
        (LinkMedium::Cable, QueueMode::Aqm) => mbps >= 50.0,
        (LinkMedium::Cable, QueueMode::Fifo) => mbps < 100.0,
        (LinkMedium::Cable, QueueMode::Policed) => (mbps - 50.0).abs() < 1.0,
        // Consumer routers rarely run software fq_codel/CAKE at 1 Gbps; 300m covers fiber SQM.
        (LinkMedium::Fiber, QueueMode::Aqm) => (mbps - 300.0).abs() < 1.0,
        // Keep carrier/BRAS/Wi-Fi policing on their canonical tiers to avoid duplicate profiles.
        (LinkMedium::FourG, QueueMode::Policed) => mbps >= 30.0,
        (LinkMedium::FiveG, QueueMode::Policed) => mbps >= 100.0,
        (LinkMedium::Vdsl, QueueMode::Policed) => (mbps - 20.0).abs() < 1.0,
        (LinkMedium::Wifi, QueueMode::Policed) => (mbps - 100.0).abs() < 1.0,
        _ => true,
    }
}

fn format_speed(mbps: f64) -> String {
    if mbps >= 1_000.0 && (mbps % 1_000.0).abs() < 1e-6 {
        format!("{}g", (mbps / 1_000.0).round() as u64)
    } else if mbps.fract().abs() < 1e-6 {
        format!("{}m", mbps.round() as u64)
    } else {
        format!("{mbps:.1}m")
    }
}

impl Uplink {
    pub const fn canonical(medium: LinkMedium, queue: QueueMode, mbps: f64) -> Self {
        Self {
            medium,
            queue,
            mbps,
        }
    }

    /// Generates the full realistic ISP catalog via managed `(medium x speed x queue)` explosion.
    pub fn all() -> Vec<Self> {
        let mut out = Vec::new();
        for &medium in ALL_MEDIA {
            for &mbps in medium.realistic_speeds() {
                for &queue in medium.realistic_queues() {
                    if is_realistic_isp(medium, queue, mbps) {
                        out.push(Self::canonical(medium, queue, mbps));
                    }
                }
            }
        }
        out
    }

    pub const fn default_spec() -> Self {
        Self::canonical(LinkMedium::Fiber, QueueMode::Fifo, 100.0)
    }

    pub fn id(&self) -> String {
        let speed = format_speed(self.mbps);
        match self.queue {
            QueueMode::Fifo => format!("{}-{speed}", self.medium.id()),
            QueueMode::Aqm => {
                let q = if self.medium == LinkMedium::Cable {
                    "pie"
                } else {
                    "aqm"
                };
                format!("{}-{q}-{speed}", self.medium.id())
            }
            QueueMode::Policed => format!("{}-policed-{speed}", self.medium.id()),
        }
    }

    pub fn downlink_mbps(&self) -> f64 {
        self.medium.downlink_mbps(self.mbps)
    }

    /// Parses `[<medium>][-<queue>][-<speed>]`, e.g. `3g-10m`, `4g-policed-30m`, `starlink-20m`,
    /// `copper-100m`, `fiber-policed-300m`, `policed-100m`, `cable-pie-50m`, `200m`, `1g`.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim().to_ascii_lowercase();
        let parts: Vec<&str> = s.split('-').filter(|p| !p.is_empty()).collect();
        if parts.is_empty() {
            return Err(Self::parse_error(raw));
        }

        let mut idx = 0usize;
        let medium = if let Some(m) = LinkMedium::parse_token(parts[idx]) {
            idx += 1;
            m
        } else {
            LinkMedium::Fiber
        };

        let queue = if idx < parts.len()
            && let Some(q) = QueueMode::parse_token(parts[idx])
        {
            idx += 1;
            q
        } else {
            QueueMode::Fifo
        };

        let mbps = if idx < parts.len()
            && let Some(rate) = parse_speed_mbps(parts[idx])
        {
            idx += 1;
            rate
        } else {
            medium.default_mbps()
        };

        if idx != parts.len() {
            return Err(Self::parse_error(raw));
        }

        Ok(Self {
            medium,
            queue,
            mbps,
        })
    }

    fn parse_error(raw: &str) -> String {
        format!(
            "Unknown uplink '{raw}'. Format: [<medium>][-<queue>][-<speed>] \
             (media: {}; queues: fifo, aqm/pie, policed; speed: e.g. 10m, 30m, 100m, 1g).",
            ALL_MEDIA
                .iter()
                .map(|m| m.id())
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    /// Host uplink `LinkModel` (uses upload speed `self.mbps`).
    pub fn link_model(&self) -> LinkModel {
        self.queue.apply(self.medium.link_model(self.mbps))
    }

    /// Asymmetric downlink `LinkModel` (uses `self.downlink_mbps()`).
    pub fn downlink_model(&self) -> LinkModel {
        self.queue
            .apply(self.medium.link_model(self.downlink_mbps()))
    }

    /// Asymmetric viewer `(downlink, uplink)` `LinkModel` pair for this ISP.
    pub fn viewer_links(&self) -> (LinkModel, LinkModel) {
        (self.downlink_model(), self.link_model())
    }
}

fn parse_speed_mbps(token: &str) -> Option<f64> {
    if let Some(num) = token
        .strip_suffix("gbps")
        .or_else(|| token.strip_suffix('g'))
    {
        let v = num.parse::<f64>().ok()?;
        (v > 0.0 && v <= 100.0).then_some(v * 1_000.0)
    } else if let Some(num) = token
        .strip_suffix("mbps")
        .or_else(|| token.strip_suffix('m'))
    {
        let v = num.parse::<f64>().ok()?;
        (v > 0.0 && v <= 100_000.0).then_some(v)
    } else {
        None
    }
}

/// Streamer video bitrate (no fake pixel resolution).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Bitrate {
    pub kbps: u32,
}

pub const DEFAULT_BITRATES: &[u32] = &[2_000, 4_000, 8_000, 16_000, 24_000, 32_000];

impl Bitrate {
    pub fn all() -> Vec<Self> {
        DEFAULT_BITRATES.iter().map(|&kbps| Self { kbps }).collect()
    }

    pub const fn default_spec() -> Self {
        Self { kbps: 8_000 }
    }

    pub fn label(&self) -> String {
        if self.kbps.is_multiple_of(1_000) {
            format!("{}m", self.kbps / 1_000)
        } else {
            format!("{}k", self.kbps)
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim().to_ascii_lowercase();
        if let Some(num) = s.strip_suffix("mbps").or_else(|| s.strip_suffix('m')) {
            if let Ok(v) = num.parse::<f64>()
                && (0.5..=200.0).contains(&v)
            {
                return Ok(Self {
                    kbps: (v * 1_000.0).round() as u32,
                });
            }
        } else if let Some(num) = s.strip_suffix("kbps").or_else(|| s.strip_suffix('k')) {
            if let Ok(v) = num.parse::<u32>()
                && (500..=200_000).contains(&v)
            {
                return Ok(Self { kbps: v });
            }
        } else if let Ok(v) = s.parse::<u32>()
            && (500..=200_000).contains(&v)
        {
            return Ok(Self { kbps: v });
        }
        Err(format!(
            "Invalid bitrate '{raw}'. Expected e.g. 4m, 8m, 16m, 24m, 32m, or 6000k."
        ))
    }
}

/// Target viewer count: either a fraction of streamer uplink (`1/5`..`5/5`, `60%`) or exact count (`1v`, `5v`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Load {
    Fraction(f64),
    FixedViewers(usize),
}

pub const DEFAULT_LOADS: &[f64] = &[0.20, 0.40, 0.60, 0.80, 1.00];

impl Load {
    pub fn all() -> Vec<Self> {
        DEFAULT_LOADS.iter().copied().map(Self::Fraction).collect()
    }

    pub const fn default_spec() -> Self {
        Self::Fraction(0.60)
    }

    pub fn label(&self) -> String {
        match *self {
            Self::FixedViewers(count) => format!("{count}v"),
            Self::Fraction(ratio) => {
                let fifths = (ratio * 5.0).round();
                if (1.0..=5.0).contains(&fifths) && (ratio * 5.0 - fifths).abs() < 1e-4 {
                    format!("{}/5", fifths as u32)
                } else {
                    format!("{}%", (ratio * 100.0).round() as u32)
                }
            }
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim().to_ascii_lowercase();
        if let Some(num) = s.strip_suffix('v') {
            if let Ok(n) = num.parse::<usize>()
                && (1..=200).contains(&n)
            {
                return Ok(Self::FixedViewers(n));
            }
            return Err(format!(
                "Invalid viewer count '{raw}'. Expected e.g. 1v, 5v, 10v."
            ));
        }
        if let Some((num_s, den_s)) = s.split_once('/') {
            if let (Ok(n), Ok(d)) = (num_s.trim().parse::<f64>(), den_s.trim().parse::<f64>())
                && n > 0.0
                && d > 0.0
                && (n / d) <= 2.0
            {
                return Ok(Self::Fraction(n / d));
            }
            return Err(format!(
                "Invalid load fraction '{raw}'. Expected e.g. 1/5, 2/5, 3/5, 4/5, 5/5."
            ));
        }
        let cleaned = s.trim_end_matches('%');
        if let Ok(pct) = cleaned.parse::<f64>()
            && pct > 0.0
            && pct <= 200.0
        {
            return Ok(Self::Fraction(pct / 100.0));
        }
        Err(format!(
            "Invalid load '{raw}'. Expected fractions (1/5..5/5), percentages (60%), or viewer counts (1v, 5v)."
        ))
    }

    pub fn resolve_viewers(
        &self,
        uplink_mbps: f64,
        bitrate_kbps: u32,
        max_viewers: usize,
    ) -> usize {
        let cap = max_viewers.max(1);
        match *self {
            Self::FixedViewers(count) => count.clamp(1, cap),
            Self::Fraction(ratio) => {
                let stream_mbps = (bitrate_kbps as f64 / 1_000.0).max(0.1);
                ((uplink_mbps * ratio) / stream_mbps)
                    .round()
                    .clamp(1.0, cap as f64) as usize
            }
        }
    }
}

/// Inter-ISP transit / peering tier between host ISP edge and viewer ISP edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransitTier {
    /// Same city / direct IXP peering (~5ms one-way).
    Metro,
    /// Cross-country / same-continent backbone (~28ms one-way, light ECMP).
    Regional,
    /// Intercontinental submarine cable (~95ms one-way, 0.3% loss, ECMP reordering).
    Intercontinental,
    /// Prime-time congested Tier-1 peering / transit bottleneck (~40ms, high jitter, ~2.5% bursty loss).
    CongestedPeering,
}

impl TransitTier {
    pub const fn id(self) -> &'static str {
        match self {
            Self::Metro => "metro",
            Self::Regional => "regional",
            Self::Intercontinental => "intl",
            Self::CongestedPeering => "peering",
        }
    }

    pub fn parse_token(s: &str) -> Option<Self> {
        match s {
            "metro" => Some(Self::Metro),
            "regional" => Some(Self::Regional),
            "intl" | "intercontinental" => Some(Self::Intercontinental),
            "peering" | "congested" => Some(Self::CongestedPeering),
            _ => None,
        }
    }

    /// Applies additive geographic distance delay, jitter, ECMP reordering, and optional
    /// peering loss directly onto the viewer's 2-hop `LinkModel` (no 3rd simulated hop).
    pub fn apply(self, link: &mut LinkModel) {
        let (extra_delay_ms, extra_jitter_ms, extra_reorder, extra_loss, extra_burst) = match self {
            Self::Metro => (5.0, 0.0, 0.0, 0.0, 1.0),
            Self::Regional => (28.0, 2.0, 0.0005, 0.0005, 1.0),
            Self::Intercontinental => (95.0, 5.0, 0.002, 0.003, 1.5),
            Self::CongestedPeering => (40.0, 12.0, 0.005, 0.025, 3.0),
        };
        link.base_delay_ms += extra_delay_ms;
        link.jitter_ms += extra_jitter_ms;
        link.reorder_prob = (link.reorder_prob + extra_reorder).min(0.25);
        link.stack_loss(extra_loss, extra_burst);
    }
}

/// Viewer audience ISP & transit composition (presets or composable `isp:<uplink>[@<transit>]`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ViewerMix {
    /// Home wired viewers (fiber/copper/cable, metro/regional peering).
    Wired,
    /// Home Wi-Fi viewers with realistic broadband downlinks.
    Wifi,
    /// Mobile cellular viewers (5G + 4G LTE with asymmetric queues, 1420 MTU, burst fades).
    Mobile,
    /// Everyday realistic audience across ISPs & geography (wired + Wi-Fi + 4G/5G).
    Mixed,
    /// Broad multi-ISP crowd spanning Fiber, Cable, VDSL, Wi-Fi, 5G, 4G, Starlink & VPN with seeded ISP variance.
    Diverse,
    /// Mixed-geography global audience spanning 15ms Metro, 60ms Regional, and 220ms Intercontinental simultaneously.
    Global,
    /// Intercontinental viewers crossing submarine cables (~200-260ms RTT, ECMP, real last-mile ISPs).
    Intl,
    /// Fast home viewers crossing prime-time congested Tier-1 ISP peering (~2.5% bursty transit loss).
    Peering,
    /// 1 starved 3G/bad-mobile viewer (4M downlink) + healthy wired baseline viewers (isolation test).
    Isolation,
    /// 1 throttled hotel/carrier policed viewer (12M policed downlink) + healthy wired baseline viewers.
    Throttled,
    /// 1 WireGuard/VPN viewer (1280 MTU + tunnel detour) + healthy wired baseline viewers.
    Vpn1280,
    /// Clean wired downlink with 15%-loss congested return path dropping RTCP/NACK/PLI.
    AsymRtcp,
    /// Homogeneous audience on any specific viewer ISP + optional transit tier (`isp:<uplink>[@<transit>]`).
    Isp(Uplink, TransitTier),
}

const PRESET_VIEWER_MIXES: &[(&str, ViewerMix)] = &[
    ("wired", ViewerMix::Wired),
    ("wifi", ViewerMix::Wifi),
    ("mobile", ViewerMix::Mobile),
    ("mixed", ViewerMix::Mixed),
    ("diverse", ViewerMix::Diverse),
    ("global", ViewerMix::Global),
    ("intl", ViewerMix::Intl),
    ("peering", ViewerMix::Peering),
    ("isolation", ViewerMix::Isolation),
    ("throttled", ViewerMix::Throttled),
    ("vpn-1280", ViewerMix::Vpn1280),
    ("asym-rtcp", ViewerMix::AsymRtcp),
];

impl ViewerMix {
    pub fn all() -> Vec<Self> {
        PRESET_VIEWER_MIXES.iter().map(|&(_, mix)| mix).collect()
    }

    pub fn preset_ids() -> Vec<&'static str> {
        PRESET_VIEWER_MIXES.iter().map(|&(id, _)| id).collect()
    }

    pub fn id(&self) -> String {
        if let Some(&(name, _)) = PRESET_VIEWER_MIXES.iter().find(|&&(_, m)| m == *self) {
            return name.to_string();
        }
        match *self {
            Self::Isp(u, TransitTier::Metro) => format!("isp:{}", u.id()),
            Self::Isp(u, t) => format!("isp:{}@{}", u.id(), t.id()),
            _ => unreachable!("all non-Isp variants are in PRESET_VIEWER_MIXES"),
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim().to_ascii_lowercase();
        if let Some(rest) = s.strip_prefix("isp:") {
            let (isp_part, transit) = if let Some((left, right)) = rest.split_once('@') {
                let tier = TransitTier::parse_token(right).ok_or_else(|| {
                    format!(
                        "Unknown transit tier '{right}' in '{raw}'. Valid: metro, regional, intl, peering."
                    )
                })?;
                (left, tier)
            } else {
                (rest, TransitTier::Metro)
            };
            return Ok(Self::Isp(Uplink::parse(isp_part)?, transit));
        }
        PRESET_VIEWER_MIXES
            .iter()
            .find(|&&(id, _)| id == s)
            .map(|&(_, mix)| mix)
            .ok_or_else(|| {
                format!(
                    "Unknown viewers mix '{raw}'. Valid: {}, or isp:<uplink>[@<metro|regional|intl|peering>]",
                    Self::preset_ids().join(", ")
                )
            })
    }
}

/// Viewer connection / churn lifecycle pattern.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Churn {
    Steady,
    Burst,
    Low,
    High,
    /// 0 viewers -> wave 1 joins -> all leave (empty room) -> wave 2 re-joins.
    EmptyToJoin,
    /// Healthy viewers plus 2 blackholed half-open handshakes (tests 20s handshake reaper).
    DeadHandshake,
}

pub const ALL_CHURNS: &[Churn] = &[
    Churn::Steady,
    Churn::Burst,
    Churn::Low,
    Churn::High,
    Churn::EmptyToJoin,
    Churn::DeadHandshake,
];

impl Churn {
    pub fn all() -> Vec<Self> {
        ALL_CHURNS.to_vec()
    }

    pub const fn id(self) -> &'static str {
        match self {
            Self::Steady => "steady",
            Self::Burst => "burst",
            Self::Low => "low",
            Self::High => "high",
            Self::EmptyToJoin => "empty-to-join",
            Self::DeadHandshake => "dead-handshake",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        parse_enum(raw, "churn", ALL_CHURNS, Self::id)
    }
}

/// Mid-stream dynamic fault / disruption schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Fault {
    None,
    EncoderStall,
    Blackout,
    HostBlackout,
    BgTab,
    CgnatRebind,
    Contention,
    StarlinkHandoff,
    Chaos,
}

pub const ALL_FAULTS: &[Fault] = &[
    Fault::None,
    Fault::EncoderStall,
    Fault::Blackout,
    Fault::HostBlackout,
    Fault::BgTab,
    Fault::CgnatRebind,
    Fault::Contention,
    Fault::StarlinkHandoff,
    Fault::Chaos,
];

impl Fault {
    pub fn all() -> Vec<Self> {
        ALL_FAULTS.to_vec()
    }

    pub const fn id(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::EncoderStall => "encoder-stall",
            Self::Blackout => "blackout",
            Self::HostBlackout => "host-blackout",
            Self::BgTab => "bg-tab",
            Self::CgnatRebind => "cgnat-rebind",
            Self::Contention => "contention",
            Self::StarlinkHandoff => "starlink-handoff",
            Self::Chaos => "chaos",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        parse_enum(raw, "fault", ALL_FAULTS, Self::id)
    }
}

fn parse_enum<T: Copy>(
    raw: &str,
    kind: &str,
    all: &[T],
    id_fn: fn(T) -> &'static str,
) -> Result<T, String> {
    let trimmed = raw.trim();
    all.iter()
        .copied()
        .find(|&item| id_fn(item).eq_ignore_ascii_case(trimmed))
        .ok_or_else(|| {
            let valid = all.iter().map(|&x| id_fn(x)).collect::<Vec<_>>().join(", ");
            format!("Unknown {kind} '{raw}'. Valid: {valid}")
        })
}

/// A single point in the composable 7-axis simulation space.
#[derive(Debug, Clone)]
pub struct ScenarioSpec {
    pub uplink: Uplink,
    pub bitrate: Bitrate,
    pub fps: u32,
    pub load: Load,
    pub viewers: ViewerMix,
    pub churn: Churn,
    pub fault: Fault,
}

impl ScenarioSpec {
    pub fn build(&self, duration: Duration, seed: u64, max_viewers: usize) -> ScenarioConfig {
        let host_uplink = self.uplink.link_model();
        let host_downlink = self.uplink.downlink_model();
        let uplink_mbps = host_uplink.rate_cap_mbps().unwrap_or(100.0);
        let target_viewers = self
            .load
            .resolve_viewers(uplink_mbps, self.bitrate.kbps, max_viewers);

        let mut encoder = EncoderConfig::new(self.bitrate.kbps, self.fps);
        if self.fault == Fault::EncoderStall {
            encoder.stall_every = Some(Duration::from_secs(6));
            encoder.stall_duration = Duration::from_millis(200);
        }

        let mut viewers = build_viewers(&self.viewers, target_viewers, seed);
        apply_churn(&mut viewers, self.churn, duration, seed);
        let actions = build_fault_actions(
            self.fault,
            &viewers,
            &host_uplink,
            &host_downlink,
            duration,
            seed,
        );

        let axes = ScenarioAxes {
            uplink: self.uplink.id(),
            bitrate: self.bitrate.label(),
            fps: self.fps,
            load: self.load.label(),
            viewers: self.viewers.id(),
            churn: self.churn.id().to_string(),
            fault: self.fault.id().to_string(),
        };

        let name = format!(
            "{} | {}@{} | {} | {} | {} | {}",
            axes.uplink, axes.bitrate, axes.fps, axes.load, axes.viewers, axes.churn, axes.fault
        );
        let description = format!(
            "uplink={} ({:.0}M), stream={} {}fps, load={} ({} base viewers), viewers={}, churn={}, fault={}",
            axes.uplink,
            uplink_mbps,
            axes.bitrate,
            axes.fps,
            axes.load,
            target_viewers,
            axes.viewers,
            axes.churn,
            axes.fault
        );

        ScenarioConfig {
            name,
            description,
            axes,
            duration,
            encoder,
            host_uplink,
            host_downlink,
            viewers,
            actions,
        }
    }
}

fn isp_viewer_links(
    medium: LinkMedium,
    queue: QueueMode,
    up_mbps: f64,
    transit: TransitTier,
    rng: &mut StdRng,
) -> (LinkModel, LinkModel) {
    let isp = Uplink::canonical(medium, queue, up_mbps);
    let (mut down, mut up) = isp.viewer_links();
    transit.apply(&mut down);
    transit.apply(&mut up);
    (down.with_isp_variance(rng), up.with_isp_variance(rng))
}

fn wired_viewer_links(idx: usize, rng: &mut StdRng) -> (LinkModel, LinkModel) {
    let (medium, queue, mbps) = match idx % 3 {
        0 => (LinkMedium::Fiber, QueueMode::Fifo, 300.0),
        1 => (LinkMedium::Copper, QueueMode::Fifo, 100.0),
        _ => (LinkMedium::Cable, QueueMode::Aqm, 50.0),
    };
    isp_viewer_links(medium, queue, mbps, TransitTier::Metro, rng)
}

fn bad_mobile_link() -> LinkModel {
    LinkMedium::ThreeG
        .link_model(4.0)
        .with_distance_ms(60.0)
        .with_jitter(25.0, 0.90)
        .with_loss(0.09, 5.0)
        .with_reorder(0.02)
        .with_buffer(250.0, 250.0)
        .with_mtu(1400)
}

fn throttled_hotel_links() -> (LinkModel, LinkModel) {
    let mut down = QueueMode::Policed.apply(LinkMedium::Wifi.link_model(12.0));
    TransitTier::Metro.apply(&mut down);
    let mut up = LinkMedium::Wifi.link_model(10.0);
    TransitTier::Metro.apply(&mut up);
    (down, up)
}

fn build_viewers(mix: &ViewerMix, count: usize, seed: u64) -> Vec<ViewerSpec> {
    use LinkMedium as M;
    use QueueMode as Q;
    use TransitTier as T;

    let count = count.max(1);
    let mut rng = StdRng::seed_from_u64(seed ^ 0x15B0_A101);
    let mut out = Vec::with_capacity(count);
    let make = |id: String,
                group: &str,
                baseline: bool,
                join_at: Duration,
                downlink: LinkModel,
                uplink: LinkModel| ViewerSpec {
        id,
        group: group.to_string(),
        baseline,
        expect_connect: true,
        join_at,
        leave_at: None,
        downlink,
        uplink,
    };

    for i in 0..count {
        let join_at = Duration::from_millis(100 + i as u64 * 80);
        let spec = match *mix {
            ViewerMix::Wired => {
                let (d, u) = wired_viewer_links(i, &mut rng);
                make(format!("wired-{i}"), "wired", true, join_at, d, u)
            }
            ViewerMix::Wifi => {
                let (d, u) = isp_viewer_links(M::Wifi, Q::Fifo, 100.0, T::Metro, &mut rng);
                make(format!("wifi-{i}"), "wifi", false, join_at, d, u)
            }
            ViewerMix::Mobile => {
                let (m, mbps) = if i % 2 == 0 {
                    (M::FiveG, 50.0)
                } else {
                    (M::FourG, 30.0)
                };
                let (d, u) = isp_viewer_links(m, Q::Fifo, mbps, T::Metro, &mut rng);
                make(format!("mobile-{i}"), "mobile", false, join_at, d, u)
            }
            ViewerMix::Mixed => match i % 3 {
                0 => {
                    let (d, u) = wired_viewer_links(i / 3, &mut rng);
                    make(format!("wired-{i}"), "wired", true, join_at, d, u)
                }
                1 => {
                    let tier = if (i / 3) % 2 == 0 {
                        T::Metro
                    } else {
                        T::Regional
                    };
                    let (d, u) = isp_viewer_links(M::Wifi, Q::Fifo, 100.0, tier, &mut rng);
                    make(format!("wifi-{i}"), "wifi", false, join_at, d, u)
                }
                _ => {
                    let (m, mbps, tier) = if (i / 3) % 2 == 0 {
                        (M::FiveG, 50.0, T::Metro)
                    } else {
                        (M::FourG, 30.0, T::Regional)
                    };
                    let (d, u) = isp_viewer_links(m, Q::Fifo, mbps, tier, &mut rng);
                    make(format!("mobile-{i}"), "mobile", false, join_at, d, u)
                }
            },
            ViewerMix::Diverse => {
                const SLOTS: &[(M, Q, f64, T, &str, bool)] = &[
                    (M::Fiber, Q::Fifo, 300.0, T::Metro, "fiber", true),
                    (M::Cable, Q::Aqm, 50.0, T::Regional, "cable", true),
                    (M::Wifi, Q::Fifo, 100.0, T::Metro, "wifi", false),
                    (M::FiveG, Q::Fifo, 50.0, T::Regional, "5g", false),
                    (M::Vdsl, Q::Fifo, 20.0, T::Regional, "vdsl", false),
                    (M::FourG, Q::Fifo, 30.0, T::Regional, "4g", false),
                    (
                        M::Starlink,
                        Q::Fifo,
                        20.0,
                        T::Intercontinental,
                        "starlink",
                        false,
                    ),
                ];
                let (m, q, mbps, tier, group, baseline) = SLOTS[i % SLOTS.len()];
                let (d, u) = isp_viewer_links(m, q, mbps, tier, &mut rng);
                make(format!("{group}-{i}"), group, baseline, join_at, d, u)
            }
            ViewerMix::Global => match i % 3 {
                0 => {
                    let (d, u) = wired_viewer_links(i / 3, &mut rng);
                    make(format!("local-{i}"), "local-metro", true, join_at, d, u)
                }
                1 => {
                    let (d, u) = isp_viewer_links(M::Cable, Q::Aqm, 50.0, T::Regional, &mut rng);
                    make(format!("regional-{i}"), "regional", true, join_at, d, u)
                }
                _ => {
                    let (d, u) =
                        isp_viewer_links(M::Fiber, Q::Fifo, 300.0, T::Intercontinental, &mut rng);
                    make(
                        format!("intl-{i}"),
                        "intercontinental",
                        false,
                        join_at,
                        d,
                        u,
                    )
                }
            },
            ViewerMix::Intl => {
                let (m, mbps) = match i % 3 {
                    0 => (M::Fiber, 300.0),
                    1 => (M::Wifi, 100.0),
                    _ => (M::FourG, 30.0),
                };
                let (d, u) = isp_viewer_links(m, Q::Fifo, mbps, T::Intercontinental, &mut rng);
                make(format!("intl-{i}"), "intl", false, join_at, d, u)
            }
            ViewerMix::Peering => {
                let (m, q, mbps) = if i % 2 == 0 {
                    (M::Fiber, Q::Fifo, 300.0)
                } else {
                    (M::Cable, Q::Aqm, 50.0)
                };
                let (d, u) = isp_viewer_links(m, q, mbps, T::CongestedPeering, &mut rng);
                make(format!("peering-{i}"), "peering", false, join_at, d, u)
            }
            ViewerMix::Isolation if i == 0 && count > 1 => {
                let bad = bad_mobile_link();
                make("bad-0".to_string(), "bad", false, join_at, bad.clone(), bad)
            }
            ViewerMix::Throttled if i == 0 && count > 1 => {
                let (d, u) = throttled_hotel_links();
                make("throttled-0".to_string(), "throttled", false, join_at, d, u)
            }
            ViewerMix::Isolation | ViewerMix::Throttled => {
                let (d, u) = wired_viewer_links(i, &mut rng);
                make(format!("good-{i}"), "good", true, join_at, d, u)
            }
            ViewerMix::Vpn1280 if i == 0 => {
                let (mut d, mut u) =
                    isp_viewer_links(M::Fiber, Q::Fifo, 100.0, T::Regional, &mut rng);
                d.mtu = 1280;
                u.mtu = 1280;
                make("vpn-0".to_string(), "vpn-1280", false, join_at, d, u)
            }
            ViewerMix::Vpn1280 => {
                let (d, u) = wired_viewer_links(i, &mut rng);
                make(format!("normal-{i}"), "normal", true, join_at, d, u)
            }
            ViewerMix::AsymRtcp => {
                let (d, _) = isp_viewer_links(M::Fiber, Q::Fifo, 100.0, T::Metro, &mut rng);
                let u = LinkModel::unlimited()
                    .with_distance_ms(15.0)
                    .with_jitter(20.0, 0.70)
                    .with_loss(0.15, 1.0)
                    .with_mtu(1500);
                make(format!("asym-{i}"), "asym", false, join_at, d, u)
            }
            ViewerMix::Isp(isp, transit) => {
                let (mut d, mut u) = isp.viewer_links();
                transit.apply(&mut d);
                transit.apply(&mut u);
                let d = d.with_isp_variance(&mut rng);
                let u = u.with_isp_variance(&mut rng);
                let baseline = matches!(isp.medium, M::Fiber | M::Copper | M::Cable)
                    && matches!(transit, T::Metro | T::Regional);
                make(format!("isp-{i}"), &isp.id(), baseline, join_at, d, u)
            }
        };
        out.push(spec);
    }
    out
}

fn apply_churn(viewers: &mut Vec<ViewerSpec>, churn: Churn, duration: Duration, seed: u64) {
    if viewers.is_empty() {
        return;
    }
    let dur_ms = duration.as_millis() as u64;
    let template = viewers
        .iter()
        .find(|v| v.baseline)
        .or_else(|| {
            viewers
                .iter()
                .find(|v| v.group != "bad" && v.group != "throttled")
        })
        .unwrap_or(&viewers[0])
        .clone();

    match churn {
        Churn::Steady => {
            for (i, v) in viewers.iter_mut().enumerate() {
                v.join_at = Duration::from_millis(100 + i as u64 * 80);
                v.leave_at = None;
            }
        }
        Churn::Burst => {
            let join_at = Duration::from_millis(1_500.min(dur_ms / 4));
            for v in viewers.iter_mut() {
                v.join_at = join_at;
                v.leave_at = None;
            }
        }
        Churn::EmptyToJoin => {
            // 0 viewers -> wave 1 joins -> all leave (empty room) -> wave 2 re-joins.
            // Scales proportionally for short durations so wave1_join < wave1_leave < wave2_join < duration.
            let wave1_join_ms = 2_500.min(dur_ms / 5);
            let gap_ms = 2_000.min(dur_ms / 5);
            let min_wave_ms = 1_500.min(dur_ms / 4);
            let max_leave_ms = dur_ms.saturating_sub(gap_ms + min_wave_ms);
            let wave1_leave_ms = (dur_ms * 45 / 100)
                .max(wave1_join_ms + min_wave_ms)
                .min(max_leave_ms.max(wave1_join_ms + 500));
            let wave2_join_ms = (wave1_leave_ms + gap_ms).min(dur_ms.saturating_sub(1_000));

            let wave1_join = Duration::from_millis(wave1_join_ms);
            let wave1_leave = Duration::from_millis(wave1_leave_ms);
            let wave2_join = Duration::from_millis(wave2_join_ms);

            let base_snapshot = viewers.clone();
            for (i, v) in viewers.iter_mut().enumerate() {
                v.join_at = wave1_join + Duration::from_millis(i as u64 * 60);
                v.leave_at = Some(wave1_leave);
            }
            for (i, mut v2) in base_snapshot.into_iter().enumerate() {
                v2.id = format!("{}-rejoin", v2.id);
                v2.join_at = wave2_join + Duration::from_millis(i as u64 * 60);
                v2.leave_at = None;
                viewers.push(v2);
            }
        }
        Churn::DeadHandshake => {
            for (i, v) in viewers.iter_mut().enumerate() {
                v.join_at = Duration::from_millis(100 + i as u64 * 80);
                v.leave_at = None;
            }
            // Spawn 2 blackholed ghost viewers whose ICE/DTLS handshakes never complete.
            for g in 0..2 {
                let mut ghost = template.clone();
                ghost.id = format!("dead-handshake-{g}");
                ghost.group = "dead-handshake".to_string();
                ghost.baseline = false;
                ghost.expect_connect = false;
                ghost.join_at = Duration::from_millis(500 + g as u64 * 500);
                ghost.leave_at = None;
                viewers.push(ghost);
            }
        }
        Churn::Low | Churn::High => {
            let (salt, prefix, start_ms, min_tail_ms, stay_range, gap_range) = match churn {
                Churn::Low => (
                    0x10F0_0001u64,
                    "lowchurn",
                    3_000,
                    3_000,
                    3_500..=5_500,
                    4_500..=6_000,
                ),
                Churn::High => (
                    0x41F0_0002u64,
                    "highchurn",
                    1_500,
                    2_000,
                    2_000..=3_500,
                    1_200..=1_800,
                ),
                _ => unreachable!(),
            };
            let mut rng = StdRng::seed_from_u64(seed ^ salt);
            let mut t_ms = start_ms;
            let mut idx = 0u32;
            while t_ms + min_tail_ms < dur_ms {
                let stay_ms = rng.gen_range(stay_range.clone());
                let mut extra = template.clone();
                extra.id = format!("{prefix}-{idx}");
                extra.group = "churn".to_string();
                extra.baseline = false;
                extra.expect_connect = true;
                extra.join_at = Duration::from_millis(t_ms);
                extra.leave_at = Some(Duration::from_millis((t_ms + stay_ms).min(dur_ms)));
                viewers.push(extra);
                idx += 1;
                t_ms += rng.gen_range(gap_range.clone());
            }
        }
    }
}

fn build_fault_actions(
    fault: Fault,
    viewers: &[ViewerSpec],
    host_uplink: &LinkModel,
    host_downlink: &LinkModel,
    duration: Duration,
    seed: u64,
) -> Vec<ScheduledAction> {
    let uplink_mbps = host_uplink.rate_cap_mbps().unwrap_or(100.0);
    let target = viewers
        .iter()
        .rev()
        .find(|v| v.expect_connect && v.leave_at.is_none())
        .or_else(|| viewers.iter().find(|v| v.expect_connect))
        .or_else(|| viewers.last());
    let target_id = target
        .map(|v| v.id.clone())
        .unwrap_or_else(|| "wired-0".to_string());

    // Schedule viewer-targeted faults inside the target viewer's actual active window so
    // late-joining churn patterns (e.g. EmptyToJoin wave 2) don't miss the fault.
    let active_start = target.map_or(Duration::ZERO, |v| v.join_at);
    let active_end = target
        .and_then(|v| v.leave_at)
        .unwrap_or(duration)
        .min(duration);
    let active_len = active_end.saturating_sub(active_start);

    match fault {
        Fault::None | Fault::EncoderStall => Vec::new(),
        Fault::Blackout => {
            let start = active_start + (active_len / 3).max(Duration::from_secs(1));
            let blackout_dur = Duration::from_millis(2_500).min(active_len / 3);
            let end = (start + blackout_dur).min(active_end.saturating_sub(Duration::from_secs(1)));
            if start >= end {
                return Vec::new();
            }
            vec![
                ScheduledAction {
                    at: start,
                    action: SimAction::SetViewerBlackout {
                        viewer_id: target_id.clone(),
                        blackout: true,
                    },
                },
                ScheduledAction {
                    at: end,
                    action: SimAction::SetViewerBlackout {
                        viewer_id: target_id,
                        blackout: false,
                    },
                },
            ]
        }
        Fault::HostBlackout => {
            let start = duration / 3;
            vec![
                ScheduledAction {
                    at: start,
                    action: SimAction::SetHostBlackout(true),
                },
                ScheduledAction {
                    at: start + Duration::from_millis(2_000),
                    action: SimAction::SetHostBlackout(false),
                },
            ]
        }
        Fault::BgTab => {
            let start = active_start + (active_len / 3).max(Duration::from_secs(1));
            let end = (active_start + (active_len * 2) / 3)
                .min(active_end.saturating_sub(Duration::from_secs(2)));
            let end = end.max(start + Duration::from_secs(2)).min(active_end);
            if start >= end {
                return Vec::new();
            }
            vec![
                ScheduledAction {
                    at: start,
                    action: SimAction::SetViewerStalled {
                        viewer_id: target_id.clone(),
                        stalled: true,
                    },
                },
                ScheduledAction {
                    at: end,
                    action: SimAction::SetViewerStalled {
                        viewer_id: target_id,
                        stalled: false,
                    },
                },
            ]
        }
        Fault::CgnatRebind => {
            let at = active_start + (active_len / 2).max(Duration::from_secs(1));
            if at >= active_end {
                return Vec::new();
            }
            vec![ScheduledAction {
                at,
                action: SimAction::RebindViewer {
                    viewer_id: target_id,
                    new_port: 55_555,
                },
            }]
        }
        Fault::Contention => {
            let start = duration / 4;
            let end = (duration * 6) / 10;
            vec![
                ScheduledAction {
                    at: start,
                    action: SimAction::SetHostUplinkRate((uplink_mbps * 0.45).max(5.0)),
                },
                ScheduledAction {
                    at: end,
                    action: SimAction::SetHostUplinkRate(uplink_mbps),
                },
            ]
        }
        Fault::StarlinkHandoff => {
            let mut out = Vec::new();
            let mut t = Duration::from_secs(6);
            let handoff_delay_ms = host_uplink.base_delay_ms + 55.0;
            while t + Duration::from_secs(2) < duration {
                out.push(ScheduledAction {
                    at: t,
                    action: SimAction::SetHostUplinkDelayMs(handoff_delay_ms),
                });
                out.push(ScheduledAction {
                    at: t,
                    action: SimAction::SetHostUplinkLoss {
                        loss_rate: 0.15,
                        loss_burst_len: 3.0,
                    },
                });
                out.push(ScheduledAction {
                    at: t,
                    action: SimAction::SetHostDownlinkLoss {
                        loss_rate: 0.15,
                        loss_burst_len: 3.0,
                    },
                });
                out.push(ScheduledAction {
                    at: t + Duration::from_millis(400),
                    action: SimAction::SetHostUplinkDelayMs(host_uplink.base_delay_ms),
                });
                out.push(ScheduledAction {
                    at: t + Duration::from_millis(400),
                    action: SimAction::SetHostUplinkLoss {
                        loss_rate: host_uplink.loss_rate,
                        loss_burst_len: host_uplink.loss_burst_len,
                    },
                });
                out.push(ScheduledAction {
                    at: t + Duration::from_millis(400),
                    action: SimAction::SetHostDownlinkLoss {
                        loss_rate: host_downlink.loss_rate,
                        loss_burst_len: host_downlink.loss_burst_len,
                    },
                });
                t += Duration::from_secs(10);
            }
            out
        }
        Fault::Chaos => {
            let mut rng = StdRng::seed_from_u64(seed ^ 0xC4A0_550A);
            let mut out = Vec::new();
            let mut t = Duration::from_secs(4);
            let mut next_port = 52_000u16;
            while t + Duration::from_secs(4) < duration {
                let target_active = t >= active_start + Duration::from_secs(1)
                    && t + Duration::from_secs(2) < active_end;
                let kind = if target_active {
                    rng.gen_range(0..4)
                } else {
                    if rng.gen_bool(0.5) { 0 } else { 3 }
                };
                match kind {
                    0 => {
                        let dip = (uplink_mbps * rng.gen_range(0.35..0.60)).max(5.0);
                        out.push(ScheduledAction {
                            at: t,
                            action: SimAction::SetHostUplinkRate(dip),
                        });
                        out.push(ScheduledAction {
                            at: t + Duration::from_secs(3),
                            action: SimAction::SetHostUplinkRate(uplink_mbps),
                        });
                    }
                    1 => {
                        out.push(ScheduledAction {
                            at: t,
                            action: SimAction::SetViewerBlackout {
                                viewer_id: target_id.clone(),
                                blackout: true,
                            },
                        });
                        out.push(ScheduledAction {
                            at: t + Duration::from_millis(1_800),
                            action: SimAction::SetViewerBlackout {
                                viewer_id: target_id.clone(),
                                blackout: false,
                            },
                        });
                    }
                    2 => {
                        next_port = next_port.wrapping_add(1);
                        out.push(ScheduledAction {
                            at: t,
                            action: SimAction::RebindViewer {
                                viewer_id: target_id.clone(),
                                new_port: next_port,
                            },
                        });
                    }
                    _ => {
                        out.push(ScheduledAction {
                            at: t,
                            action: SimAction::SetHostUplinkLoss {
                                loss_rate: 0.06,
                                loss_burst_len: 2.5,
                            },
                        });
                        out.push(ScheduledAction {
                            at: t + Duration::from_secs(2),
                            action: SimAction::SetHostUplinkLoss {
                                loss_rate: host_uplink.loss_rate,
                                loss_burst_len: host_uplink.loss_burst_len,
                            },
                        });
                    }
                }
                t += Duration::from_secs(rng.gen_range(5..=8));
            }
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uplink_parses_and_canonicalizes() {
        let wp = Uplink::parse("wifi-policed-100m").unwrap();
        assert_eq!(wp.medium, LinkMedium::Wifi);
        assert_eq!(wp.queue, QueueMode::Policed);
        assert_eq!(wp.mbps, 100.0);
        let wp_model = wp.link_model();
        assert_eq!(wp_model.soft_buffer_ms, 2.5);
        assert_eq!(wp_model.max_buffer_ms, 2.5);
        assert!(wp_model.loss_rate > 0.0 && wp_model.loss_burst_len > 1.0);

        // Equivalent spellings canonicalize identically.
        assert_eq!(
            Uplink::parse("policed-100m").unwrap(),
            Uplink::parse("fiber-policed-100m").unwrap()
        );
        assert_eq!(
            Uplink::parse("cable-aqm-50m").unwrap().id(),
            Uplink::parse("cable-pie-50m").unwrap().id()
        );
        assert_eq!(
            Uplink::parse("300m").unwrap(),
            Uplink::parse("fiber-300m").unwrap()
        );
        assert_eq!(
            Bitrate::parse("4000k").unwrap(),
            Bitrate::parse("4m").unwrap()
        );
        assert_eq!(Load::parse("60%").unwrap(), Load::parse("3/5").unwrap());

        assert_eq!(Uplink::parse("3g-10m").unwrap().downlink_mbps(), 15.0);
        assert_eq!(
            Uplink::parse("starlink-20m").unwrap().downlink_mbps(),
            100.0
        );
        assert_eq!(
            Uplink::parse("vdsl-policed-20m").unwrap().link_model().mtu,
            1492
        );

        assert!(Uplink::parse("unknown-100m").is_err());
        assert!(Uplink::parse("100m-fiber").is_err());
    }

    #[test]
    fn isp_catalog_round_trips_and_covers_all_media() {
        let isps = Uplink::all();
        assert!(
            isps.len() >= 25,
            "expected comprehensive ISP catalog, got {}",
            isps.len()
        );
        for isp in &isps {
            let parsed =
                Uplink::parse(&isp.id()).unwrap_or_else(|e| panic!("failed {}: {e}", isp.id()));
            assert_eq!(parsed, *isp);
            assert!(isp.downlink_mbps() >= isp.mbps);
        }
        for &m in ALL_MEDIA {
            assert!(
                isps.iter().any(|u| u.medium == m),
                "missing medium {} in ISP catalog",
                m.id()
            );
        }
    }

    #[test]
    fn viewer_mix_parses_presets_and_composable_isp_transit() {
        assert_eq!(ViewerMix::parse("isp:4g-30m").unwrap().id(), "isp:4g-30m");
        assert_eq!(
            ViewerMix::parse("isp:fiber-100m@intl").unwrap().id(),
            "isp:fiber-100m@intl"
        );
        assert_eq!(
            ViewerMix::parse("isp:cable-50m@peering").unwrap().id(),
            "isp:cable-50m@peering"
        );
        assert!(ViewerMix::parse("diverse").is_ok());
        assert!(ViewerMix::parse("peering").is_ok());
        assert!(ViewerMix::parse("throttled").is_ok());
        assert!(ViewerMix::parse("mobile").is_ok());
        assert!(ViewerMix::parse("isp:4g-30m@mars").is_err());
    }

    #[test]
    fn empty_to_join_orders_waves_and_schedules_faults_inside_active_window() {
        let spec = ScenarioSpec {
            uplink: Uplink::default_spec(),
            bitrate: Bitrate::default_spec(),
            fps: 60,
            load: Load::FixedViewers(2),
            viewers: ViewerMix::Wired,
            churn: Churn::EmptyToJoin,
            fault: Fault::Blackout,
        };
        for secs in [5u64, 15] {
            let cfg = spec.build(Duration::from_secs(secs), 42, 32);
            let w1 = &cfg.viewers[0];
            let w2 = cfg.viewers.last().unwrap();
            assert!(w1.join_at < w1.leave_at.unwrap());
            assert!(w1.leave_at.unwrap() < w2.join_at);
            assert!(w2.join_at < cfg.duration);
            if secs == 15 {
                assert_eq!(cfg.actions.len(), 2);
                assert!(cfg.actions[0].at >= w2.join_at);
                assert!(cfg.actions[1].at <= cfg.duration);
            }
        }
    }

    #[test]
    fn diverse_viewer_mix_applies_deterministic_isp_variance() {
        let a = build_viewers(&ViewerMix::Diverse, 7, 42);
        let b = build_viewers(&ViewerMix::Diverse, 7, 42);
        let c = build_viewers(&ViewerMix::Diverse, 7, 99);
        assert_eq!(a.len(), 7);
        assert_eq!(a[0].downlink, b[0].downlink);
        assert_ne!(a[0].downlink, c[0].downlink);
        let mut groups: Vec<&str> = a.iter().map(|v| v.group.as_str()).collect();
        groups.sort_unstable();
        groups.dedup();
        assert_eq!(groups.len(), 7);
    }
}
