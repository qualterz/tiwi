use super::*;

const MAX_TOTAL_VIEWERS: usize = 96;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Environment {
    Internet,
    LanEthernet,
    LanWifi5g,
}

impl Environment {
    fn as_str(self) -> &'static str {
        match self {
            Self::Internet => "internet",
            Self::LanEthernet => "lan_eth",
            Self::LanWifi5g => "lan_wifi5g",
        }
    }

    fn is_lan(self) -> bool {
        matches!(self, Self::LanEthernet | Self::LanWifi5g)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    Abort,
    Fail,
    Panic,
}

impl FailureKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Abort => "abort",
            Self::Fail => "fail",
            Self::Panic => "panic",
        }
    }
}

#[derive(Debug, Clone)]
pub struct SeedFailure {
    pub seed: u64,
    pub kind: FailureKind,
    pub elapsed_ms: Option<u64>,
    pub duration_secs: u64,
    pub reason: String,
    pub summary: Option<String>,
}

#[derive(Clone)]
pub struct RunConfig {
    pub trace: Option<Arc<TraceWriter>>,
    pub sample_interval: Duration,
    pub stop: Option<Arc<AtomicBool>>,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            trace: None,
            sample_interval: Duration::from_millis(100),
            stop: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArrivalRegime {
    Quiet,
    Steady,
    Surge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UplinkRegime {
    Nominal,
    Congested,
    Lossy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BitrateRegime {
    Idle,
    Nominal,
    Spike,
}

fn exp_ms(rng: &mut StdRng, mean_s: f64) -> f64 {
    sample_exponential(rng, mean_s) * 1_000.0
}

fn pick_active_viewer<'a>(
    rng: &mut StdRng,
    lifetimes: &'a [(String, u64, u64)],
    max_join_ms: u64,
    min_leave_ms: u64,
    exclude_healthy: bool,
) -> Option<&'a str> {
    let active: Vec<&str> = lifetimes
        .iter()
        .filter(|(id, join_ms, leave_ms)| {
            (!exclude_healthy || id != "healthy")
                && *join_ms <= max_join_ms
                && *leave_ms > min_leave_ms
        })
        .map(|(id, _, _)| id.as_str())
        .collect();
    (!active.is_empty()).then(|| active[rng.gen_range(0..active.len())])
}

struct Scenario {
    world: World,
    duration: Duration,
    faults_end_secs: u64,
    healthy_stays: bool,
    clean_window_end_secs: Option<u64>,
    expect_pli: bool,
}

fn sample_mtu(rng: &mut StdRng) -> Option<usize> {
    let p: f64 = rng.gen_range(0.0..1.0);
    if p < 0.70 {
        None // standard 1500
    } else if p < 0.85 {
        Some(1420) // PPPoE / VPN
    } else {
        Some(1280) // IPv6 min / tunnel
    }
}

/// Samples a viewer's asymmetric downlink & uplink from real-world link physics:
/// - LAN Ethernet: 0.5–2ms RTT, <0.5ms jitter, 0% loss, 500–900 Mbps, MTU 1500
/// - LAN 5 GHz Wi-Fi: 2–12ms RTT, 1–15ms log-normal jitter, 0–3% burst loss, 150–500 Mbps
/// - Internet (Fiber/Cable/4G/5G): 4–250ms log-normal RTT, shaper/AQM/policer, MTU 1500/1420/1280
fn sample_viewer_links(
    rng: &mut StdRng,
    env: Environment,
    bitrate_mbps: f64,
    constrained_prob: f64,
    rtcp_loss_scale: f64,
) -> (Link, Link) {
    match env {
        Environment::LanEthernet => {
            let base = rng.gen_range(0.5..=2.0);
            let cap = rng.gen_range(500.0..=900.0);
            let down = Link::new()
                .shaper(cap, 20.0)
                .delay_lognormal(base, 0.2, 0.35);
            let up = Link::new().delay_lognormal(base, 0.2, 0.35);
            (down, up)
        }
        Environment::LanWifi5g => {
            let base = rng.gen_range(2.0..=12.0);
            let cap = rng.gen_range(150.0..=500.0);
            let jitter_med = sample_lognormal(rng, 2.5, 0.6).clamp(0.5, 15.0);
            let mut down = Link::new()
                .shaper(cap, rng.gen_range(30.0..=100.0))
                .delay_lognormal(base, jitter_med, 0.65);
            if rng.gen_bool(0.45) {
                down = down.burst_loss(rng.gen_range(0.002..=0.03), rng.gen_range(1.5..=3.5));
            }
            let mut up = Link::new().delay_lognormal(base, jitter_med * 0.8, 0.6);
            if rtcp_loss_scale > 0.0 && rng.gen_bool(0.35) {
                up = up.burst_loss(rng.gen_range(0.002..=0.03), 2.0);
            }
            (down, up)
        }
        Environment::Internet => {
            let base_rtt_ms = sample_lognormal(rng, 22.0, 0.70).clamp(4.0, 250.0);
            let down_base = base_rtt_ms * rng.gen_range(0.45..=0.55);
            let up_base = (base_rtt_ms - down_base).max(2.0);
            let jitter_med = sample_lognormal(rng, 3.0, 0.65).clamp(0.5, 25.0);
            let jitter_sigma = rng.gen_range(0.35..=0.90);

            let mut downlink = Link::new()
                .delay_lognormal(down_base, jitter_med, jitter_sigma)
                .reorder(if rng.gen_bool(0.35) {
                    rng.gen_range(0.002..=0.03)
                } else {
                    0.0
                });
            if let Some(m) = sample_mtu(rng) {
                downlink = downlink.mtu(m);
            }
            if rng.gen_bool(constrained_prob) {
                let cap = bitrate_mbps * rng.gen_range(0.35..=0.85);
                downlink = match rng.gen_range(0..3) {
                    0 => downlink.shaper(cap, rng.gen_range(80.0..=260.0)),
                    1 => downlink.aqm(cap, 45.0, 160.0),
                    _ => downlink.policer(cap, rng.gen_range(24..=96) * 1024),
                };
                downlink =
                    downlink.burst_loss(rng.gen_range(0.01..=0.08), rng.gen_range(2.0..=4.5));
            } else if rng.gen_bool(0.55) {
                downlink =
                    downlink.burst_loss(rng.gen_range(0.001..=0.018), rng.gen_range(1.5..=3.0));
            }

            let up_loss = if rtcp_loss_scale > 0.0 && rng.gen_bool(0.65) {
                (rng.gen_range(0.01..=0.14) * rtcp_loss_scale).min(0.16)
            } else {
                0.0
            };
            let mut uplink = Link::new().delay_lognormal(up_base, jitter_med * 0.8, jitter_sigma);
            if up_loss > 0.0 {
                uplink = uplink.burst_loss(up_loss, rng.gen_range(1.5..=3.5));
            }
            (downlink, uplink)
        }
    }
}

fn sample_uplink_discipline(rng: &mut StdRng, mbps: f64) -> Link {
    match rng.gen_range(0..4) {
        0 => Link::new().shaper(mbps, rng.gen_range(40.0..=120.0)),
        1 => Link::new().shaper(mbps, rng.gen_range(250.0..=550.0)), // bufferbloat
        2 => {
            let max_q = rng.gen_range(60.0..=200.0);
            Link::new().aqm(mbps, max_q * 0.35, max_q)
        }
        _ => Link::new().policer(mbps, rng.gen_range(32..=128) * 1024),
    }
}

/// Generates viewer `(join_ms, leave_ms)` pairs via a Markov-modulated Compound Poisson process:
/// - Regimes switch between `Quiet`, `Steady`, and `Surge` with exponential dwell times.
/// - Each arrival event spawns a batch of `1..=6` viewers (exact same-ms or 0..80ms burst,
///   modeling simultaneous joins when a stream link is shared in chat).
/// - Session uptimes are heavy-tailed log-normal (plus short `<500ms` mid-handshake bouncers).
/// - Concurrency is uncapped here so real admission control (`max_uplink_mbps` / `max_peers`)
///   or real uplink congestion governs how many viewers are served.
fn sample_viewer_schedule(
    rng: &mut StdRng,
    env: Environment,
    faults_end_ms: u64,
    total_ms: u64,
    drain_all_viewers: bool,
) -> Vec<(u64, u64)> {
    let max_join_ms = faults_end_ms.saturating_sub(3_000).max(2_500);
    let max_leave_ms = faults_end_ms - 500;
    let steady_mean_s: f64 = if env.is_lan() {
        rng.gen_range(12.0..=35.0)
    } else {
        rng.gen_range(6.0..=22.0)
    };
    let burst_prob = rng.gen_range(0.15..=0.55);
    let uptime_median_s = rng.gen_range(15.0..=75.0);

    let mut out: Vec<(u64, u64)> = Vec::new();

    let push_viewer = |rng: &mut StdRng, out: &mut Vec<(u64, u64)>, join_ms: u64| {
        if out.len() >= MAX_TOTAL_VIEWERS || join_ms > max_join_ms {
            return;
        }
        let uptime_ms = if rng.gen_bool(0.14) {
            rng.gen_range(60..=450)
        } else {
            (sample_lognormal(rng, uptime_median_s, 1.05) * 1_000.0)
                .round()
                .max(1_000.0) as u64
        };
        let target_leave = join_ms.saturating_add(uptime_ms);
        let leave_ms = if drain_all_viewers || target_leave < max_leave_ms {
            target_leave.min(max_leave_ms).max(join_ms + 60)
        } else {
            total_ms
        };
        out.push((join_ms, leave_ms));
    };

    // Initial opening batch at t=0..2s (sometimes simultaneous at t=0)
    let init_batch = rng.gen_range(1usize..=5);
    let init_simultaneous = rng.gen_bool(0.50);
    for _ in 0..init_batch {
        let j = if init_simultaneous {
            0
        } else {
            rng.gen_range(0..=2_000)
        };
        push_viewer(rng, &mut out, j);
    }

    // Markov-modulated Compound Poisson arrivals across `Quiet / Steady / Surge` regimes
    let mut regime = match rng.gen_range(0..3) {
        0 => ArrivalRegime::Quiet,
        1 => ArrivalRegime::Steady,
        _ => ArrivalRegime::Surge,
    };
    let mut t_ms: u64 = 2_000;
    while t_ms <= max_join_ms && out.len() < MAX_TOTAL_VIEWERS {
        let dwell_mean_s = match regime {
            ArrivalRegime::Quiet => rng.gen_range(8.0..=25.0),
            ArrivalRegime::Steady => rng.gen_range(15.0..=40.0),
            ArrivalRegime::Surge => rng.gen_range(2.0..=8.0),
        };
        let dwell_ms = exp_ms(rng, dwell_mean_s).round().clamp(1_500.0, 45_000.0) as u64;
        let regime_end = (t_ms + dwell_ms).min(max_join_ms);

        match regime {
            ArrivalRegime::Quiet => {
                // No new arrivals during quiet window — allows natural drain toward 0 viewers.
            }
            ArrivalRegime::Steady | ArrivalRegime::Surge => {
                let inter_s = if regime == ArrivalRegime::Surge {
                    (steady_mean_s * 0.25).max(1.2)
                } else {
                    steady_mean_s
                };
                let mut cur = t_ms as f64;
                while out.len() < MAX_TOTAL_VIEWERS {
                    cur += exp_ms(rng, inter_s);
                    let batch_t = cur.round() as u64;
                    if batch_t > regime_end {
                        break;
                    }
                    let batch_size = if regime == ArrivalRegime::Surge || rng.gen_bool(burst_prob) {
                        rng.gen_range(2usize..=6)
                    } else {
                        1
                    };
                    let exact_same_ms = rng.gen_bool(0.50);
                    for _ in 0..batch_size {
                        let jitter = if exact_same_ms {
                            0
                        } else {
                            rng.gen_range(0..=80)
                        };
                        push_viewer(rng, &mut out, batch_t.saturating_add(jitter));
                    }
                }
            }
        }

        t_ms = regime_end + 1;
        regime = match regime {
            ArrivalRegime::Quiet => {
                if rng.gen_bool(0.65) {
                    ArrivalRegime::Steady
                } else {
                    ArrivalRegime::Surge
                }
            }
            ArrivalRegime::Steady => {
                let u: f64 = rng.gen_range(0.0..1.0);
                if u < 0.35 {
                    ArrivalRegime::Quiet
                } else if u < 0.70 {
                    ArrivalRegime::Surge
                } else {
                    ArrivalRegime::Steady
                }
            }
            ArrivalRegime::Surge => {
                if rng.gen_bool(0.75) {
                    ArrivalRegime::Steady
                } else {
                    ArrivalRegime::Quiet
                }
            }
        };
    }

    out
}

/// Builds a procedurally generated DST scenario from unified, zero-inflated statistical models
/// with physical & compute caps:
/// - Viewer topology: Markov-modulated Compound Poisson arrivals (simultaneous batches) +
///   heavy-tailed log-normal session uptimes
/// - Per-link priors: continuous log-normal RTT/jitter, Gilbert burst loss, shaper/AQM/policer/MTU
/// - Host uplink dynamics: 4-state Continuous-Time Markov Chain (Nominal/Congested/Lossy/Blackout)
/// - Point disturbances: zero-inflated independent Poisson processes (WouldBlock, NAT rebind,
///   viewer read stalls, dead handshakes)
/// - Media source: log-normal VBR frame variance + zero-inflated Poisson encoder stalls
fn build_scenario(duration: Duration, seed: u64, cfg: &RunConfig) -> Scenario {
    let mut rng = StdRng::seed_from_u64(derive_seed(seed, "scenario"));
    let total_secs = duration.as_secs().max(26);
    let duration = Duration::from_secs(total_secs);
    let faults_end_secs = total_secs - 10;
    let faults_end_ms = faults_end_secs * 1000;
    let total_ms = total_secs * 1000;

    let env = {
        let u: f64 = rng.gen_range(0.0..1.0);
        if u < 0.78 {
            Environment::Internet
        } else if u < 0.89 {
            Environment::LanEthernet
        } else {
            Environment::LanWifi5g
        }
    };
    let bitrates_kbps: &[u32] = if env.is_lan() {
        &[12_000, 18_000, 25_000, 35_000, 50_000]
    } else {
        &[4_000, 6_000, 8_000, 10_000, 12_000, 16_000, 20_000]
    };
    let max_spike_kbps: u32 = if env.is_lan() { 50_000 } else { 30_000 };
    let bitrate_kbps = bitrates_kbps[rng.gen_range(0..bitrates_kbps.len())];
    let bitrate_mbps = bitrate_kbps as f64 / 1000.0;
    let fps = if env.is_lan() || rng.gen_bool(0.75) {
        60
    } else {
        30
    };
    let pli_enabled = rng.gen_bool(0.55);

    // 1. Media source statistical model (VBR + zero-inflated Poisson encoder stalls)
    let vbr_sigma = if rng.gen_bool(0.20) {
        0.0
    } else {
        rng.gen_range(0.08..=0.40)
    };
    let mut source = Source::cbr(bitrate_kbps, fps)
        .keyframe_mult(rng.gen_range(4.5..=12.0))
        .vbr_sigma(vbr_sigma)
        .frame_jitter_ms(rng.gen_range(1.5..=9.0))
        .stall_stop_at(Duration::from_secs(faults_end_secs));
    if rng.gen_bool(0.55) {
        let mean_s = rng.gen_range(5.0..=45.0);
        let med_ms = rng.gen_range(80.0..=350.0);
        source = source.stall_poisson(
            Duration::from_secs_f64(mean_s),
            Duration::from_secs_f64(med_ms / 1000.0),
            0.60,
        );
    }
    if pli_enabled {
        source = source.pli_cooldown(Duration::from_secs(1));
    }

    // 2. Viewer topology: Compound Poisson arrivals + heavy-tailed uptime
    let drain_all_viewers = rng.gen_bool(0.25);
    let healthy_stays = !drain_all_viewers;

    let mut viewers: Vec<ViewerSpec> = Vec::new();
    let mut viewer_lifetimes: Vec<(String, u64, u64)> = Vec::new();

    let mut healthy_downlink = Link::new().delay_lognormal(8.0, 1.5, 0.45);
    if rng.gen_bool(0.30) {
        healthy_downlink = healthy_downlink.mtu(1280);
    }
    let mut healthy_spec = ViewerSpec::new("healthy")
        .join_at(Duration::ZERO)
        .downlink(healthy_downlink)
        .uplink(Link::new().delay_lognormal(8.0, 1.5, 0.45));
    let healthy_leave_ms = if drain_all_viewers {
        let leave_ms = rng.gen_range(4_000..=(faults_end_ms - 1_000));
        healthy_spec = healthy_spec.leave_at(Duration::from_millis(leave_ms));
        leave_ms
    } else {
        total_ms
    };
    viewers.push(healthy_spec);
    viewer_lifetimes.push(("healthy".into(), 0, healthy_leave_ms));

    let constrained_prob = rng.gen_range(0.15..=0.50);
    let rtcp_loss_scale = if rng.gen_bool(0.45) {
        rng.gen_range(0.3..=1.2)
    } else {
        0.0
    };
    let initial_bg_prob = if rng.gen_bool(0.65) {
        rng.gen_range(0.15..=0.55)
    } else {
        0.0
    };
    let schedule =
        sample_viewer_schedule(&mut rng, env, faults_end_ms, total_ms, drain_all_viewers);
    for (i, (join_ms, leave_ms)) in schedule.into_iter().enumerate() {
        let id = format!("v{i}");
        let (downlink, uplink) = sample_viewer_links(
            &mut rng,
            env,
            bitrate_mbps,
            constrained_prob,
            rtcp_loss_scale,
        );
        let initial_media = if initial_bg_prob > 0.0 && rng.gen_bool(initial_bg_prob) {
            sample_non_playing_media(&mut rng)
        } else {
            MediaState::PLAYING
        };
        let mut spec = ViewerSpec::new(id.clone())
            .initial_media(initial_media)
            .join_at(Duration::from_millis(join_ms))
            .downlink(downlink)
            .uplink(uplink);
        if leave_ms < total_ms {
            spec = spec.leave_at(Duration::from_millis(leave_ms));
        }
        viewer_lifetimes.push((id, join_ms, leave_ms));
        viewers.push(spec);
    }

    // Compute peak concurrency for clean/recovery uplink sizing
    let mut concurrency_events: Vec<(u64, i32)> =
        Vec::with_capacity(viewer_lifetimes.len() * 2 + 2);
    for &(_, join_ms, leave_ms) in &viewer_lifetimes {
        concurrency_events.push((join_ms, 1));
        concurrency_events.push((leave_ms, -1));
    }
    concurrency_events.push(((faults_end_secs + 1) * 1000, 1)); // +1 for "recovery"
    concurrency_events.sort_unstable();
    let (mut concurrent, mut peak_concurrent) = (0i32, 1usize);
    for (_, delta) in concurrency_events {
        concurrent += delta;
        peak_concurrent = peak_concurrent.max(concurrent.max(1) as usize);
    }

    let demand_mbps = bitrate_mbps * peak_concurrent.min(8) as f64;
    let clean_cap_mbps = (bitrate_mbps * peak_concurrent as f64 * 2.5).max(160.0);
    let clean_uplink = Link::new()
        .shaper(clean_cap_mbps, 60.0)
        .delay(if env.is_lan() { 1.0 } else { 5.0 });
    let clean_downlink = Link::new().delay(if env.is_lan() { 1.0 } else { 5.0 });

    // 3. Host base link priors (Internet vs LAN Ethernet / 5GHz Wi-Fi)
    let start_clean = rng.gen_bool(0.35);
    let base_mbps = match env {
        Environment::LanEthernet => rng.gen_range(500.0..=900.0),
        Environment::LanWifi5g => rng.gen_range(150.0..=500.0),
        Environment::Internet => {
            let base_headroom = if rng.gen_bool(0.45) {
                rng.gen_range(0.40..=0.95)
            } else {
                rng.gen_range(1.05..=2.20)
            };
            (demand_mbps * base_headroom).max(4.0)
        }
    };
    let nominal_uplink = match env {
        Environment::LanEthernet => {
            Link::new()
                .shaper(base_mbps, 20.0)
                .delay_lognormal(rng.gen_range(0.5..=2.0), 0.2, 0.35)
        }
        Environment::LanWifi5g => {
            let mut l = Link::new()
                .shaper(base_mbps, rng.gen_range(30.0..=100.0))
                .delay_lognormal(rng.gen_range(2.0..=12.0), rng.gen_range(1.0..=6.0), 0.65);
            if rng.gen_bool(0.40) {
                l = l.burst_loss(rng.gen_range(0.002..=0.03), rng.gen_range(1.5..=3.5));
            }
            l
        }
        Environment::Internet => {
            let mut l = sample_uplink_discipline(&mut rng, base_mbps).delay_lognormal(
                rng.gen_range(4.0..=20.0),
                rng.gen_range(1.5..=10.0),
                rng.gen_range(0.35..=0.95),
            );
            if let Some(m) = sample_mtu(&mut rng) {
                l = l.mtu(m);
            }
            if rng.gen_bool(0.45) {
                l = l.burst_loss(rng.gen_range(0.002..=0.04), rng.gen_range(1.5..=4.0));
            }
            if rng.gen_bool(0.35) {
                l = l.reorder(rng.gen_range(0.002..=0.03));
            }
            l
        }
    };

    let host_downlink = match env {
        Environment::LanEthernet => {
            Link::new().delay_lognormal(rng.gen_range(0.5..=2.0), 0.2, 0.35)
        }
        Environment::LanWifi5g => {
            Link::new().delay_lognormal(rng.gen_range(2.0..=12.0), rng.gen_range(1.0..=5.0), 0.6)
        }
        Environment::Internet => {
            let mut l = Link::new().delay_lognormal(
                rng.gen_range(4.0..=20.0),
                rng.gen_range(1.5..=10.0),
                rng.gen_range(0.35..=0.90),
            );
            if rtcp_loss_scale > 0.0 {
                l = l
                    .burst_loss(
                        (rng.gen_range(0.01..=0.12) * rtcp_loss_scale).min(0.16),
                        rng.gen_range(1.5..=4.0),
                    )
                    .reorder(rng.gen_range(0.002..=0.03));
            }
            l
        }
    };

    // Real admission control: ~50% of seeds configure `max_uplink_mbps` or `max_peers` so excess
    // viewers are rejected cleanly; the other ~50% leave it unset to stress unguarded oversubscription.
    let (max_peers, max_uplink_mbps) = if rng.gen_bool(0.50) {
        if rng.gen_bool(0.75) {
            (
                0usize,
                (base_mbps * rng.gen_range(0.80..=1.0)).max(bitrate_mbps * 2.0),
            )
        } else {
            (rng.gen_range(4usize..=12), 0.0)
        }
    } else {
        (0usize, 0.0)
    };

    let (init_uplink, init_downlink) = if start_clean {
        (clean_uplink.clone(), clean_downlink.clone())
    } else {
        (nominal_uplink.clone(), host_downlink.clone())
    };

    let run_meta_detail = format!(
        "env={} bitrate_kbps={} fps={} vbr_sigma={:.2} pli={} max_peers={} max_uplink_mbps={:.1} peak_viewers={} total_viewers={}",
        env.as_str(),
        bitrate_kbps,
        fps,
        vbr_sigma,
        pli_enabled,
        max_peers,
        max_uplink_mbps,
        peak_concurrent,
        viewers.len()
    );

    let mut world = World::new(duration, seed)
        .run_meta_detail(run_meta_detail)
        .trace(cfg.trace.clone(), cfg.sample_interval)
        .stop(cfg.stop.clone())
        .admission(max_peers, max_uplink_mbps)
        .source(source)
        .host_uplink(init_uplink)
        .host_downlink(init_downlink);

    for spec in viewers {
        world = world.add_viewer(spec);
    }

    // Zero-inflated Poisson unresponsive handshakes (>= 25s before end so reaping is guaranteed)
    if rng.gen_bool(0.70) {
        let max_dead_join_ms = (total_secs - 25) * 1000;
        let dead_mean_s = rng.gen_range(20.0..=65.0);
        let mut dead_t_ms = exp_ms(&mut rng, dead_mean_s);
        let mut dead_idx = 0usize;
        while (dead_t_ms as u64) <= max_dead_join_ms && dead_idx < 12 {
            world = world.add_viewer(
                ViewerSpec::new(format!("dead{dead_idx}"))
                    .join_at(Duration::from_millis(dead_t_ms as u64))
                    .blackholed_handshake(),
            );
            dead_idx += 1;
            dead_t_ms += exp_ms(&mut rng, dead_mean_s);
        }
    }

    let (clean_window_end_secs, regime_start_ms) = if start_clean {
        let end_secs = rng.gen_range(6..=8).min(faults_end_secs - 6);
        world = world
            .at(
                Duration::from_secs(end_secs),
                Action::SetHostUplink(nominal_uplink.clone()),
            )
            .at(
                Duration::from_secs(end_secs),
                Action::SetHostDownlink(host_downlink.clone()),
            );
        (healthy_stays.then_some(end_secs), end_secs * 1000)
    } else {
        (None, 1_000)
    };

    // 4. Host Uplink Continuous-Time Markov Chain (CTMC) across regimes + blackout excursions
    let allow_blackouts = rng.gen_bool(0.55);
    let allow_loss_regimes = rng.gen_bool(0.65);
    let nominal_dwell_mean_s = rng.gen_range(8.0..=35.0);
    let mut expect_pli = false;
    let mut regime = UplinkRegime::Nominal;
    let mut t_ms = regime_start_ms;
    while t_ms + 1_000 < faults_end_ms {
        let mean_dwell_s = match regime {
            UplinkRegime::Nominal => nominal_dwell_mean_s,
            UplinkRegime::Congested => rng.gen_range(3.0..=12.0),
            UplinkRegime::Lossy => rng.gen_range(2.0..=8.0),
        };
        let dwell_ms = exp_ms(&mut rng, mean_dwell_s)
            .round()
            .clamp(1_000.0, 40_000.0) as u64;
        let next_t = (t_ms + dwell_ms).min(faults_end_ms - 200);
        if next_t <= t_ms {
            break;
        }

        let next_regime = match regime {
            UplinkRegime::Nominal => {
                let u: f64 = rng.gen_range(0.0..1.0);
                if u >= 0.80 && allow_blackouts {
                    // Blackout excursion: cap at <= 3.5s (past ICE consent timeout, disconnect is expected).
                    let blk_ms = exp_ms(&mut rng, 2.0).round().clamp(1_200.0, 3_500.0) as u64;
                    let blk_end = (next_t + blk_ms).min(faults_end_ms - 200);
                    world = world
                        .at(Duration::from_millis(next_t), Action::SetHostBlackout(true))
                        .at(
                            Duration::from_millis(blk_end),
                            Action::SetHostBlackout(false),
                        );
                    if pli_enabled && healthy_stays && next_t >= 2_500 && blk_end - next_t >= 1_500
                    {
                        expect_pli = true;
                    }
                    t_ms = blk_end;
                    continue;
                } else if u < 0.50 || !allow_loss_regimes {
                    UplinkRegime::Congested
                } else {
                    UplinkRegime::Lossy
                }
            }
            UplinkRegime::Congested | UplinkRegime::Lossy => {
                if rng.gen_bool(0.75) {
                    UplinkRegime::Nominal
                } else if regime == UplinkRegime::Congested && allow_loss_regimes {
                    UplinkRegime::Lossy
                } else {
                    UplinkRegime::Congested
                }
            }
        };

        let at = Duration::from_millis(next_t);
        match next_regime {
            UplinkRegime::Nominal => {
                world = world.at(at, Action::SetHostUplink(nominal_uplink.clone()));
            }
            UplinkRegime::Congested => {
                let dip_mbps = (demand_mbps * rng.gen_range(0.25..=0.80)).clamp(2.5, base_mbps);
                if rng.gen_bool(0.45) {
                    world = world.at(
                        at,
                        Action::SetHostUplinkRate(RateLimit::shaper(
                            dip_mbps,
                            rng.gen_range(60.0..=180.0),
                        )),
                    );
                } else {
                    let mut cong_link = sample_uplink_discipline(&mut rng, dip_mbps)
                        .delay_lognormal(
                            rng.gen_range(10.0..=25.0),
                            rng.gen_range(4.0..=14.0),
                            rng.gen_range(0.5..=1.0),
                        )
                        .burst_loss(rng.gen_range(0.005..=0.04), rng.gen_range(1.5..=3.5));
                    if let Some(m) = nominal_uplink.mtu {
                        cong_link = cong_link.mtu(m);
                    }
                    world = world.at(at, Action::SetHostUplink(cong_link));
                }
            }
            UplinkRegime::Lossy => {
                world = world.at(
                    at,
                    Action::SetHostUplinkLoss(Loss::Burst {
                        rate: rng.gen_range(0.03..=0.20),
                        mean_len: rng.gen_range(2.0..=5.5),
                    }),
                );
            }
        }
        regime = next_regime;
        t_ms = next_t;
    }

    // 5. Zero-inflated dynamic source bitrate (sometimes static, sometimes spiking/step-changing)
    if rng.gen_bool(0.55) {
        let init_mean = rng.gen_range(8.0..=25.0);
        let mut src_t = regime_start_ms as f64 + exp_ms(&mut rng, init_mean);
        let mut state = BitrateRegime::Nominal;
        while (src_t as u64) + 1_500 < faults_end_ms {
            let at_ms = src_t as u64;
            state = match state {
                BitrateRegime::Idle => {
                    if rng.gen_bool(0.45) {
                        BitrateRegime::Spike
                    } else {
                        BitrateRegime::Nominal
                    }
                }
                BitrateRegime::Spike => {
                    if rng.gen_bool(0.75) {
                        BitrateRegime::Nominal
                    } else {
                        BitrateRegime::Idle
                    }
                }
                BitrateRegime::Nominal => {
                    if rng.gen_bool(0.50) {
                        BitrateRegime::Idle
                    } else {
                        BitrateRegime::Spike
                    }
                }
            };
            let mult = match state {
                BitrateRegime::Idle => rng.gen_range(0.15..=0.45),
                BitrateRegime::Spike => rng.gen_range(1.25..=1.75),
                BitrateRegime::Nominal => 1.0,
            };
            let next_kbps =
                ((bitrate_kbps as f64 * mult).round() as u32).clamp(500, max_spike_kbps);
            world = world.at(
                Duration::from_millis(at_ms),
                Action::SetSourceBitrate(next_kbps),
            );
            let dwell_mean_s = match state {
                BitrateRegime::Spike => rng.gen_range(2.0..=6.0),
                BitrateRegime::Idle => rng.gen_range(4.0..=14.0),
                BitrateRegime::Nominal => rng.gen_range(8.0..=24.0),
            };
            src_t += exp_ms(&mut rng, dwell_mean_s).clamp(1_200.0, 30_000.0);
        }
    }

    // 5b. Zero-inflated dynamic host downlink (RTCP/NACK/PLI return-path loss & delay bursts)
    if rng.gen_bool(0.50) {
        let dl_mean_s = rng.gen_range(15.0..=55.0);
        let mut dl_t = regime_start_ms as f64 + exp_ms(&mut rng, dl_mean_s);
        while (dl_t as u64) + 1_500 < faults_end_ms {
            let start_ms = dl_t as u64;
            let dur_ms = sample_lognormal(&mut rng, 2_500.0, 0.55).clamp(800.0, 8_000.0) as u64;
            let end_ms = (start_ms + dur_ms).min(faults_end_ms - 200);
            let degraded_dl = Link::new()
                .delay_lognormal(
                    rng.gen_range(15.0..=60.0),
                    rng.gen_range(5.0..=25.0),
                    rng.gen_range(0.5..=1.0),
                )
                .burst_loss(rng.gen_range(0.05..=0.20), rng.gen_range(2.0..=5.0))
                .reorder(rng.gen_range(0.005..=0.04));
            world = world
                .at(
                    Duration::from_millis(start_ms),
                    Action::SetHostDownlink(degraded_dl),
                )
                .at(
                    Duration::from_millis(end_ms),
                    Action::SetHostDownlink(host_downlink.clone()),
                );
            dl_t = end_ms as f64 + exp_ms(&mut rng, dl_mean_s);
        }
    }

    // 5c. Zero-inflated independent Poisson point processes: WouldBlock, NAT rebinds, read stalls
    if rng.gen_bool(0.50) {
        let wb_mean_s = rng.gen_range(12.0..=60.0);
        let mut wb_t = regime_start_ms as f64 + exp_ms(&mut rng, wb_mean_s);
        while (wb_t as u64) + 1_500 < faults_end_ms {
            let start_ms = wb_t as u64;
            let dur_ms = (sample_lognormal(&mut rng, 1_500.0, 0.45)).clamp(500.0, 3_500.0) as u64;
            let end_ms = (start_ms + dur_ms).min(faults_end_ms - 200);
            let prob = rng.gen_range(0.15..=0.55);
            world = world
                .at(
                    Duration::from_millis(start_ms),
                    Action::SetHostWouldBlock(prob),
                )
                .at(
                    Duration::from_millis(end_ms),
                    Action::SetHostWouldBlock(0.0),
                );
            wb_t = end_ms as f64 + exp_ms(&mut rng, wb_mean_s);
        }
    }

    if rng.gen_bool(0.65) {
        let rebind_mean_s = rng.gen_range(10.0..=55.0);
        let mut rb_t = regime_start_ms as f64 + exp_ms(&mut rng, rebind_mean_s);
        while (rb_t as u64) + 500 < faults_end_ms {
            let at_ms = rb_t as u64;
            if let Some(target) =
                pick_active_viewer(&mut rng, &viewer_lifetimes, at_ms, at_ms + 500, false)
            {
                let new_port = rng.gen_range(45_000..=59_000);
                world = world.at(
                    Duration::from_millis(at_ms),
                    Action::RebindViewer {
                        id: target.to_string(),
                        new_port,
                    },
                );
            }
            rb_t += exp_ms(&mut rng, rebind_mean_s);
        }
    }

    if rng.gen_bool(0.60) {
        let stall_mean_s = rng.gen_range(12.0..=55.0);
        let mut st_t = regime_start_ms as f64 + exp_ms(&mut rng, stall_mean_s);
        while (st_t as u64) + 2_000 < faults_end_ms {
            let start_ms = st_t as u64;
            let roll: f64 = rng.gen_range(0.0..1.0);
            let (mode, dur_ms, deep_freeze) = if roll < 0.45 {
                let d = sample_lognormal(&mut rng, 1_400.0, 0.45).clamp(400.0, 3_000.0) as u64;
                (ViewerStall::ReadOnly, d, false)
            } else if roll < 0.85 {
                let d = sample_lognormal(&mut rng, 3_200.0, 0.55).clamp(1_000.0, 8_000.0) as u64;
                (ViewerStall::Frozen, d, false)
            } else {
                // Deep freeze / laptop sleep: long enough to cross ICE consent timeout
                let d = rng.gen_range(15_000..=35_000);
                (ViewerStall::Frozen, d, true)
            };
            let end_ms = (start_ms + dur_ms).min(faults_end_ms - 200);
            if let Some(target) = pick_active_viewer(
                &mut rng,
                &viewer_lifetimes,
                start_ms.saturating_sub(1_000),
                start_ms + 1_500,
                deep_freeze && healthy_stays,
            ) {
                world = world
                    .at(
                        Duration::from_millis(start_ms),
                        Action::SetViewerStall {
                            id: target.to_string(),
                            stall: mode,
                        },
                    )
                    .at(
                        Duration::from_millis(end_ms),
                        Action::SetViewerStall {
                            id: target.to_string(),
                            stall: ViewerStall::None,
                        },
                    );
            }
            st_t = end_ms as f64 + exp_ms(&mut rng, stall_mean_s);
        }
    }

    // 5d. Procedural combinations of {video, audio} pauses over real "player" data channel
    world = schedule_procedural_pauses(
        world,
        &mut rng,
        &viewer_lifetimes,
        regime_start_ms,
        faults_end_ms,
    );

    // 6. Clear all host faults and resume active viewers at `faults_end_secs`, then spawn `"recovery"`.
    let clear_at = Duration::from_secs(faults_end_secs);
    for (id, _, leave_ms) in &viewer_lifetimes {
        if *leave_ms > faults_end_ms {
            world = world.at(
                clear_at,
                Action::SetViewerMedia {
                    id: id.clone(),
                    media: MediaState::PLAYING,
                },
            );
        }
    }
    world = world
        .at(clear_at, Action::SetSourceBitrate(bitrate_kbps))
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

fn sample_non_playing_media(rng: &mut StdRng) -> MediaState {
    let p: f64 = rng.gen_range(0.0..1.0);
    if p < 0.55 {
        MediaState::AUDIO_ONLY
    } else if p < 0.85 {
        MediaState::PAUSED
    } else {
        MediaState::VIDEO_ONLY
    }
}

fn schedule_procedural_pauses(
    mut world: World,
    rng: &mut StdRng,
    viewer_lifetimes: &[(String, u64, u64)],
    regime_start_ms: u64,
    faults_end_ms: u64,
) -> World {
    if !rng.gen_bool(0.75) {
        return world;
    }

    // Pre-ChannelOpen startup transitions (exercises `pending_media` flush on ChannelOpen).
    for (id, join_ms, leave_ms) in viewer_lifetimes {
        if id != "healthy"
            && *join_ms >= regime_start_ms
            && *join_ms + 300 < (*leave_ms).min(faults_end_ms)
            && rng.gen_bool(0.30)
        {
            world = world.at(
                Duration::from_millis(*join_ms + rng.gen_range(10..=140)),
                Action::SetViewerMedia {
                    id: id.clone(),
                    media: MediaState::ALL[rng.gen_range(0..MediaState::ALL.len())],
                },
            );
        }
    }

    // Per-viewer procedural Markov walks over all 4 `(video, audio)` states & dwell scales.
    for (id, join_ms, leave_ms) in viewer_lifetimes {
        let win_end = (*leave_ms).min(faults_end_ms.saturating_sub(500));
        let mut t = (*join_ms + 300).max(regime_start_ms);
        if t + 1_200 >= win_end {
            continue;
        }
        let walk_prob = if id == "healthy" { 0.35 } else { 0.55 };
        if !rng.gen_bool(walk_prob) {
            continue;
        }
        let episode_mean_s = rng.gen_range(8.0..=30.0);
        t += (exp_ms(rng, episode_mean_s) * 0.5).round() as u64;
        let mut cur = MediaState::PLAYING;
        while t + 400 < win_end {
            let steps = rng.gen_range(1usize..=4);
            for _ in 0..steps {
                if t + 200 >= win_end {
                    break;
                }
                let candidates: Vec<MediaState> =
                    MediaState::ALL.into_iter().filter(|&m| m != cur).collect();
                cur = candidates[rng.gen_range(0..candidates.len())];
                world = world.at(
                    Duration::from_millis(t),
                    Action::SetViewerMedia {
                        id: id.clone(),
                        media: cur,
                    },
                );
                let dwell_ms = match rng.gen_range(0..10) {
                    0..=2 => rng.gen_range(80..=700), // sub-keyframe bounce
                    3..=6 => sample_lognormal(rng, 2_800.0, 0.55).clamp(900.0, 7_500.0) as u64,
                    _ => rng.gen_range(8_000..=22_000),
                };
                t = t.saturating_add(dwell_ms);
            }
            // Usually return to PLAYING between episodes; departing non-healthy viewers can stay paused.
            if (id == "healthy" || rng.gen_bool(0.75)) && cur != MediaState::PLAYING && t < win_end
            {
                cur = MediaState::PLAYING;
                world = world.at(
                    Duration::from_millis(t),
                    Action::SetViewerMedia {
                        id: id.clone(),
                        media: cur,
                    },
                );
            }
            t += exp_ms(rng, episode_mean_s).round() as u64;
        }
    }

    // Coordinated multi-viewer transitions (all audio-only, all paused, or mixed partition).
    if rng.gen_bool(0.55) {
        let mut st = regime_start_ms + rng.gen_range(1_000..=6_000);
        for _ in 0..rng.gen_range(1usize..=3) {
            let dur_ms = rng.gen_range(500..=6_000);
            let end_ms = st + dur_ms;
            if end_ms + 500 >= faults_end_ms {
                break;
            }
            let include_healthy = rng.gen_bool(0.40);
            let targets: Vec<&str> = viewer_lifetimes
                .iter()
                .filter(|(id, join_ms, leave_ms)| {
                    (include_healthy || id != "healthy")
                        && *join_ms + 400 <= st
                        && *leave_ms > end_ms + 400
                })
                .map(|(id, _, _)| id.as_str())
                .collect();
            if targets.len() >= 2 {
                let mode = rng.gen_range(0..3);
                for id in &targets {
                    let media = match mode {
                        0 => MediaState::AUDIO_ONLY,
                        1 => MediaState::PAUSED,
                        _ => sample_non_playing_media(rng),
                    };
                    world = world
                        .at(
                            Duration::from_millis(st + rng.gen_range(0..=250)),
                            Action::SetViewerMedia {
                                id: (*id).to_string(),
                                media,
                            },
                        )
                        .at(
                            Duration::from_millis(end_ms + rng.gen_range(0..=400)),
                            Action::SetViewerMedia {
                                id: (*id).to_string(),
                                media: MediaState::PLAYING,
                            },
                        );
                }
            }
            st = end_ms + rng.gen_range(4_000..=18_000);
        }
    }

    world
}

fn check_recovery_viewer(
    errs: &mut Vec<String>,
    viewer: &ViewerReport,
    label: &str,
    start: Duration,
    end: Duration,
) {
    if !(viewer.connected && viewer.survived) {
        errs.push(format!(
            "{label} viewer dropped (conn={}, surv={})",
            viewer.connected, viewer.survived
        ));
    }
    let window = viewer.window(start, end);
    // An undetermined figure must never be compared against a threshold, because doing so
    // either passes a broken viewer or blames the viewer for a DST bug.
    if window.undetermined {
        errs.push(format!(
            "{label} window decodability undetermined (no expected frame index recorded)"
        ));
    } else if window.decodable_frame_pct < 80.0 {
        // Late/duplicate decodes are ordinary delivery behaviour and must not fail a run on
        // their own, but they explain a low figure, so they ride along as context.
        let anomaly = if window.overcount {
            format!(", late/duplicate decodes: {}", window.late_or_duplicate)
        } else {
            String::new()
        };
        errs.push(format!(
            "{label} window decodable={:.1}% < 80.0% (frames awaiting keyframe: {}{anomaly})",
            window.decodable_frame_pct, viewer.frames_blocked_awaiting_kf
        ));
    }
    if !window.e2e_p95_ms.is_some_and(|ms| ms < 450) {
        errs.push(format!(
            "{} >= 450ms",
            match window.e2e_p95_ms {
                Some(ms) => format!("{label} window e2e_p95={ms}ms"),
                // No samples means no measured latency, which is a stall, not a fast stream.
                None => format!("{label} window has no e2e latency samples"),
            }
        ));
    }
}

pub fn run_seed(
    seed: u64,
    duration: Duration,
    sim_secs_done: &std::sync::atomic::AtomicU64,
    cfg: &RunConfig,
) -> Result<(), SeedFailure> {
    let Scenario {
        world,
        duration,
        faults_end_secs,
        healthy_stays,
        clean_window_end_secs,
        expect_pli,
    } = build_scenario(duration, seed, cfg);

    let duration_secs = duration.as_secs();

    let record_end = |elapsed_ms: u64, target: &str, detail: &str| {
        if let Some(trace) = &cfg.trace {
            let _ = trace.write_event(seed, elapsed_ms, "run_end", Some(target), detail);
        }
    };

    let report = match world.run_checked(|live| {
        sim_secs_done.fetch_add(1, AtomicOrdering::Relaxed);
        if !live.cleanup_ok {
            return Err("cleanup_ok=false (viewer/counter/addr leak)".to_string());
        }
        if live.unreaped_dead_handshakes != 0 {
            return Err(format!(
                "unreaped_dead_handshakes={}",
                live.unreaped_dead_handshakes
            ));
        }
        if live.mtu_drops != 0 {
            return Err(format!("mtu_drops={}", live.mtu_drops));
        }
        if healthy_stays && live.t_secs >= 3 && !live.viewer_alive("healthy") {
            return Err("healthy viewer dropped".to_string());
        }
        if live.t_secs >= faults_end_secs + 3 && !live.viewer_alive("recovery") {
            return Err("recovery viewer dropped".to_string());
        }
        if let Some(end_secs) = clean_window_end_secs
            && live.t_secs == end_secs
            && let Some(window) = live.viewer_window("healthy", 3, end_secs)
        {
            if window.undetermined {
                return Err(format!(
                    "healthy baseline window (3..{end_secs}s) decodability undetermined (no expected frame index recorded)"
                ));
            }
            if window.decodable_frame_pct < 95.0 {
                let anomaly = if window.overcount {
                    format!(", late/duplicate decodes: {}", window.late_or_duplicate)
                } else {
                    String::new()
                };
                return Err(format!(
                    "healthy baseline window (3..{end_secs}s) decodable={:.1}% < 95.0%{anomaly}",
                    window.decodable_frame_pct
                ));
            }
            if !window.e2e_p95_ms.is_some_and(|ms| ms < 450) {
                return Err(match window.e2e_p95_ms {
                    Some(ms) => format!(
                        "healthy baseline window (3..{end_secs}s) e2e_p95={ms}ms >= 450ms"
                    ),
                    None => format!(
                        "healthy baseline window (3..{end_secs}s) has no e2e latency samples"
                    ),
                });
            }
        }
        Ok(())
    }) {
        Ok(report) if report.stopped => {
            record_end(
                report.duration.as_millis() as u64,
                "interrupt",
                "interrupted (seed not resumable; rerun with --seed <n>)",
            );
            return Ok(());
        }
        Ok(report) => report,
        Err(boxed) => {
            let (reason, report) = *boxed;
            let elapsed_ms = report.duration.as_millis() as u64;
            record_end(elapsed_ms, FailureKind::Abort.as_str(), &reason);
            return Err(SeedFailure {
                seed,
                kind: FailureKind::Abort,
                elapsed_ms: Some(elapsed_ms),
                duration_secs,
                reason,
                summary: Some(report.summary()),
            });
        }
    };

    let elapsed_ms = report.duration.as_millis() as u64;
    let recovery = report.viewer("recovery");
    let recovery_check_start = Duration::from_secs(faults_end_secs + 5);

    let mut errs = Vec::new();
    if !report.cleanup_ok {
        errs.push("final cleanup_ok=false (viewer/counter/addr/pacer leak)".to_string());
    }
    check_recovery_viewer(
        &mut errs,
        recovery,
        "recovery",
        recovery_check_start,
        duration,
    );
    if recovery.audio_delivery_pct < 80.0 {
        errs.push(format!(
            "recovery audio={:.1}% < 80.0%",
            recovery.audio_delivery_pct
        ));
    }
    if healthy_stays {
        check_recovery_viewer(
            &mut errs,
            report.viewer("healthy"),
            "healthy recovery",
            recovery_check_start,
            duration,
        );
    }
    if expect_pli && report.relay_plis == 0 {
        errs.push("expected relay_plis > 0 after blackout with PLI enabled".to_string());
    }
    if errs.is_empty() {
        record_end(elapsed_ms, "ok", "");
        Ok(())
    } else {
        let reason = errs.join("; ");
        record_end(elapsed_ms, FailureKind::Fail.as_str(), &reason);
        Err(SeedFailure {
            seed,
            kind: FailureKind::Fail,
            elapsed_ms: Some(elapsed_ms),
            duration_secs,
            reason,
            summary: Some(report.summary()),
        })
    }
}
