//! Configurable viewer churn and blackholed-handshake callback blocks.

mod dead_handshakes;

pub use dead_handshakes::DeadHandshakes;

use std::time::Duration;

use rand::rngs::StdRng;

use crate::engine::{Engine, Next, SimTime, ViewerSpec};
use crate::random::{Chance, LogNormal, Range, UsizeRange, Weighted};

use super::links::{Environment, sample_exp_dur, sample_viewer_spec};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArrivalRegime {
    Quiet = 0,
    Steady = 1,
    Surge = 2,
}

const REGIMES: [ArrivalRegime; 3] = [
    ArrivalRegime::Quiet,
    ArrivalRegime::Steady,
    ArrivalRegime::Surge,
];
const DWELL_MEAN_BOUNDS: [(f64, f64); 3] = [(8.0, 25.0), (15.0, 40.0), (2.0, 8.0)];

/// Configurable Markov-modulated viewer join/leave generator installing callbacks on [`Engine`].
#[derive(Debug, Clone)]
pub struct ViewerChurn {
    /// Network environment governing per-viewer link characteristics.
    pub env: Environment,
    /// Encoder video bitrate in Mbps used to size constrained downlinks.
    pub bitrate_mbps: f64,
    /// Maximum concurrent live viewers (`v0..`).
    pub max_viewers: usize,
    /// Probability that an Internet viewer gets a constrained downlink.
    pub constrained_prob: f64,
    /// RTCP uplink packet-loss scaling factor.
    pub rtcp_loss_scale: f64,
    /// Probability that a newly spawned viewer starts in a non-playing state.
    pub initial_bg_prob: f64,
    /// Forces every dynamic viewer to depart cleanly before `until`.
    pub drain_all: bool,
    /// Initial batch size spawned during startup `[0..2s)`.
    pub init_batch: UsizeRange,
    /// Mean inter-arrival time in steady regime (`None` chooses from `env` priors).
    pub steady_mean_s: Option<f64>,
    /// Probability of an individual arrival expanding into a `2..=6` burst.
    pub burst_prob: f64,
    /// Log-normal median viewer uptime in seconds.
    pub uptime_median_s: f64,
    /// Timestamp when Markov arrival waves begin.
    pub start_at: Duration,
    /// Cutoff timestamp after which no new regular viewers spawn or leave.
    pub until: Duration,
}

impl Default for ViewerChurn {
    fn default() -> Self {
        Self {
            env: Environment::Internet,
            bitrate_mbps: 10.0,
            max_viewers: 96,
            constrained_prob: 0.30,
            rtcp_loss_scale: 0.6,
            initial_bg_prob: 0.25,
            drain_all: false,
            init_batch: UsizeRange::new(1, 5),
            steady_mean_s: None,
            burst_prob: 0.30,
            uptime_median_s: 35.0,
            start_at: Duration::from_secs(2),
            until: Duration::from_secs(50),
        }
    }
}

impl ViewerChurn {
    /// Sets the network environment for generated viewer links.
    pub fn env(mut self, env: Environment) -> Self {
        self.env = env;
        self
    }

    /// Sets expected source stream bitrate in Mbps.
    pub fn bitrate_mbps(mut self, mbps: f64) -> Self {
        self.bitrate_mbps = mbps;
        self
    }

    /// Sets constrained downlink probability for Internet viewers.
    pub fn constrained_prob(mut self, p: f64) -> Self {
        self.constrained_prob = p;
        self
    }

    /// Sets uplink RTCP loss scaling factor.
    pub fn rtcp_loss_scale(mut self, scale: f64) -> Self {
        self.rtcp_loss_scale = scale;
        self
    }

    /// Sets probability of viewers joining with paused/audio-only/muted media.
    pub fn initial_bg_prob(mut self, p: f64) -> Self {
        self.initial_bg_prob = p;
        self
    }

    /// Configures whether all spawned viewers drain before `until`.
    pub fn drain_all(mut self, drain: bool) -> Self {
        self.drain_all = drain;
        self
    }

    /// Overrides the mean inter-arrival interval in seconds.
    pub fn steady_mean_s(mut self, secs: f64) -> Self {
        self.steady_mean_s = Some(secs.max(0.2));
        self
    }

    /// Sets probability of an arrival spawning a burst of `2..=6` viewers.
    pub fn burst_prob(mut self, p: f64) -> Self {
        self.burst_prob = p;
        self
    }

    /// Sets median viewer session uptime in seconds.
    pub fn uptime_median_s(mut self, secs: f64) -> Self {
        self.uptime_median_s = secs.max(1.0);
        self
    }

    /// Sets timestamp when Markov arrival waves start.
    pub fn start_at(mut self, at: Duration) -> Self {
        self.start_at = at;
        self
    }

    /// Stops viewer arrivals and constrains departures before `until`.
    pub fn until(mut self, until: Duration) -> Self {
        self.until = until;
        self
    }

    /// Registers viewer arrival and departure callbacks onto `sim`.
    pub fn install(&self, sim: &mut Engine) {
        let mut rng = sim.seed().stream("viewer_churn");
        let cfg = self.clone();
        let max_join = cfg
            .until
            .saturating_sub(Duration::from_secs(3))
            .max(cfg.start_at.saturating_add(Duration::from_millis(500)))
            .min(cfg.until);
        let max_leave = cfg.until.saturating_sub(Duration::from_millis(500));
        let steady_s = cfg.steady_mean_s.unwrap_or_else(|| {
            if cfg.env.is_lan() {
                Range::new(12.0, 35.0).sample(&mut rng)
            } else {
                Range::new(6.0, 22.0).sample(&mut rng)
            }
        });

        let mut next_idx = spawn_initial_batch(&mut rng, sim, &cfg, max_leave);
        let mut regime = REGIMES[UsizeRange::new(0, 2).sample(&mut rng)];
        let mut regime_until: Option<Duration> = None;
        let start_at = cfg.start_at;

        sim.schedule(SimTime::from_duration(start_at), move |w| {
            let now = w.now().to_duration();
            if now >= max_join {
                return Next::Done;
            }
            if regime_until.is_none_or(|until| now >= until) {
                if regime_until.is_some() {
                    regime = step_regime(&mut rng, regime);
                }
                let (lo, hi) = DWELL_MEAN_BOUNDS[regime as usize];
                let dwell_mean = Range::new(lo, hi).sample(&mut rng);
                let dwell = sample_exp_dur(&mut rng, dwell_mean)
                    .clamp(Duration::from_millis(1500), Duration::from_secs(45));
                regime_until = Some(now.saturating_add(dwell).min(max_join));
            }
            let cur_until = regime_until.unwrap_or(max_join);

            if regime == ArrivalRegime::Quiet {
                let wait = cur_until.saturating_sub(now).max(Duration::from_millis(1));
                return Next::At(w.now() + wait);
            }

            if w.viewers().count() < cfg.max_viewers {
                spawn_arrival_batch(
                    w,
                    &mut rng,
                    &cfg,
                    regime,
                    &mut next_idx,
                    max_join,
                    max_leave,
                );
            }

            let inter_s = if regime == ArrivalRegime::Surge {
                (steady_s * 0.25).max(1.2)
            } else {
                steady_s
            };
            Next::At(w.now() + sample_exp_dur(&mut rng, inter_s))
        });
    }
}

fn spawn_initial_batch(
    rng: &mut StdRng,
    sim: &mut Engine,
    cfg: &ViewerChurn,
    max_leave: Duration,
) -> usize {
    let mut next_idx = 0usize;
    let init_count = cfg.init_batch.sample(rng).min(cfg.max_viewers);
    let init_simultaneous = Chance::new(0.50).hit(rng);
    for _ in 0..init_count {
        let delay = if init_simultaneous {
            Duration::ZERO
        } else {
            Duration::from_millis(Range::new(0.0, 2_000.0).sample(rng).round() as u64)
                .min(cfg.until)
        };
        let (spec, leave_at) = build_viewer(rng, cfg, next_idx, delay, max_leave);
        next_idx += 1;
        let id = spec.id.clone();
        let mut spec_opt = Some(spec);
        sim.schedule(SimTime::from_duration(delay), move |w| {
            if let Some(spawned) = spec_opt.take() {
                w.spawn_viewer(spawned);
            }
            if let Some(leave_at) = leave_at {
                schedule_departure(w, &id, leave_at.saturating_sub(delay), true);
            }
            Next::Done
        });
    }
    next_idx
}

fn spawn_arrival_batch(
    w: &mut crate::engine::World,
    rng: &mut StdRng,
    cfg: &ViewerChurn,
    regime: ArrivalRegime,
    next_idx: &mut usize,
    max_join: Duration,
    max_leave: Duration,
) {
    let now = w.now().to_duration();
    let batch_size = if regime == ArrivalRegime::Surge || Chance::new(cfg.burst_prob).hit(rng) {
        UsizeRange::new(2, 6).sample(rng)
    } else {
        1
    };
    let same_ms = Chance::new(0.50).hit(rng);
    let mut live_count = w.viewers().count();
    for _ in 0..batch_size {
        if live_count >= cfg.max_viewers {
            break;
        }
        let jitter = if same_ms {
            Duration::ZERO
        } else {
            Duration::from_millis(Range::new(0.0, 80.0).sample(rng).round() as u64)
        };
        let spawn_at = now.saturating_add(jitter);
        if spawn_at > max_join {
            continue;
        }
        // ~10% of arrivals reconnect using an existing viewer id to test insert_viewer_session.
        let existing_id = if Chance::new(0.10).hit(rng) {
            let active = w.connected_viewers();
            (!active.is_empty())
                .then(|| active[UsizeRange::new(0, active.len() - 1).sample(rng)].to_owned())
        } else {
            None
        };
        let is_replace = existing_id.is_some();
        let (mut spec, leave_at) = build_viewer(rng, cfg, *next_idx, spawn_at, max_leave);
        let graceful = Chance::new(0.75).hit(rng);
        if let Some(id) = existing_id {
            spec.id = id;
        } else {
            *next_idx += 1;
            live_count += 1;
        }
        let id = spec.id.clone();
        if jitter.is_zero() {
            if is_replace {
                w.replace_viewer(spec);
            } else {
                w.spawn_viewer(spec);
            }
            if !is_replace && let Some(leave_at) = leave_at {
                schedule_departure(w, &id, leave_at.saturating_sub(spawn_at), graceful);
            }
        } else {
            w.after(jitter, move |w| {
                if is_replace {
                    w.replace_viewer(spec);
                } else {
                    w.spawn_viewer(spec);
                }
                if !is_replace && let Some(leave_at) = leave_at {
                    schedule_departure(w, &id, leave_at.saturating_sub(spawn_at), graceful);
                }
            });
        }
    }
}

fn build_viewer(
    rng: &mut StdRng,
    cfg: &ViewerChurn,
    idx: usize,
    join_at: Duration,
    max_leave: Duration,
) -> (ViewerSpec, Option<Duration>) {
    let spec = sample_viewer_spec(
        rng,
        idx,
        cfg.env,
        cfg.bitrate_mbps,
        cfg.constrained_prob,
        cfg.rtcp_loss_scale,
        cfg.initial_bg_prob,
    );
    let uptime_ms = if Chance::new(0.14).hit(rng) {
        Range::new(60.0, 450.0).sample(rng).round() as u64
    } else {
        (LogNormal::new(cfg.uptime_median_s, 1.05).sample(rng) * 1_000.0)
            .round()
            .max(1_000.0) as u64
    };
    let target_leave = join_at.saturating_add(Duration::from_millis(uptime_ms));
    if cfg.drain_all || target_leave < max_leave {
        let leave_at = target_leave
            .min(max_leave)
            .max(join_at.saturating_add(Duration::from_millis(60)));
        (spec, Some(leave_at))
    } else {
        (spec, None)
    }
}

fn schedule_departure(w: &mut crate::engine::World, id: &str, delay: Duration, graceful: bool) {
    let id = id.to_string();
    w.after(delay, move |w| {
        if graceful {
            w.close_viewer_graceful(&id);
        } else {
            w.disconnect_viewer(&id);
        }
    });
}

fn step_regime(rng: &mut StdRng, current: ArrivalRegime) -> ArrivalRegime {
    match current {
        ArrivalRegime::Quiet => {
            if Chance::new(0.65).hit(rng) {
                ArrivalRegime::Steady
            } else {
                ArrivalRegime::Surge
            }
        }
        ArrivalRegime::Steady => Weighted::new(&[
            (ArrivalRegime::Quiet, 35),
            (ArrivalRegime::Surge, 35),
            (ArrivalRegime::Steady, 30),
        ])
        .pick(rng),
        ArrivalRegime::Surge => {
            if Chance::new(0.75).hit(rng) {
                ArrivalRegime::Steady
            } else {
                ArrivalRegime::Quiet
            }
        }
    }
}
