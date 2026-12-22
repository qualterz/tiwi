use std::time::Duration;

use rand::rngs::StdRng;

use crate::engine::{Engine, Link, Next, SimTime, World};
use crate::random::{Chance, Range, UsizeRange};

use super::super::links::{sample_exp_dur, sample_uplink_discipline};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UplinkRegime {
    Nominal,
    Congested,
    Lossy,
}

/// Configurable Markov host uplink congestion, burst loss, and blackout injector.
#[derive(Debug, Clone)]
pub struct UplinkFaults {
    /// Baseline uplink configuration restored when returning to `Nominal` regime.
    pub nominal: Link,
    /// Host nominal capacity ceiling in Mbps.
    pub base_mbps: f64,
    /// Aggregate stream demand in Mbps used to compute congested dips.
    pub demand_mbps: f64,
    /// Allow brief bidirectional host blackouts.
    pub allow_blackouts: bool,
    /// Allow burst loss regimes.
    pub allow_loss: bool,
    /// Minimum blackout duration in seconds when blackouts are enabled.
    pub blackout_min_s: f64,
    /// Maximum blackout duration in seconds when blackouts are enabled.
    pub blackout_max_s: f64,
    /// Whether the first uplink transition fires immediately (0..500 ms after `start_at`).
    pub start_immediate: bool,
    /// Mean dwell time in seconds while in `Nominal` regime.
    pub nominal_dwell_s: f64,
    /// Earliest timestamp when faults begin.
    pub start_at: Duration,
    /// Cutoff timestamp when all uplink faults stop.
    pub until: Duration,
}

impl Default for UplinkFaults {
    fn default() -> Self {
        Self {
            nominal: Link::new().shaper(25.0, 80.0).delay(10.0),
            base_mbps: 25.0,
            demand_mbps: 25.0,
            allow_blackouts: true,
            allow_loss: true,
            blackout_min_s: 1.2,
            blackout_max_s: 3.5,
            start_immediate: false,
            nominal_dwell_s: 16.0,
            start_at: Duration::from_secs(3),
            until: Duration::from_secs(50),
        }
    }
}

impl UplinkFaults {
    /// Sets the nominal uplink link restored between fault episodes.
    pub fn nominal(mut self, link: Link) -> Self {
        self.nominal = link;
        self
    }

    /// Sets host capacity ceiling and estimated peak viewer demand in Mbps.
    pub fn capacity_mbps(mut self, base_mbps: f64, demand_mbps: f64) -> Self {
        self.base_mbps = base_mbps.max(2.5);
        self.demand_mbps = demand_mbps.max(1.0);
        self
    }

    /// Enables or disables host blackouts.
    pub fn allow_blackouts(mut self, allow: bool) -> Self {
        self.allow_blackouts = allow;
        self
    }

    /// Enables or disables uplink burst-loss episodes.
    pub fn allow_loss(mut self, allow: bool) -> Self {
        self.allow_loss = allow;
        self
    }

    /// Sets the clamped `[min_s, max_s]` blackout duration range in seconds (`min_s >= 0.5`).
    pub fn blackout_range_s(mut self, min_s: f64, max_s: f64) -> Self {
        let min_s = min_s.max(0.5);
        self.blackout_min_s = min_s;
        self.blackout_max_s = max_s.max(min_s);
        self
    }

    /// Controls whether the first uplink fault fires within `0..=500ms` of `start_at`.
    pub fn start_immediate(mut self, enabled: bool) -> Self {
        self.start_immediate = enabled;
        self
    }

    /// Sets mean dwell time in `Nominal` mode in seconds.
    pub fn nominal_dwell_s(mut self, secs: f64) -> Self {
        self.nominal_dwell_s = secs.max(1.0);
        self
    }

    /// Restricts uplink fault transitions to `[start, until)`.
    pub fn between(mut self, start: Duration, until: Duration) -> Self {
        self.start_at = start;
        self.until = until;
        self
    }

    /// Registers Markov uplink impairment callbacks onto `sim`.
    pub fn install(&self, sim: &mut Engine) {
        let mut rng = sim.seed().stream("uplink_faults");
        let cfg = self.clone();
        let mut regime = UplinkRegime::Nominal;
        let first_wait = if cfg.start_immediate {
            Duration::from_millis(UsizeRange::new(0, 500).sample(&mut rng) as u64)
        } else {
            next_uplink_dwell(&mut rng, regime, cfg.nominal_dwell_s)
        };
        let first_at = cfg.start_at.saturating_add(first_wait);

        sim.schedule(SimTime::from_duration(first_at), move |w| {
            let now = w.now().to_duration();
            let guard_end = cfg.until.saturating_sub(Duration::from_millis(200));
            if now >= guard_end {
                return Next::Done;
            }
            if regime == UplinkRegime::Nominal {
                let roll = Range::new(0.0, 1.0).sample(&mut rng);
                if roll >= 0.80
                    && cfg.allow_blackouts
                    && let Some(wait) = trigger_uplink_blackout(w, &cfg, &mut rng, guard_end)
                {
                    return Next::At(w.now() + wait);
                }
                regime = if roll < 0.50 || !cfg.allow_loss {
                    UplinkRegime::Congested
                } else {
                    UplinkRegime::Lossy
                };
            } else if !cfg.allow_loss || Chance::new(0.75).hit(&mut rng) {
                regime = UplinkRegime::Nominal;
            } else if regime == UplinkRegime::Congested {
                regime = UplinkRegime::Lossy;
            } else {
                regime = UplinkRegime::Congested;
            }

            apply_uplink_regime(w, &cfg, &mut rng, regime);
            Next::At(w.now() + next_uplink_dwell(&mut rng, regime, cfg.nominal_dwell_s))
        });
    }
}

fn trigger_uplink_blackout(
    w: &mut World,
    cfg: &UplinkFaults,
    rng: &mut StdRng,
    guard_end: Duration,
) -> Option<Duration> {
    let now = w.now().to_duration();
    let min_s = cfg.blackout_min_s.max(0.5);
    let max_s = cfg.blackout_max_s.max(min_s);
    let blk_dur = sample_exp_dur(rng, (min_s + max_s) * 0.5)
        .clamp(
            Duration::from_secs_f64(min_s),
            Duration::from_secs_f64(max_s),
        )
        .min(guard_end.saturating_sub(now));
    if blk_dur < Duration::from_millis(500) {
        return None;
    }
    w.set_host_blackout(true);
    w.after(blk_dur, |w| w.set_host_blackout(false));
    let next_dwell = next_uplink_dwell(rng, UplinkRegime::Nominal, cfg.nominal_dwell_s);
    Some(blk_dur.saturating_add(next_dwell))
}

fn next_uplink_dwell(rng: &mut StdRng, regime: UplinkRegime, nominal_dwell_s: f64) -> Duration {
    let mean_s = match regime {
        UplinkRegime::Nominal => nominal_dwell_s,
        UplinkRegime::Congested => Range::new(3.0, 12.0).sample(rng),
        UplinkRegime::Lossy => Range::new(2.0, 8.0).sample(rng),
    };
    sample_exp_dur(rng, mean_s).clamp(Duration::from_secs(1), Duration::from_secs(40))
}

fn apply_uplink_regime(w: &mut World, cfg: &UplinkFaults, rng: &mut StdRng, regime: UplinkRegime) {
    match regime {
        UplinkRegime::Nominal => w.set_host_uplink(cfg.nominal.clone()),
        UplinkRegime::Congested => {
            let dip = (cfg.demand_mbps * Range::new(0.25, 0.80).sample(rng))
                .clamp(2.5, cfg.base_mbps.max(2.5));
            if Chance::new(0.45).hit(rng) {
                let cong = cfg
                    .nominal
                    .clone()
                    .shaper(dip, Range::new(60.0, 180.0).sample(rng));
                w.set_host_uplink(cong);
            } else {
                let mut cong = sample_uplink_discipline(rng, dip)
                    .delay_lognormal(
                        Range::new(10.0, 25.0).sample(rng),
                        Range::new(4.0, 14.0).sample(rng),
                        Range::new(0.5, 1.0).sample(rng),
                    )
                    .burst_loss(
                        Range::new(0.005, 0.04).sample(rng),
                        Range::new(1.5, 3.5).sample(rng),
                    )
                    .reorder(cfg.nominal.reorder_prob);
                if let Some(m) = cfg.nominal.mtu {
                    cong = cong.mtu(m);
                }
                w.set_host_uplink(cong);
            }
        }
        UplinkRegime::Lossy => {
            let lossy = cfg.nominal.clone().burst_loss(
                Range::new(0.03, 0.20).sample(rng),
                Range::new(2.0, 5.5).sample(rng),
            );
            w.set_host_uplink(lossy);
        }
    }
}
