use std::time::Duration;

use crate::engine::{Engine, Link, Next, SimTime, ViewerSpec};
use crate::random::UsizeRange;

use super::super::links::sample_exp_dur;

/// Configurable blackholed / half-open handshake probe injector (`expect_connect = false`).
#[derive(Debug, Clone)]
pub struct DeadHandshakes {
    /// Maximum concurrent dead-handshake sessions active at once.
    pub max_concurrent: usize,
    /// Mean interval in seconds between arrivals.
    pub mean_interval_s: f64,
    /// Stop spawning after `until` (typically `duration - 25s`).
    pub until: Duration,
}

impl Default for DeadHandshakes {
    fn default() -> Self {
        Self {
            max_concurrent: 12,
            mean_interval_s: 35.0,
            until: Duration::from_secs(35),
        }
    }
}

impl DeadHandshakes {
    /// Sets mean Poisson interval between dead handshakes in seconds.
    pub fn mean_interval_s(mut self, secs: f64) -> Self {
        self.mean_interval_s = secs.max(1.0);
        self
    }

    /// Sets the cutoff timestamp after which no more dead handshakes spawn.
    pub fn until(mut self, until: Duration) -> Self {
        self.until = until;
        self
    }

    /// Registers Poisson dead-handshake arrivals mixing full-blackout and half-open paths.
    pub fn install(&self, sim: &mut Engine) {
        let mut rng = sim.seed().stream("dead_handshakes");
        let max_concurrent = self.max_concurrent;
        let mean_s = self.mean_interval_s;
        let until = self.until;
        let mut idx = 0usize;
        let first = sample_exp_dur(&mut rng, mean_s);
        sim.schedule(SimTime::from_duration(first), move |w| {
            if w.now().to_duration() > until {
                return Next::Done;
            }
            let active_dead = w
                .viewers()
                .filter(|v| !v.expect_connect() && w.relay().sessions().any(|(id, _)| id == v.id()))
                .count();
            if active_dead < max_concurrent {
                // Mix bidirectional blackout, uplink-only (rx_packets > 0 on host), and downlink-only.
                let (down, up) = match UsizeRange::new(0, 2).sample(&mut rng) {
                    0 => (Link::new().blackout(true), Link::new().blackout(true)),
                    1 => (Link::new().blackout(true), Link::new().delay(15.0)),
                    _ => (Link::new().delay(15.0), Link::new().blackout(true)),
                };
                w.spawn_viewer(
                    ViewerSpec::new(format!("dead{idx}"))
                        .expect_connect(false)
                        .downlink(down)
                        .uplink(up),
                );
                idx += 1;
            }
            Next::At(w.now() + sample_exp_dur(&mut rng, mean_s))
        });
    }
}
