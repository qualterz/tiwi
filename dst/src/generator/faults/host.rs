use std::time::Duration;

use crate::engine::{Engine, Link, Next, SimTime};
use crate::random::{Chance, LogNormal, Range};

use super::super::links::sample_exp_dur;
use super::{PoissonWindow, schedule_poisson_window};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BitrateRegime {
    Idle,
    Nominal,
    Spike,
}

/// Configurable Markov source bitrate walk (`Idle` <-> `Nominal` <-> `Spike`).
#[derive(Debug, Clone)]
pub struct BitrateWalk {
    /// Base nominal bitrate in kbps.
    pub base_kbps: u32,
    /// Upper bitrate clamp during spikes in kbps.
    pub max_spike_kbps: u32,
    /// Mean wait before first bitrate change in seconds.
    pub init_mean_s: f64,
    /// Earliest timestamp for bitrate shifts.
    pub start_at: Duration,
    /// Cutoff timestamp for bitrate shifts.
    pub until: Duration,
}

impl Default for BitrateWalk {
    fn default() -> Self {
        Self {
            base_kbps: 8_000,
            max_spike_kbps: 30_000,
            init_mean_s: 14.0,
            start_at: Duration::from_secs(3),
            until: Duration::from_secs(50),
        }
    }
}

impl BitrateWalk {
    /// Sets nominal and maximum spike bitrates in kbps.
    pub fn bitrates_kbps(mut self, base_kbps: u32, max_spike_kbps: u32) -> Self {
        self.base_kbps = base_kbps;
        self.max_spike_kbps = max_spike_kbps.max(500);
        self
    }

    /// Sets mean initial delay before switching away from `base_kbps`.
    pub fn init_mean_s(mut self, secs: f64) -> Self {
        self.init_mean_s = secs.max(1.0);
        self
    }

    /// Restricts bitrate transitions to `[start, until)`.
    pub fn between(mut self, start: Duration, until: Duration) -> Self {
        self.start_at = start;
        self.until = until;
        self
    }

    /// Registers bitrate walk callbacks onto `sim`.
    pub fn install(&self, sim: &mut Engine) {
        let mut rng = sim.seed().stream("bitrate_walk");
        let cfg = self.clone();
        let first_at = cfg
            .start_at
            .saturating_add(sample_exp_dur(&mut rng, cfg.init_mean_s));
        let mut state = BitrateRegime::Nominal;

        sim.schedule(SimTime::from_duration(first_at), move |w| {
            if w.now()
                .to_duration()
                .saturating_add(Duration::from_millis(1500))
                >= cfg.until
            {
                return Next::Done;
            }
            state = match state {
                BitrateRegime::Idle => {
                    if Chance::new(0.45).hit(&mut rng) {
                        BitrateRegime::Spike
                    } else {
                        BitrateRegime::Nominal
                    }
                }
                BitrateRegime::Spike => {
                    if Chance::new(0.75).hit(&mut rng) {
                        BitrateRegime::Nominal
                    } else {
                        BitrateRegime::Idle
                    }
                }
                BitrateRegime::Nominal => {
                    if Chance::new(0.50).hit(&mut rng) {
                        BitrateRegime::Idle
                    } else {
                        BitrateRegime::Spike
                    }
                }
            };
            let mult = match state {
                BitrateRegime::Idle => Range::new(0.15, 0.45).sample(&mut rng),
                BitrateRegime::Spike => Range::new(1.25, 1.75).sample(&mut rng),
                BitrateRegime::Nominal => 1.0,
            };
            let max_kbps = cfg.max_spike_kbps.max(500);
            let kbps = ((cfg.base_kbps as f64 * mult).round() as u32).clamp(500, max_kbps);
            w.set_encoder_bitrate(kbps);

            let dwell_mean = match state {
                BitrateRegime::Spike => Range::new(2.0, 6.0).sample(&mut rng),
                BitrateRegime::Idle => Range::new(4.0, 14.0).sample(&mut rng),
                BitrateRegime::Nominal => Range::new(8.0, 24.0).sample(&mut rng),
            };
            Next::At(
                w.now()
                    + sample_exp_dur(&mut rng, dwell_mean)
                        .clamp(Duration::from_millis(1200), Duration::from_secs(30)),
            )
        });
    }
}

/// Configurable return-path host downlink burst-loss/delay injector.
#[derive(Debug, Clone)]
pub struct DownlinkBursts {
    /// Clean/nominal host downlink restored after each burst.
    pub nominal: Link,
    /// Mean wait between bursts in seconds.
    pub mean_interval_s: f64,
    /// Earliest timestamp for burst injection.
    pub start_at: Duration,
    /// Cutoff timestamp when bursts stop.
    pub until: Duration,
}

impl Default for DownlinkBursts {
    fn default() -> Self {
        Self {
            nominal: Link::new().delay(5.0),
            mean_interval_s: 30.0,
            start_at: Duration::from_secs(3),
            until: Duration::from_secs(50),
        }
    }
}

impl DownlinkBursts {
    /// Sets the nominal host downlink restored after each burst.
    pub fn nominal(mut self, link: Link) -> Self {
        self.nominal = link;
        self
    }

    /// Sets mean Poisson wait between downlink bursts in seconds.
    pub fn mean_interval_s(mut self, secs: f64) -> Self {
        self.mean_interval_s = secs.max(1.0);
        self
    }

    /// Restricts downlink bursts to `[start, until)`.
    pub fn between(mut self, start: Duration, until: Duration) -> Self {
        self.start_at = start;
        self.until = until;
        self
    }

    /// Registers host downlink burst callbacks onto `sim`.
    pub fn install(&self, sim: &mut Engine) {
        let nominal = self.nominal.clone();
        schedule_poisson_window(
            sim,
            PoissonWindow {
                stream: "downlink_bursts",
                start_at: self.start_at,
                until: self.until,
                mean_interval_s: self.mean_interval_s,
                min_remaining: Duration::from_millis(1500),
            },
            move |w, rng, max_dur| {
                let dur = Duration::from_millis(
                    LogNormal::new(2_500.0, 0.55)
                        .sample(rng)
                        .clamp(800.0, 8_000.0) as u64,
                )
                .min(max_dur);
                let blackout = w.net().host_blackout();
                let degraded = Link::new()
                    .blackout(blackout)
                    .delay_lognormal(
                        Range::new(15.0, 60.0).sample(rng),
                        Range::new(5.0, 25.0).sample(rng),
                        Range::new(0.5, 1.0).sample(rng),
                    )
                    .burst_loss(
                        Range::new(0.05, 0.20).sample(rng),
                        Range::new(2.0, 5.0).sample(rng),
                    )
                    .reorder(Range::new(0.005, 0.04).sample(rng));
                let restore = nominal.clone();
                w.set_host_downlink(degraded);
                w.after(dur, move |w| {
                    let cur_blackout = w.net().host_blackout();
                    w.set_host_downlink(restore.blackout(cur_blackout));
                });
                dur
            },
        );
    }
}

/// Configurable temporary UDP `WouldBlock` socket backpressure burst injector.
#[derive(Debug, Clone)]
pub struct WouldBlockFaults {
    /// Mean wait between `WouldBlock` episodes in seconds.
    pub mean_interval_s: f64,
    /// Earliest timestamp for `WouldBlock` injection.
    pub start_at: Duration,
    /// Cutoff timestamp for `WouldBlock` injection.
    pub until: Duration,
}

impl Default for WouldBlockFaults {
    fn default() -> Self {
        Self {
            mean_interval_s: 32.0,
            start_at: Duration::from_secs(3),
            until: Duration::from_secs(50),
        }
    }
}

impl WouldBlockFaults {
    /// Sets mean Poisson wait between `WouldBlock` bursts in seconds.
    pub fn mean_interval_s(mut self, secs: f64) -> Self {
        self.mean_interval_s = secs.max(1.0);
        self
    }

    /// Restricts `WouldBlock` episodes to `[start, until)`.
    pub fn between(mut self, start: Duration, until: Duration) -> Self {
        self.start_at = start;
        self.until = until;
        self
    }

    /// Registers `WouldBlock` burst callbacks onto `sim`.
    pub fn install(&self, sim: &mut Engine) {
        schedule_poisson_window(
            sim,
            PoissonWindow {
                stream: "would_block_faults",
                start_at: self.start_at,
                until: self.until,
                mean_interval_s: self.mean_interval_s,
                min_remaining: Duration::from_millis(1500),
            },
            |w, rng, max_dur| {
                let dur = Duration::from_millis(
                    LogNormal::new(1_500.0, 0.45)
                        .sample(rng)
                        .clamp(500.0, 3_500.0) as u64,
                )
                .min(max_dur);
                let prob = Range::new(0.15, 0.55).sample(rng);
                w.set_host_would_block(prob);
                w.after(dur, |w| w.set_host_would_block(0.0));
                dur
            },
        );
    }
}

/// Configurable non-`WouldBlock` host UDP `send_to`/`recv_from` error burst injector.
#[derive(Debug, Clone)]
pub struct SocketErrorFaults {
    /// Mean wait between socket-error episodes in seconds.
    pub mean_interval_s: f64,
    /// Earliest timestamp for socket-error injection.
    pub start_at: Duration,
    /// Cutoff timestamp for socket-error injection.
    pub until: Duration,
}

impl Default for SocketErrorFaults {
    fn default() -> Self {
        Self {
            mean_interval_s: 45.0,
            start_at: Duration::from_secs(3),
            until: Duration::from_secs(50),
        }
    }
}

impl SocketErrorFaults {
    /// Sets mean Poisson wait between socket-error bursts in seconds.
    pub fn mean_interval_s(mut self, secs: f64) -> Self {
        self.mean_interval_s = secs.max(1.0);
        self
    }

    /// Restricts socket-error episodes to `[start, until)`.
    pub fn between(mut self, start: Duration, until: Duration) -> Self {
        self.start_at = start;
        self.until = until;
        self
    }

    /// Registers non-`WouldBlock` host socket error callbacks onto `sim`.
    pub fn install(&self, sim: &mut Engine) {
        schedule_poisson_window(
            sim,
            PoissonWindow {
                stream: "socket_error_faults",
                start_at: self.start_at,
                until: self.until,
                mean_interval_s: self.mean_interval_s,
                min_remaining: Duration::from_millis(1500),
            },
            |w, rng, max_dur| {
                let dur = Duration::from_millis(
                    LogNormal::new(1_200.0, 0.45)
                        .sample(rng)
                        .clamp(400.0, 3_000.0) as u64,
                )
                .min(max_dur);
                let send_p = Range::new(0.005, 0.04).sample(rng);
                let recv_p = Range::new(0.005, 0.04).sample(rng);
                w.set_host_send_error(send_p);
                w.set_host_recv_error(recv_p);
                w.after(dur, |w| {
                    w.set_host_send_error(0.0);
                    w.set_host_recv_error(0.0);
                });
                dur
            },
        );
    }
}
