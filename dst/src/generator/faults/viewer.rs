use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use rand::rngs::StdRng;

use crate::engine::{Engine, Link, MediaState, Next, SimTime, ViewerStall, World};
use crate::random::{Chance, LogNormal, Range, UsizeRange};

use super::super::links::{
    Environment, pick_one, sample_exp_dur, sample_non_playing_media, sample_viewer_links,
};
use super::{PoissonWindow, pick_connected, schedule_poisson_window};

/// Configurable NAT source-port rebind injector targeting live connected viewers.
#[derive(Debug, Clone)]
pub struct NatRebinds {
    /// Mean Poisson interval between rebinds in seconds.
    pub mean_interval_s: f64,
    /// Earliest timestamp for NAT rebinds.
    pub start_at: Duration,
    /// Cutoff timestamp for NAT rebinds.
    pub until: Duration,
}

impl Default for NatRebinds {
    fn default() -> Self {
        Self {
            mean_interval_s: 25.0,
            start_at: Duration::from_secs(3),
            until: Duration::from_secs(50),
        }
    }
}

impl NatRebinds {
    /// Sets mean Poisson wait between NAT rebinds in seconds.
    pub fn mean_interval_s(mut self, secs: f64) -> Self {
        self.mean_interval_s = secs.max(0.5);
        self
    }

    /// Restricts NAT rebinds to `[start, until)`.
    pub fn between(mut self, start: Duration, until: Duration) -> Self {
        self.start_at = start;
        self.until = until;
        self
    }

    /// Registers live NAT-rebind callbacks onto `sim`.
    pub fn install(&self, sim: &mut Engine) {
        schedule_poisson_window(
            sim,
            PoissonWindow {
                stream: "nat_rebinds",
                start_at: self.start_at,
                until: self.until,
                mean_interval_s: self.mean_interval_s,
                min_remaining: Duration::from_millis(500),
            },
            |w, rng, _| {
                // Target handshaking viewers ~30% of the time so the non-latched branch runs too.
                let target = if Chance::new(0.30).hit(rng) {
                    let live = w.live_viewer_ids();
                    pick_one(rng, &live).map(|s| (*s).to_string())
                } else {
                    pick_connected(rng, w)
                };
                if let Some(id) = target {
                    let change_ip = Chance::new(0.35).hit(rng);
                    w.rebind_viewer_ext(&id, change_ip);
                }
                Duration::ZERO
            },
        );
    }
}

/// Configurable client stall injector (`ReadOnly`, short `Frozen`, and deep freeze).
#[derive(Debug, Clone)]
pub struct ViewerStalls {
    /// Mean interval between stall injections in seconds.
    pub mean_interval_s: f64,
    /// Earliest timestamp for viewer stalls.
    pub start_at: Duration,
    /// Cutoff timestamp for viewer stalls.
    pub until: Duration,
}

impl Default for ViewerStalls {
    fn default() -> Self {
        Self {
            mean_interval_s: 28.0,
            start_at: Duration::from_secs(3),
            until: Duration::from_secs(50),
        }
    }
}

impl ViewerStalls {
    /// Sets mean Poisson wait between viewer stall episodes in seconds.
    pub fn mean_interval_s(mut self, secs: f64) -> Self {
        self.mean_interval_s = secs.max(1.0);
        self
    }

    /// Restricts viewer stalls to `[start, until)`.
    pub fn between(mut self, start: Duration, until: Duration) -> Self {
        self.start_at = start;
        self.until = until;
        self
    }

    /// Registers live viewer-stall callbacks onto `sim`.
    pub fn install(&self, sim: &mut Engine) {
        schedule_poisson_window(
            sim,
            PoissonWindow {
                stream: "viewer_stalls",
                start_at: self.start_at,
                until: self.until,
                mean_interval_s: self.mean_interval_s,
                min_remaining: Duration::from_secs(2),
            },
            |w, rng, max_dur| {
                let Some(target) = pick_connected(rng, w) else {
                    return Duration::ZERO;
                };
                let roll = Range::new(0.0, 1.0).sample(rng);
                let (mode, dur_ms) = if roll < 0.45 {
                    let d = LogNormal::new(1_400.0, 0.45)
                        .sample(rng)
                        .clamp(400.0, 3_000.0) as u64;
                    (ViewerStall::ReadOnly, d)
                } else if roll < 0.85 {
                    let d = LogNormal::new(3_200.0, 0.55)
                        .sample(rng)
                        .clamp(1_000.0, 8_000.0) as u64;
                    (ViewerStall::Frozen, d)
                } else {
                    let d = Range::new(15_000.0, 35_000.0).sample(rng).round() as u64;
                    (ViewerStall::Frozen, d)
                };
                let dur = Duration::from_millis(dur_ms).min(max_dur);
                if w.viewer(&target).is_some() {
                    w.set_viewer_stall(&target, mode);
                    w.after(dur, move |w| {
                        w.set_viewer_stall(&target, ViewerStall::None);
                    });
                }
                dur
            },
        );
    }
}

/// Configurable audio/video pause and track-toggle injector on live connected viewers.
#[derive(Debug, Clone)]
pub struct MediaToggles {
    /// Whether to also run coordinated multi-viewer toggle rounds.
    pub coordinated: bool,
    /// Earliest timestamp for track toggles.
    pub start_at: Duration,
    /// Cutoff timestamp after which no new toggles are scheduled.
    pub until: Duration,
}

impl Default for MediaToggles {
    fn default() -> Self {
        Self {
            coordinated: true,
            start_at: Duration::from_secs(3),
            until: Duration::from_secs(50),
        }
    }
}

impl MediaToggles {
    /// Enables or disables coordinated multi-viewer pause/mute waves.
    pub fn coordinated(mut self, enabled: bool) -> Self {
        self.coordinated = enabled;
        self
    }

    /// Restricts media-state toggles to `[start, until)`.
    pub fn between(mut self, start: Duration, until: Duration) -> Self {
        self.start_at = start;
        self.until = until;
        self
    }

    /// Registers per-viewer and coordinated media toggle callbacks onto `sim`.
    pub fn install(&self, sim: &mut Engine) {
        let state = MediaToggleState::default();
        self.install_individual_walks(sim, state.clone());
        if self.coordinated {
            self.install_coordinated_rounds(sim, state);
        }
    }

    fn install_individual_walks(&self, sim: &mut Engine, state: MediaToggleState) {
        let mut rng = sim.seed().stream("media_toggles");
        let cfg = self.clone();
        let first_at = cfg.start_at.saturating_add(Duration::from_millis(500));

        sim.schedule(SimTime::from_duration(first_at), move |w| {
            let now = w.now().to_duration();
            let win_end = cfg.until.saturating_sub(Duration::from_millis(500));
            if now.saturating_add(Duration::from_millis(600)) >= win_end {
                return Next::Done;
            }
            let candidates = state.available_viewers(w);
            if let Some(target) = pick_one(&mut rng, &candidates).cloned() {
                schedule_viewer_burst(w, &mut rng, &target, &state, win_end);
            }
            let next_mean = Range::new(1.5, 5.0).sample(&mut rng);
            Next::At(w.now() + sample_exp_dur(&mut rng, next_mean))
        });
    }

    fn install_coordinated_rounds(&self, sim: &mut Engine, state: MediaToggleState) {
        let mut rng = sim.seed().stream("media_coordinated");
        let cfg = self.clone();
        let first_at = cfg.start_at.saturating_add(Duration::from_millis(
            UsizeRange::new(1_000, 6_000).sample(&mut rng) as u64,
        ));

        sim.schedule(SimTime::from_duration(first_at), move |w| {
            let now = w.now().to_duration();
            let dur_ms = UsizeRange::new(500, 6_000).sample(&mut rng) as u64;
            let dur = Duration::from_millis(dur_ms);
            if now
                .saturating_add(dur)
                .saturating_add(Duration::from_millis(500))
                >= cfg.until
            {
                return Next::Done;
            }
            let targets = state.available_viewers(w);
            if targets.len() < 2 {
                return Next::At(
                    w.now()
                        + Duration::from_millis(
                            UsizeRange::new(4_000, 18_000).sample(&mut rng) as u64
                        ),
                );
            }
            let mode = UsizeRange::new(0, 2).sample(&mut rng);
            for id in targets {
                let media = match mode {
                    0 => MediaState::AUDIO_ONLY,
                    1 => MediaState::PAUSED,
                    _ => sample_non_playing_media(&mut rng),
                };
                let start_jit =
                    Duration::from_millis(UsizeRange::new(0, 250).sample(&mut rng) as u64);
                let end_jit =
                    Duration::from_millis(UsizeRange::new(0, 400).sample(&mut rng) as u64);
                state.mark_busy(id.clone());
                let vid_on = id.clone();
                let st_on = state.clone();
                w.after(start_jit, move |w| {
                    st_on.apply_media(w, &vid_on, media);
                });
                let st_done = state.clone();
                w.after(dur.saturating_add(end_jit), move |w| {
                    st_done.apply_media(w, &id, MediaState::PLAYING);
                    st_done.unmark_busy(&id);
                });
            }
            Next::At(
                w.now()
                    + dur.saturating_add(Duration::from_millis(
                        UsizeRange::new(4_000, 18_000).sample(&mut rng) as u64,
                    )),
            )
        });
    }
}

#[derive(Clone, Default)]
struct MediaToggleState {
    busy: Rc<RefCell<BTreeSet<String>>>,
    last_media: Rc<RefCell<BTreeMap<String, MediaState>>>,
}

impl MediaToggleState {
    fn available_viewers(&self, w: &World) -> Vec<String> {
        let busy = self.busy.borrow();
        w.connected_viewers()
            .into_iter()
            .filter(|id| !busy.contains(*id))
            .map(str::to_owned)
            .collect()
    }

    fn apply_media(&self, w: &mut World, vid: &str, media: MediaState) {
        if w.viewer(vid).is_some() {
            w.set_viewer_media(vid, media);
            self.last_media.borrow_mut().insert(vid.to_owned(), media);
        } else {
            self.last_media.borrow_mut().remove(vid);
        }
    }

    fn mark_busy(&self, id: String) {
        self.busy.borrow_mut().insert(id);
    }

    fn unmark_busy(&self, id: &str) {
        self.busy.borrow_mut().remove(id);
    }

    fn last_media_of(&self, id: &str) -> Option<MediaState> {
        self.last_media.borrow().get(id).copied()
    }
}

fn schedule_viewer_burst(
    w: &mut World,
    rng: &mut StdRng,
    target: &str,
    state: &MediaToggleState,
    win_end: Duration,
) {
    let steps = UsizeRange::new(1, 4).sample(rng);
    let mut offset = Duration::ZERO;
    let mut cur = state.last_media_of(target);
    let now = w.now().to_duration();
    state.mark_busy(target.to_string());

    for _ in 0..steps {
        if now
            .saturating_add(offset)
            .saturating_add(Duration::from_millis(200))
            >= win_end
        {
            break;
        }
        let next_media = if let Some(prev) = cur {
            let pos = MediaState::ALL.iter().position(|&m| m == prev).unwrap_or(0);
            MediaState::ALL[(pos + UsizeRange::new(1, 3).sample(rng)) % 4]
        } else {
            MediaState::ALL[UsizeRange::new(0, 3).sample(rng)]
        };
        cur = Some(next_media);
        let vid = target.to_string();
        let st_step = state.clone();
        w.after(offset, move |w| {
            st_step.apply_media(w, &vid, next_media);
        });
        let bucket = UsizeRange::new(0, 9).sample(rng);
        let dwell_ms = match bucket {
            0..=2 => UsizeRange::new(80, 700).sample(rng) as u64,
            3..=6 => LogNormal::new(2_800.0, 0.55)
                .sample(rng)
                .clamp(900.0, 7_500.0) as u64,
            _ => UsizeRange::new(8_000, 22_000).sample(rng) as u64,
        };
        offset = offset.saturating_add(Duration::from_millis(dwell_ms));
    }

    let finish_at = offset.min(win_end.saturating_sub(now));
    let restore_playing = Chance::new(0.75).hit(rng) && cur != Some(MediaState::PLAYING);
    let vid = target.to_string();
    let st_done = state.clone();
    w.after(finish_at, move |w| {
        if restore_playing {
            st_done.apply_media(w, &vid, MediaState::PLAYING);
        }
        st_done.unmark_busy(&vid);
    });
}

/// Temporarily degrades individual viewers' links independently of the host uplink
/// (including single-viewer congestion, brief blackouts, and sub-1280 VPN MTUs).
#[derive(Debug, Clone)]
pub struct ViewerLinkFaults {
    /// Environment used when restoring a viewer's nominal link.
    pub env: Environment,
    /// Encoder bitrate in Mbps used to scale replacement link caps.
    pub bitrate_mbps: f64,
    /// Mean wait between viewer link impairments in seconds.
    pub mean_interval_s: f64,
    /// Earliest timestamp for viewer link faults.
    pub start_at: Duration,
    /// Cutoff timestamp for viewer link faults.
    pub until: Duration,
}

impl Default for ViewerLinkFaults {
    fn default() -> Self {
        Self {
            env: Environment::Internet,
            bitrate_mbps: 8.0,
            mean_interval_s: 18.0,
            start_at: Duration::from_secs(3),
            until: Duration::from_secs(50),
        }
    }
}

impl ViewerLinkFaults {
    /// Sets environment and bitrate used when restoring degraded viewer links.
    pub fn env_and_bitrate(mut self, env: Environment, bitrate_mbps: f64) -> Self {
        self.env = env;
        self.bitrate_mbps = bitrate_mbps;
        self
    }

    /// Sets mean Poisson wait between viewer link fault injections in seconds.
    pub fn mean_interval_s(mut self, secs: f64) -> Self {
        self.mean_interval_s = secs.max(1.0);
        self
    }

    /// Restricts viewer link faults to `[start, until)`.
    pub fn between(mut self, start: Duration, until: Duration) -> Self {
        self.start_at = start;
        self.until = until;
        self
    }

    /// Registers per-viewer dynamic link impairment callbacks onto `sim`.
    pub fn install(&self, sim: &mut Engine) {
        let env = self.env;
        let bitrate_mbps = self.bitrate_mbps;
        schedule_poisson_window(
            sim,
            PoissonWindow {
                stream: "viewer_link_faults",
                start_at: self.start_at,
                until: self.until,
                mean_interval_s: self.mean_interval_s,
                min_remaining: Duration::from_secs(2),
            },
            move |w, rng, max_dur| {
                let Some(target) = pick_connected(rng, w) else {
                    return Duration::ZERO;
                };
                let dur = Duration::from_millis(
                    LogNormal::new(3_000.0, 0.55)
                        .sample(rng)
                        .clamp(1_000.0, 8_000.0) as u64,
                )
                .min(max_dur);
                let roll = UsizeRange::new(0, 3).sample(rng);
                let (down, up) = match roll {
                    // Single-viewer blackout (distinct from process stall).
                    0 => (Link::new().blackout(true), Link::new().blackout(true)),
                    // Narrow sub-1280 VPN tunnel MTU (exercises MTU drops on RTP & DTLS).
                    1 => {
                        let mtu = UsizeRange::new(1_100, 1_220).sample(rng);
                        (
                            Link::new().delay(25.0).mtu(mtu),
                            Link::new().delay(25.0).mtu(mtu),
                        )
                    }
                    // Single-viewer bufferbloat spike without touching host uplink.
                    2 => {
                        let cap = (bitrate_mbps * Range::new(0.25, 0.65).sample(rng)).max(0.5);
                        (
                            Link::new()
                                .shaper(cap, 350.0)
                                .delay_lognormal(40.0, 18.0, 0.8)
                                .burst_loss(Range::new(0.03, 0.12).sample(rng), 3.0),
                            Link::new()
                                .delay_lognormal(40.0, 15.0, 0.7)
                                .burst_loss(Range::new(0.02, 0.08).sample(rng), 2.5),
                        )
                    }
                    // Asymmetric RTCP loss + reordering spike.
                    _ => (
                        Link::new()
                            .delay_lognormal(20.0, 8.0, 0.7)
                            .reorder(0.08)
                            .dup(0.04),
                        Link::new()
                            .delay_lognormal(30.0, 10.0, 0.7)
                            .burst_loss(0.25, 4.0),
                    ),
                };
                let (restore_down, restore_up) =
                    sample_viewer_links(rng, env, bitrate_mbps, 0.15, 0.2);
                w.set_viewer_links(&target, down, up);
                w.after(dur, move |w| {
                    w.set_viewer_links(&target, restore_down, restore_up);
                });
                dur
            },
        );
    }
}

/// Periodically clears all relay sessions via `clear_shard_viewers` to model stream restarts.
#[derive(Debug, Clone)]
pub struct StreamRestarts {
    /// Mean wait between simulated stream restarts in seconds.
    pub mean_interval_s: f64,
    /// Earliest timestamp for stream restarts.
    pub start_at: Duration,
    /// Cutoff timestamp for stream restarts.
    pub until: Duration,
}

impl Default for StreamRestarts {
    fn default() -> Self {
        Self {
            mean_interval_s: 240.0,
            start_at: Duration::from_secs(20),
            until: Duration::from_secs(50),
        }
    }
}

impl StreamRestarts {
    /// Sets mean Poisson wait between stream restarts in seconds.
    pub fn mean_interval_s(mut self, secs: f64) -> Self {
        self.mean_interval_s = secs.max(10.0);
        self
    }

    /// Restricts stream restarts to `[start, until)`.
    pub fn between(mut self, start: Duration, until: Duration) -> Self {
        self.start_at = start;
        self.until = until;
        self
    }

    /// Registers stream-restart callbacks onto `sim`.
    pub fn install(&self, sim: &mut Engine) {
        schedule_poisson_window(
            sim,
            PoissonWindow {
                stream: "stream_restarts",
                start_at: self.start_at,
                until: self.until,
                mean_interval_s: self.mean_interval_s,
                min_remaining: Duration::from_secs(10),
            },
            |w, _, _| {
                w.clear_viewers();
                Duration::ZERO
            },
        );
    }
}
