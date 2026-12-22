//! Configurable, composable fault-injection callback blocks.

mod host;
mod uplink;
mod viewer;

pub use host::{BitrateWalk, DownlinkBursts, SocketErrorFaults, WouldBlockFaults};
pub use uplink::UplinkFaults;
pub use viewer::{MediaToggles, NatRebinds, StreamRestarts, ViewerLinkFaults, ViewerStalls};

use std::time::Duration;

use rand::rngs::StdRng;

use crate::engine::{Engine, Next, SimTime, World};

use super::links::{pick_one, sample_exp_dur};

pub(super) struct PoissonWindow {
    pub(super) stream: &'static str,
    pub(super) start_at: Duration,
    pub(super) until: Duration,
    pub(super) mean_interval_s: f64,
    pub(super) min_remaining: Duration,
}

pub(super) fn schedule_poisson_window(
    sim: &mut Engine,
    win: PoissonWindow,
    mut on_fire: impl FnMut(&mut World, &mut StdRng, Duration) -> Duration + 'static,
) {
    let mut rng = sim.seed().stream(win.stream);
    let first_at = win
        .start_at
        .saturating_add(sample_exp_dur(&mut rng, win.mean_interval_s));

    sim.schedule(SimTime::from_duration(first_at), move |w| {
        let now = w.now().to_duration();
        if now.saturating_add(win.min_remaining) >= win.until {
            return Next::Done;
        }
        let max_dur = win
            .until
            .saturating_sub(Duration::from_millis(200))
            .saturating_sub(now);
        let busy_dur = on_fire(w, &mut rng, max_dur);
        let next_gap = busy_dur.saturating_add(sample_exp_dur(&mut rng, win.mean_interval_s));
        Next::At(w.now() + next_gap)
    });
}

pub(super) fn pick_connected(rng: &mut StdRng, w: &World) -> Option<String> {
    let active = w.connected_viewers();
    pick_one(rng, &active).map(|s| (*s).to_string())
}
