use tiwi_daemon::relay::{PacerStats, ViewerSession};

use super::Relay;
use super::stats::RelayStats;

/// Borrowed read-only handle over the live [`Relay`] and its shards.
#[derive(Clone, Copy)]
pub struct RelayView<'a> {
    relay: &'a Relay,
}

impl<'a> RelayView<'a> {
    /// Creates a read view over `relay`.
    pub(crate) fn new(relay: &'a Relay) -> Self {
        Self { relay }
    }

    /// Returns the number of egress shards owned by the relay.
    pub fn shard_count(&self) -> usize {
        self.relay.shard_count()
    }

    /// Returns whether the relay is currently in congested forwarding mode.
    pub fn is_congested(&self) -> bool {
        self.relay.is_congested()
    }

    /// Iterates `(viewer_id, session)` across all shards for caller-side aggregation.
    pub fn sessions(&self) -> impl Iterator<Item = (&'a str, &'a ViewerSession)> {
        self.relay.all_sessions()
    }

    /// Returns aggregate pacer statistics across all shards.
    pub fn pacer_stats(&self) -> PacerStats {
        self.relay.pacer_stats()
    }

    /// Returns cumulative `whip::ingest` keyframe-start detector mismatches on packet 0.
    pub fn whip_kf_mismatches(&self) -> u64 {
        self.relay.whip_kf_mismatches()
    }

    /// Returns cumulative relay-side stats, including the current uncollected interval.
    pub fn totals(&self) -> RelayStats {
        let mut totals = self.relay.totals();
        for shard in &self.relay.shards {
            let (du, dp, se) = shard.counters.peek_drops();
            totals.udp_drops += du;
            totals.pacer_drops += dp;
            totals.send_errors += se;
        }
        totals
    }
}
