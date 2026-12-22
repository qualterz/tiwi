use std::collections::BTreeMap;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::time::Duration;

use crate::engine::entities::viewer::Viewer;
use crate::engine::time::SimTime;

use super::Relay;

const DEAD_HANDSHAKE_GRACE: Duration = Duration::from_secs(22);

/// Congestion inputs summed across every shard's [`ShardCounters`](tiwi_daemon::relay::metrics::ShardCounters).
#[derive(Debug, Clone, Copy, Default)]
pub struct RelayIntervalCounters {
    /// Active connected sessions summed across shards.
    pub connected: usize,
    /// Sessions reporting congestion feedback summed across shards.
    pub congested_viewers: usize,
}

/// Cumulative relay-side stats accumulated across the run.
#[derive(Debug, Clone, Copy, Default)]
pub struct RelayStats {
    /// Video frames ingested from the source.
    pub frames: u64,
    /// Video keyframes ingested from the source.
    pub keyframes: u64,
    /// Total RTP payload bytes ingested across generated packets.
    pub rtp_bytes: u64,
    /// Total RTP packets fanned out to sessions.
    pub rtp_pkts: u64,
    /// Relay UDP socket drops drained across collected intervals.
    pub udp_drops: u64,
    /// Relay pacer queue drops drained across collected intervals.
    pub pacer_drops: u64,
    /// Relay UDP send errors drained across collected intervals.
    pub send_errors: u64,
    /// Join offers rejected by relay admission.
    pub offers_rejected: u64,
}

impl Relay {
    /// Drains interval counters across every shard, folding drop totals into [`RelayStats`].
    pub fn collect_interval(&mut self) -> RelayIntervalCounters {
        let mut connected_sum = 0usize;
        let mut congested_sum = 0usize;
        for shard in &self.shards {
            let (_, _, udp_drops, _, _, _, connected, congested_viewers) =
                shard.counters.take_interval();
            let (pacer_drops, send_errors, _) = shard.counters.take_drop_breakdown();
            self.totals.udp_drops += udp_drops;
            self.totals.pacer_drops += pacer_drops;
            self.totals.send_errors += send_errors;
            connected_sum += connected;
            congested_sum += congested_viewers;
        }
        RelayIntervalCounters {
            connected: connected_sum,
            congested_viewers: congested_sum,
        }
    }

    /// Verifies session, address-map, counter, shard-index, and idle-pacer consistency.
    pub fn check_cleanup(&self) -> bool {
        let mut total_sessions = 0usize;
        for shard in &self.shards {
            let connected = shard.sessions.values().filter(|s| s.connected).count();
            let pacer_idle_ok = if shard.sessions.is_empty() {
                let ps = shard.pacer.snapshot_stats();
                ps.queued_bytes == 0 && ps.queue_len == 0
            } else {
                true
            };
            let shard_ok = shard.sessions.len()
                == shard.counters.viewers.load(AtomicOrdering::Relaxed)
                && connected
                    == shard
                        .counters
                        .connected_viewers
                        .load(AtomicOrdering::Relaxed)
                && shard.addr_to_viewer.len() <= shard.sessions.len()
                && shard
                    .addr_to_viewer
                    .values()
                    .all(|vid| shard.sessions.contains_key(vid))
                && pacer_idle_ok;
            if !shard_ok {
                return false;
            }
            total_sessions += shard.sessions.len();
        }
        self.viewer_shard.len() == total_sessions
            && self
                .viewer_shard
                .iter()
                .all(|(id, &idx)| self.shards[idx].sessions.contains_key(id))
    }

    /// Counts deliberately blackholed handshakes still retained past the reaper grace period.
    pub fn unreaped_dead_handshakes(
        &self,
        viewers: &BTreeMap<String, Viewer>,
        at: SimTime,
    ) -> usize {
        viewers
            .iter()
            .filter(|(id, v)| {
                !v.expect_connect
                    && at.elapsed_since(v.decoder().joined_at()) >= DEAD_HANDSHAKE_GRACE
                    && self.has_session(id)
            })
            .count()
    }

    /// Returns whether `viewer` and its relay-side session are both connected and alive.
    pub fn viewer_survived(&self, viewer: &Viewer) -> bool {
        viewer.is_connected()
            && viewer.is_alive()
            && self
                .session(&viewer.id)
                .is_some_and(|session| session.connected && session.rtc.is_alive())
    }
}
