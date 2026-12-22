//! Simulated relay wrapping one or more real `tiwi_daemon::relay` shards.

mod stats;
mod view;

pub use stats::RelayStats;
pub use view::RelayView;

use super::sent_window::{SentFrameMeta, SentFrameWindow};

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::time::Instant;

use str0m::Candidate;
use str0m::format::{Codec, FormatParams};

use tokio::sync::mpsc;

use tiwi_daemon::direct::packetize::{DirectVideoConfig, EncodedFrame, FramePacketizer};
use tiwi_daemon::relay::metrics::{RelayMetrics, ShardCounters};
use tiwi_daemon::relay::net::BoundCandidates;
use tiwi_daemon::relay::{
    PacerStats, SHARD_DEADLINE_FLOOR, ShardPacer, SharedRtp, ViewerSession, build_viewer_session,
    clear_shard_viewers, close_viewer, drain_shard_udp, fanout_rtp_shard, insert_viewer_session,
    is_rtp_keyframe_start, sync_shard_stats, tick_and_reap_viewers,
};

use crate::engine::crypto::host_cert;
use crate::engine::entities::net::{HostTransport, Net, ViewerId};
use crate::engine::entities::viewer::{Viewer, ViewerSpec, ViewerStall};
use crate::engine::time::SimTime;
use tiwi_daemon::direct::packetize::VideoCodec;

struct RelayShard {
    shard_id: usize,
    bound: BoundCandidates,
    counters: ShardCounters,
    sessions: BTreeMap<String, ViewerSession>,
    /// Earliest session deadline cached from the last tick pass for O(1) scheduling.
    session_deadline: Option<Instant>,
    addr_to_viewer: HashMap<SocketAddr, String>,
    pacer: ShardPacer,
    congested: bool,
    udp_buf: Vec<u8>,
}

impl RelayShard {
    fn new(shard_id: usize, now_inst: Instant, host_addr: SocketAddr, is_dual_stack: bool) -> Self {
        let bound = BoundCandidates {
            local_port: host_addr.port(),
            loopback_addr: host_addr,
            host_addr,
            v6_host_addr: None,
            is_dual_stack,
            stun_target: None,
            last_stun_refresh: None,
            rtx_enabled: true,
            candidates: vec![Candidate::host(host_addr, "udp").expect("valid host candidate")],
        };
        Self {
            shard_id,
            bound,
            counters: ShardCounters::new(),
            sessions: BTreeMap::new(),
            session_deadline: None,
            addr_to_viewer: HashMap::new(),
            pacer: ShardPacer::new(now_inst),
            congested: false,
            udp_buf: vec![0u8; 2048],
        }
    }
}

/// Production `tiwi-daemon` multi-shard relay pipeline embedded inside the simulation.
pub struct Relay {
    shards: Vec<RelayShard>,
    viewer_shard: HashMap<String, usize>,
    packetizer: FramePacketizer,
    video_codec: VideoCodec,
    video_spec: Option<(Codec, FormatParams)>,
    metrics: RelayMetrics,
    congested: bool,
    max_peers: usize,
    max_uplink_mbps: f64,
    pli_tx: mpsc::Sender<()>,
    pli_rx: mpsc::Receiver<()>,
    sent_frames: SentFrameWindow,
    rtp_buf: Vec<SharedRtp>,
    totals: RelayStats,
    whip_kf_mismatches: u64,
}

impl Relay {
    /// Builds a relay with `shard_count` shards sharing `metrics` and optional dual-stack mapping.
    pub fn with_shards(
        start: SimTime,
        base_host_addr: SocketAddr,
        shard_count: usize,
        dual_stack: bool,
        video_cfg: &DirectVideoConfig,
    ) -> Self {
        let now_inst = start.to_instant();
        let count = shard_count.max(1);
        let shards = (0..count)
            .map(|id| {
                let addr = SocketAddr::new(
                    base_host_addr.ip(),
                    base_host_addr.port().wrapping_add(id as u16),
                );
                RelayShard::new(id, now_inst, addr, dual_stack)
            })
            .collect();
        let packetizer = FramePacketizer::new(video_cfg);
        let video_spec = Some(packetizer.video_spec());
        let (pli_tx, pli_rx) = mpsc::channel(64);
        Self {
            shards,
            viewer_shard: HashMap::new(),
            packetizer,
            video_codec: video_cfg.codec,
            video_spec,
            metrics: RelayMetrics::new(now_inst),
            congested: false,
            max_peers: 0,
            max_uplink_mbps: 0.0,
            pli_tx,
            pli_rx,
            sent_frames: SentFrameWindow::new(),
            rtp_buf: Vec::with_capacity(64),
            totals: RelayStats::default(),
            whip_kf_mismatches: 0,
        }
    }

    /// Returns the number of egress shards owned by this relay.
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Returns the sliding window of recently packetized video frames.
    pub fn sent_frames(&self) -> &SentFrameWindow {
        &self.sent_frames
    }

    /// Returns the active relay-side [`ViewerSession`] for `id`, if present.
    pub fn session(&self, id: &str) -> Option<&ViewerSession> {
        let shard_idx = *self.viewer_shard.get(id)?;
        self.shards[shard_idx].sessions.get(id)
    }

    /// Returns whether a relay-side session currently exists for `id`.
    pub fn has_session(&self, id: &str) -> bool {
        self.session(id).is_some()
    }

    /// Iterates `(viewer_id, session)` across all shards in deterministic shard/id order.
    pub fn all_sessions(&self) -> impl Iterator<Item = (&str, &ViewerSession)> {
        self.shards
            .iter()
            .flat_map(|s| s.sessions.iter().map(|(id, sess)| (id.as_str(), sess)))
    }

    /// Returns total live sessions across all shards.
    pub fn session_count(&self) -> usize {
        self.shards.iter().map(|s| s.sessions.len()).sum()
    }

    /// Returns cumulative `whip::ingest` keyframe-start detector mismatches observed on packet 0.
    pub fn whip_kf_mismatches(&self) -> u64 {
        self.whip_kf_mismatches
    }

    /// Returns aggregate [`PacerStats`] across all shards.
    pub fn pacer_stats(&self) -> PacerStats {
        let mut out = PacerStats {
            queued_bytes: 0,
            queue_len: 0,
            rate_bps: 0.0,
            max_queue: 0,
            congested: self.congested,
        };
        for shard in &self.shards {
            let ps = shard.pacer.snapshot_stats();
            out.queued_bytes += ps.queued_bytes;
            out.queue_len += ps.queue_len;
            out.rate_bps += ps.rate_bps;
            out.max_queue += ps.max_queue;
            out.congested |= ps.congested;
        }
        out
    }

    /// Returns shard 0's [`ShardCounters`] (or combined counter reads via [`Self::totals`]).
    #[cfg(test)]
    pub fn counters(&self) -> &ShardCounters {
        &self.shards[0].counters
    }

    /// Returns the cumulative relay-side stats.
    pub fn totals(&self) -> RelayStats {
        self.totals
    }

    /// Returns whether the relay is currently in congested forwarding mode.
    pub fn is_congested(&self) -> bool {
        self.congested
    }

    /// Returns the shard index with the fewest viewers (matching `ShardPool::dispatch_offer`).
    pub fn pick_least_loaded_shard(&self) -> usize {
        self.shards
            .iter()
            .enumerate()
            .min_by_key(|(_, s)| s.counters.viewers.load(AtomicOrdering::Relaxed))
            .map_or(0, |(idx, _)| idx)
    }

    /// Returns the shard currently holding `id`, if present.
    pub fn shard_of(&self, id: &str) -> Option<usize> {
        self.viewer_shard.get(id).copied()
    }

    /// Configures relay admission peer and uplink bitrate limits (`0` disables each).
    pub fn set_admission(&mut self, max_peers: usize, max_uplink_mbps: f64) {
        self.max_peers = max_peers;
        self.max_uplink_mbps = max_uplink_mbps.max(0.0);
    }

    /// Evaluates relay admission limits matching `ShardPool::dispatch_offer`.
    pub fn check_admission(&mut self, now: SimTime, bypass_admission: bool) -> Result<(), String> {
        if bypass_admission {
            return Ok(());
        }
        if self.metrics.congested {
            self.metrics.record_offer_rejected();
            self.totals.offers_rejected += 1;
            return Err("Host uplink congested".to_string());
        }
        let cur_viewers: usize = self
            .shards
            .iter()
            .map(|s| s.counters.viewers.load(AtomicOrdering::Relaxed))
            .sum();
        if self.max_peers > 0 && cur_viewers >= self.max_peers {
            self.metrics.record_offer_rejected();
            self.totals.offers_rejected += 1;
            return Err(format!("max_peers={}", self.max_peers));
        }
        if self.max_uplink_mbps > 0.0 {
            let in_kbps = self.metrics.in_kbps(now.to_instant());
            let projected_mbps = (in_kbps * (cur_viewers + 1) as f64) / 1_000.0;
            if projected_mbps > self.max_uplink_mbps {
                self.metrics.record_offer_rejected();
                self.totals.offers_rejected += 1;
                return Err(format!(
                    "max_uplink_mbps={:.1} projected={projected_mbps:.1}",
                    self.max_uplink_mbps
                ));
            }
        }
        Ok(())
    }

    /// Admits or replaces a viewer on `shard_id`, running production `insert_viewer_session`.
    pub fn add_viewer(
        &mut self,
        now: SimTime,
        shard_id: usize,
        spec: &ViewerSpec,
        net_id: ViewerId,
        local_addr: SocketAddr,
        net: &RefCell<Net>,
    ) -> Result<Viewer, String> {
        let (mut viewer, offer_sdp, pending) = Viewer::new(
            now,
            spec.id.clone(),
            spec.expect_connect,
            spec.initial_media,
            self.video_codec,
            net_id,
            local_addr,
        );
        let cert = host_cert();
        let shard = &mut self.shards[shard_id];
        let transport = HostTransport::for_shard(net, shard.shard_id, shard.bound.is_dual_stack);
        shard.counters.viewers.fetch_add(1, AtomicOrdering::Relaxed);
        let built = build_viewer_session(
            now.to_instant(),
            spec.id.clone(),
            offer_sdp,
            self.video_spec,
            &shard.bound,
            Some(&cert),
            &mut shard.pacer,
            &transport,
            &shard.counters,
        );
        match built {
            Ok((mut session, ans)) if viewer.accept_answer(pending, &ans).is_ok() => {
                session.video_active = spec.initial_media.video;
                session.audio_active = spec.initial_media.audio;
                session.awaiting_keyframe = spec.initial_media.video;
                session.sync_audio_with_keyframe =
                    spec.initial_media.video && spec.initial_media.audio;
                insert_viewer_session(
                    spec.id.clone(),
                    session,
                    &mut shard.sessions,
                    &mut shard.addr_to_viewer,
                    &mut shard.pacer,
                    &transport,
                    shard.bound.is_dual_stack,
                    &shard.counters,
                );
                viewer.handle_timeout(now);
                viewer.drain(now, &self.sent_frames, net);
                self.viewer_shard.insert(spec.id.clone(), shard_id);
                Ok(viewer)
            }
            Ok(_) => {
                shard.counters.viewers.fetch_sub(1, AtomicOrdering::Relaxed);
                Err("viewer failed to accept SDP answer".into())
            }
            Err(err) => {
                shard.counters.viewers.fetch_sub(1, AtomicOrdering::Relaxed);
                Err(err)
            }
        }
    }

    /// Closes the relay session and releases pacer and counter state for viewer `id`.
    pub fn remove_viewer(&mut self, id: &str, net: &RefCell<Net>) {
        let Some(shard_id) = self.viewer_shard.remove(id) else {
            return;
        };
        let shard = &mut self.shards[shard_id];
        let Some(mut session) = shard.sessions.remove(id) else {
            return;
        };
        if let Some(addr) = session.remote_addr {
            shard.pacer.drop_dest(addr);
        }
        shard.addr_to_viewer.retain(|_, vid| vid != id);
        let transport = HostTransport::for_shard(net, shard.shard_id, shard.bound.is_dual_stack);
        close_viewer(&mut session, &transport, shard.bound.is_dual_stack);
        shard.counters.viewers.fetch_sub(1, AtomicOrdering::Relaxed);
        sync_shard_stats(&shard.sessions, &mut shard.pacer, &shard.counters);
    }

    /// Clears all viewers across every shard via production `clear_shard_viewers`.
    pub fn clear_viewers(&mut self, net: &RefCell<Net>) {
        for shard in &mut self.shards {
            let transport =
                HostTransport::for_shard(net, shard.shard_id, shard.bound.is_dual_stack);
            clear_shard_viewers(
                &mut shard.sessions,
                &mut shard.addr_to_viewer,
                &mut shard.pacer,
                &transport,
                shard.bound.is_dual_stack,
                &shard.counters,
            );
            shard.congested = false;
            shard.session_deadline = None;
            shard.counters.ingest_bps.store(0, AtomicOrdering::Relaxed);
        }
        self.viewer_shard.clear();
        self.congested = false;
        self.metrics.reset_ingest();
    }

    /// Drains all inbound host UDP datagrams across every shard socket.
    pub fn drain_udp(&mut self, now: SimTime, net: &RefCell<Net>) {
        let now_inst = now.to_instant();
        for shard in &mut self.shards {
            if !net.borrow().has_host_packets_shard(shard.shard_id) {
                continue;
            }
            let transport =
                HostTransport::for_shard(net, shard.shard_id, shard.bound.is_dual_stack);
            drain_shard_udp(
                now_inst,
                &transport,
                &mut shard.udp_buf,
                &shard.bound,
                &mut shard.sessions,
                &mut shard.addr_to_viewer,
                &mut shard.pacer,
                &shard.counters,
                &self.pli_tx,
            );
        }
    }

    /// Returns whether any shard requested a keyframe via `force_pli` or the PLI channel.
    pub fn take_pending_pli(&mut self) -> bool {
        let mut saw_pli = self.shards.iter().fold(false, |acc, s| {
            s.counters.force_pli.swap(false, AtomicOrdering::Relaxed) | acc
        });
        while self.pli_rx.try_recv().is_ok() {
            saw_pli = true;
        }
        saw_pli
    }

    /// Packetizes one source frame, records expectations, checks `whip::ingest` keyframe
    /// detection, and fans out RTP across active shards (skipping empty shards).
    pub fn ingest_frame(
        &mut self,
        now: SimTime,
        capture_at: SimTime,
        frame: &EncodedFrame,
        viewers: &mut BTreeMap<String, Viewer>,
        net: &RefCell<Net>,
    ) {
        self.rtp_buf.clear();
        let now_inst = now.to_instant();
        self.packetizer
            .packetize(frame, now_inst, &mut self.rtp_buf);

        if !frame.is_video {
            for shard in &self.shards {
                record_audio_expectation(&shard.sessions, self.rtp_buf.len() as u64, viewers, now);
            }
        } else {
            self.totals.frames += 1;
            self.totals.keyframes += u64::from(frame.is_keyframe);
            if let Some(first) = self.rtp_buf.first() {
                let codec = self.video_spec.map(|(c, _)| c);
                let detected = is_rtp_keyframe_start(codec, &first.payload);
                if detected != frame.is_keyframe {
                    self.whip_kf_mismatches += 1;
                }
                let frame_idx = u64::try_from(frame.pts.max(0)).unwrap_or(0);
                self.sent_frames.push(
                    first.timestamp,
                    SentFrameMeta {
                        pkts: self.rtp_buf.len(),
                        frame_idx,
                        is_keyframe: frame.is_keyframe,
                        emitted_at: capture_at,
                    },
                );
                for shard in &self.shards {
                    record_video_expectation(&shard.sessions, frame_idx, viewers, now);
                }
            }
        }

        for pkt in &self.rtp_buf {
            let len = pkt.payload.len();
            self.totals.rtp_bytes += len as u64;
            self.totals.rtp_pkts += 1;
            self.metrics.record_in(len);
            for shard in &mut self.shards {
                if shard
                    .counters
                    .connected_viewers
                    .load(AtomicOrdering::Relaxed)
                    == 0
                {
                    continue;
                }
                let transport =
                    HostTransport::for_shard(net, shard.shard_id, shard.bound.is_dual_stack);
                fanout_rtp_shard(
                    now_inst,
                    pkt,
                    &mut shard.sessions,
                    &mut shard.pacer,
                    self.congested,
                    &transport,
                    shard.bound.is_dual_stack,
                    &shard.counters,
                    &self.pli_tx,
                );
            }
        }
    }

    /// Drives timers, pacer flushes, and dead-handshake reaping across every shard.
    pub fn tick_and_reap(&mut self, now: SimTime, net: &RefCell<Net>) {
        let now_inst = now.to_instant();
        for shard in &mut self.shards {
            if shard.sessions.is_empty() {
                shard.session_deadline = None;
                continue;
            }
            let transport =
                HostTransport::for_shard(net, shard.shard_id, shard.bound.is_dual_stack);
            shard.session_deadline = tick_and_reap_viewers(
                now_inst,
                &mut shard.sessions,
                &mut shard.addr_to_viewer,
                &mut shard.pacer,
                &transport,
                shard.bound.is_dual_stack,
                &shard.counters,
                &self.pli_tx,
            );
        }
        self.viewer_shard
            .retain(|id, shard_idx| self.shards[*shard_idx].sessions.contains_key(id));
    }

    /// Returns the earliest wakeup deadline across all active relay shards.
    pub fn next_deadline(&self, now: SimTime) -> Option<SimTime> {
        let now_inst = now.to_instant();
        let mut earliest: Option<Instant> = None;
        for shard in &self.shards {
            if shard.sessions.is_empty() {
                continue;
            }
            let mut due = now_inst + SHARD_DEADLINE_FLOOR;
            if let Some(pacer_due) = shard.pacer.next_deadline(now_inst) {
                due = due.min(pacer_due);
            }
            if let Some(sess_due) = shard.session_deadline {
                due = due.min(sess_due);
            }
            earliest = Some(earliest.map_or(due, |cur| cur.min(due)));
        }
        earliest.map(SimTime::from_instant)
    }

    /// Rolls the 1-second ingest snapshot and broadcasts `ingest_bps` to all shards.
    pub fn update_ingest_metrics(&mut self, now: SimTime) {
        let now_inst = now.to_instant();
        let elapsed = now_inst.duration_since(self.metrics.last_tick);
        self.metrics.last_tick = now_inst;
        let total_viewers = self.session_count();
        let snap = self.metrics.take_snapshot(
            elapsed,
            String::new(),
            total_viewers,
            0,
            0,
            0,
            None,
            None,
            None,
        );
        let ingest_bps = ((snap.in_kbps * 1_000.0 / 8.0).max(0.0)) as u64;
        for shard in &self.shards {
            shard
                .counters
                .ingest_bps
                .store(ingest_bps, AtomicOrdering::Relaxed);
        }
    }

    /// Updates production hysteresis congestion mode once per second; returns `Some(new)` on flip.
    pub fn update_congestion(
        &mut self,
        now: SimTime,
        connected: usize,
        congested_viewers: usize,
    ) -> Option<bool> {
        let changed =
            self.metrics
                .update_congestion(now.to_instant(), connected, congested_viewers)?;
        self.congested = changed;
        for shard in &mut self.shards {
            shard.congested = changed;
            shard.pacer.set_congested(changed);
        }
        Some(changed)
    }
}

fn record_audio_expectation(
    sessions: &BTreeMap<String, ViewerSession>,
    pkts: u64,
    viewers: &mut BTreeMap<String, Viewer>,
    now: SimTime,
) {
    for (vid, session) in sessions {
        if session.connected
            && session.rtc.is_alive()
            && session.forwards_audio()
            && let Some(v) = viewers.get_mut(vid)
        {
            v.decoder_mut().on_expected_audio(now, pkts);
        }
    }
}

fn record_video_expectation(
    sessions: &BTreeMap<String, ViewerSession>,
    frame_idx: u64,
    viewers: &mut BTreeMap<String, Viewer>,
    now: SimTime,
) {
    for (vid, session) in sessions {
        if session.connected
            && session.rtc.is_alive()
            && session.video_active
            && let Some(v) = viewers.get_mut(vid)
        {
            let frozen = v.stall == ViewerStall::Frozen;
            v.decoder_mut()
                .on_expected_video(now, frame_idx, session.awaiting_keyframe, frozen);
        }
    }
}
