use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use rand::SeedableRng;
use rand::rngs::StdRng;
use str0m::Candidate;
use str0m::format::{Codec, FormatParams};
use tokio::sync::mpsc;

use crate::relay::metrics::{RelayMetrics, ShardCounters};
use crate::relay::net::BoundCandidates;
use crate::relay::packetize::{EncodedFrame, FramePacketizer};
use crate::relay::{
    ShardPacer, SharedRtp, ViewerSession, build_viewer_session, close_viewer,
    compute_shard_deadline, drain_shard_udp, fanout_rtp_shard, sync_shard_stats,
    tick_and_reap_viewers,
};

use super::net::{SimHostTransport, SimNet};
use super::peers::{SentFrameMeta, SimViewer, SyntheticEncoder};
use super::report::{
    CheckContext, GroupSummary, ScenarioReport, TickSnapshot, TimelineRecorder, ViewerResult,
    evaluate_checks, summarize_group,
};
use super::scenario::{ScenarioConfig, SimAction, ViewerSpec};

/// Runs a deterministic virtual-clock simulation of `tiwi`'s real WebRTC relay shard.
pub fn run_scenario(cfg: &ScenarioConfig, seed: u64) -> ScenarioReport {
    let wall_start = Instant::now();
    let t0 = Instant::now();
    let end_time = t0 + cfg.duration;

    let mut schedule: Vec<(Instant, SimAction)> = Vec::new();
    for v in &cfg.viewers {
        schedule.push((t0 + v.join_at, SimAction::SpawnViewer(Box::new(v.clone()))));
        if let Some(leave) = v.leave_at {
            schedule.push((
                t0 + leave,
                SimAction::DisconnectViewer {
                    viewer_id: v.id.clone(),
                },
            ));
        }
    }
    for a in &cfg.actions {
        schedule.push((t0 + a.at, a.action.clone()));
    }
    schedule.sort_by_key(|(at, _)| *at);

    let mut world = SimWorld::new(cfg, t0, seed);
    let mut sched_idx = 0usize;
    let mut now = t0;
    let mut next_metrics_tick = t0 + Duration::from_secs(1);

    while now <= end_time {
        world.net.borrow_mut().set_now(now);

        while sched_idx < schedule.len() && schedule[sched_idx].0 <= now {
            let action = schedule[sched_idx].1.clone();
            sched_idx += 1;
            world.apply_action(now, action);
        }

        world.deliver_and_drain_host(now);
        world.step_viewers(now);
        world.step_encoder(now);
        world.step_host_timers(now);

        if now >= next_metrics_tick {
            next_metrics_tick += Duration::from_secs(1);
            world.step_metrics_tick(now);
        }

        if now >= end_time {
            break;
        }
        let next_sched = schedule.get(sched_idx).map(|(at, _)| *at);
        now = world.next_deadline(now, end_time, next_metrics_tick, next_sched);
    }

    world.finish(cfg, seed, end_time, wall_start)
}

struct SimWorld {
    t0: Instant,
    net: RefCell<SimNet>,
    base_uplink_rate_mbps: f64,
    base_uplink_loss_rate: f64,
    bound: BoundCandidates,
    encoder: SyntheticEncoder,
    packetizer: FramePacketizer,
    video_spec: Option<(Codec, FormatParams)>,
    counters: ShardCounters,
    metrics: RelayMetrics,
    host_viewers: BTreeMap<String, ViewerSession>,
    addr_to_viewer: HashMap<SocketAddr, String>,
    pacer: ShardPacer,
    congested: bool,
    pli_tx: mpsc::Sender<()>,
    pli_rx: mpsc::Receiver<()>,
    sim_viewers: BTreeMap<String, SimViewer>,
    retired_viewers: Vec<ViewerResult>,
    next_viewer_ip_octet: u16,
    sent_frame_pkts: HashMap<u32, SentFrameMeta>,
    sent_frame_order: VecDeque<u32>,
    recorder: TimelineRecorder,
    total_ticks: u64,
    congested_ticks: u64,
    relay_udp_drops: u64,
    relay_plis: u64,
    frames_buf: Vec<EncodedFrame>,
    rtp_buf: Vec<SharedRtp>,
    udp_buf: [u8; 2048],
}

impl SimWorld {
    fn new(cfg: &ScenarioConfig, t0: Instant, seed: u64) -> Self {
        let host_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let rng = StdRng::seed_from_u64(seed);
        let net = RefCell::new(SimNet::new(
            t0,
            host_addr,
            cfg.host_uplink.clone(),
            cfg.host_downlink.clone(),
            rng,
        ));

        let bound = BoundCandidates {
            local_port: host_addr.port(),
            loopback_addr: host_addr,
            host_addr,
            v6_host_addr: None,
            is_dual_stack: false,
            stun_target: None,
            last_stun_refresh: None,
            rtx_enabled: true,
            candidates: vec![Candidate::host(host_addr, "udp").unwrap()],
        };

        let encoder = SyntheticEncoder::new(cfg.encoder.clone(), t0, seed);
        let video_cfg = encoder.video_config();
        let packetizer = FramePacketizer::new(&video_cfg);
        let video_spec = Some(packetizer.video_spec());
        let (pli_tx, pli_rx) = mpsc::channel::<()>(64);

        Self {
            t0,
            net,
            base_uplink_rate_mbps: cfg.host_uplink.rate_mbps,
            base_uplink_loss_rate: cfg.host_uplink.loss_rate,
            bound,
            encoder,
            packetizer,
            video_spec,
            counters: ShardCounters::new(),
            metrics: RelayMetrics::new(t0),
            host_viewers: BTreeMap::new(),
            addr_to_viewer: HashMap::new(),
            pacer: ShardPacer::new(t0),
            congested: false,
            pli_tx,
            pli_rx,
            sim_viewers: BTreeMap::new(),
            retired_viewers: Vec::new(),
            next_viewer_ip_octet: 10,
            sent_frame_pkts: HashMap::new(),
            sent_frame_order: VecDeque::new(),
            recorder: TimelineRecorder::new(cfg.duration),
            total_ticks: 0,
            congested_ticks: 0,
            relay_udp_drops: 0,
            relay_plis: 0,
            frames_buf: Vec::new(),
            rtp_buf: Vec::new(),
            udp_buf: [0u8; 2048],
        }
    }

    fn spawn_viewer(&mut self, now: Instant, spec: ViewerSpec) {
        let ip_idx = self.next_viewer_ip_octet;
        self.next_viewer_ip_octet = self.next_viewer_ip_octet.wrapping_add(1);
        let addr = SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(
                10,
                1,
                (ip_idx / 250) as u8,
                (ip_idx % 250 + 1) as u8,
            )),
            40_000 + (ip_idx % 20_000),
        );
        {
            let mut net = self.net.borrow_mut();
            net.add_viewer(spec.id.clone(), addr, spec.downlink, spec.uplink);
            if !spec.expect_connect
                && let Some(link) = net.viewer_link_mut(&spec.id)
            {
                link.downlink.blackout = true;
                link.uplink.blackout = true;
            }
        }

        let (mut viewer, offer_sdp, pending) =
            SimViewer::new(now, spec.group, spec.baseline, spec.expect_connect, addr);
        let transport = SimHostTransport(&self.net);
        match build_viewer_session(
            now,
            spec.id.clone(),
            offer_sdp,
            self.video_spec,
            &self.bound,
            None,
            &mut self.pacer,
            &transport,
            &self.counters,
        ) {
            Ok((host_v, answer_sdp)) => {
                if viewer.accept_answer(pending, &answer_sdp).is_ok() {
                    let _ = viewer.rtc.handle_input(str0m::Input::Timeout(now));
                    viewer.drain(now, &self.sent_frame_pkts, |pkt| {
                        self.net.borrow_mut().send_from_viewer(&spec.id, pkt);
                    });
                    self.counters.viewers.fetch_add(1, Ordering::Relaxed);
                    self.host_viewers.insert(spec.id.clone(), host_v);
                    self.sim_viewers.insert(spec.id, viewer);
                } else {
                    self.net.borrow_mut().remove_viewer(&spec.id);
                }
            }
            Err(_) => {
                self.net.borrow_mut().remove_viewer(&spec.id);
            }
        }
    }

    fn disconnect_viewer(&mut self, now: Instant, viewer_id: &str) {
        let host_healthy = self
            .host_viewers
            .get(viewer_id)
            .is_some_and(|hv| hv.connected && hv.rtc.is_alive());
        if let Some(mut v) = self.sim_viewers.remove(viewer_id) {
            v.finalize_freeze(now);
            let survived = v.connected && v.rtc.is_alive() && host_healthy;
            let _ = v.rtc.close();
            v.drain(now, &self.sent_frame_pkts, |pkt| {
                self.net.borrow_mut().send_from_viewer(viewer_id, pkt);
            });
            self.retired_viewers.push(ViewerResult {
                group: v.group,
                baseline: v.baseline,
                expect_connect: v.expect_connect,
                survived,
                telemetry: v.telemetry,
            });
        }
        if let Some(mut hv) = self.host_viewers.remove(viewer_id) {
            if let Some(addr) = hv.remote_addr {
                self.pacer.drop_dest(addr);
            }
            self.addr_to_viewer.retain(|_, vid| vid != viewer_id);
            let transport = SimHostTransport(&self.net);
            close_viewer(&mut hv, &transport, false);
            self.counters.viewers.fetch_sub(1, Ordering::Relaxed);
            sync_shard_stats(&self.host_viewers, &mut self.pacer, &self.counters);
        }
        self.net.borrow_mut().remove_viewer(viewer_id);
    }

    fn apply_action(&mut self, now: Instant, action: SimAction) {
        let t_ms = now.saturating_duration_since(self.t0).as_millis() as u64;
        let t_secs = t_ms / 1_000;
        match action {
            SimAction::SetHostUplinkRate(mbps) => {
                let prev = self.net.borrow().host_uplink.model.rate_mbps;
                self.net.borrow_mut().host_uplink.set_rate_mbps(mbps);
                if prev < self.base_uplink_rate_mbps * 0.99
                    && mbps >= self.base_uplink_rate_mbps * 0.99
                {
                    self.recorder.mark_transient_recovery(t_secs);
                }
                self.recorder.record_event(
                    t_ms,
                    "host_uplink_rate",
                    format!("Host uplink -> {mbps:.1} Mbps"),
                );
            }
            SimAction::SetHostUplinkLoss {
                loss_rate,
                loss_burst_len,
            } => {
                let recovered = loss_rate <= self.base_uplink_loss_rate + 1e-6;
                {
                    let mut net = self.net.borrow_mut();
                    net.host_uplink.model.loss_rate = loss_rate;
                    net.host_uplink.model.loss_burst_len = loss_burst_len;
                }
                self.recorder.record_event(
                    t_ms,
                    "host_uplink_loss",
                    if recovered {
                        "Host uplink loss restored".to_string()
                    } else {
                        format!(
                            "Host uplink loss -> {:.1}% (burst {:.1})",
                            loss_rate * 100.0,
                            loss_burst_len
                        )
                    },
                );
                if recovered {
                    self.recorder.mark_transient_recovery(t_secs);
                }
            }
            SimAction::SetHostDownlinkLoss {
                loss_rate,
                loss_burst_len,
            } => {
                let mut net = self.net.borrow_mut();
                net.host_downlink.model.loss_rate = loss_rate;
                net.host_downlink.model.loss_burst_len = loss_burst_len;
            }
            SimAction::SetHostUplinkDelayMs(delay_ms) => {
                {
                    let mut net = self.net.borrow_mut();
                    net.host_uplink.model.base_delay_ms = delay_ms;
                    net.host_downlink.model.base_delay_ms = delay_ms;
                }
                self.recorder.record_event(
                    t_ms,
                    "host_uplink_delay",
                    format!("Host delay -> {delay_ms:.0}ms"),
                );
            }
            SimAction::SetHostBlackout(blackout) => {
                let was = self.net.borrow().host_uplink.blackout;
                {
                    let mut net = self.net.borrow_mut();
                    net.host_uplink.blackout = blackout;
                    net.host_downlink.blackout = blackout;
                }
                self.recorder.on_host_blackout_change(was, blackout, t_secs);
                self.recorder.record_event(
                    t_ms,
                    "host_blackout",
                    if blackout {
                        "Host uplink blackout started"
                    } else {
                        "Host uplink blackout ended"
                    },
                );
            }
            SimAction::SetViewerBlackout {
                viewer_id,
                blackout,
            } => {
                if let Some(link) = self.net.borrow_mut().viewer_link_mut(&viewer_id) {
                    let was = link.downlink.blackout;
                    link.downlink.blackout = blackout;
                    link.uplink.blackout = blackout;
                    self.recorder
                        .on_viewer_blackout_change(was, blackout, t_secs);
                }
                self.recorder.record_event(
                    t_ms,
                    "viewer_blackout",
                    format!(
                        "{viewer_id} blackout {}",
                        if blackout { "started" } else { "ended" }
                    ),
                );
            }
            SimAction::RebindViewer {
                viewer_id,
                new_port,
            } => {
                let new_addr = self
                    .net
                    .borrow()
                    .viewer_link(&viewer_id)
                    .map(|l| SocketAddr::new(l.public_addr.ip(), new_port));
                if let Some(addr) = new_addr {
                    self.net.borrow_mut().rebind_viewer(&viewer_id, addr);
                }
                self.recorder.mark_transient_recovery(t_secs);
                self.recorder.record_event(
                    t_ms,
                    "nat_rebind",
                    format!("{viewer_id} NAT port -> {new_port}"),
                );
            }
            SimAction::SetViewerStalled { viewer_id, stalled } => {
                if let Some(v) = self.sim_viewers.get_mut(&viewer_id) {
                    v.stalled_read = stalled;
                }
                if !stalled {
                    self.recorder.mark_transient_recovery(t_secs);
                }
                self.recorder.record_event(
                    t_ms,
                    "viewer_stall",
                    format!(
                        "{viewer_id} browser tab {}",
                        if stalled { "backgrounded" } else { "resumed" }
                    ),
                );
            }
            SimAction::SpawnViewer(spec) => {
                if t_ms >= 1_000 {
                    self.recorder.record_event(
                        t_ms,
                        "viewer_join",
                        format!("{} joined ({})", spec.id, spec.group),
                    );
                }
                self.spawn_viewer(now, *spec);
            }
            SimAction::DisconnectViewer { viewer_id } => {
                self.recorder.record_event(
                    t_ms,
                    "viewer_leave",
                    format!("{viewer_id} disconnected"),
                );
                self.disconnect_viewer(now, &viewer_id);
            }
        }
    }

    fn deliver_and_drain_host(&mut self, now: Instant) {
        self.net.borrow_mut().deliver_due(now);
        if self.net.borrow().has_host_packets() {
            let transport = SimHostTransport(&self.net);
            drain_shard_udp(
                now,
                &transport,
                &mut self.udp_buf,
                &self.bound,
                &mut self.host_viewers,
                &mut self.addr_to_viewer,
                &mut self.pacer,
                &self.counters,
                &self.pli_tx,
            );
        }
    }

    fn step_viewers(&mut self, now: Instant) {
        // Note: str0m requires polling output to Timeout after every single handle_input.
        for (vid, v) in &mut self.sim_viewers {
            if !v.stalled_read {
                loop {
                    let pkt = self.net.borrow_mut().pop_viewer_packet(vid);
                    let Some((src, data)) = pkt else { break };
                    v.handle_receive(now, src, &data);
                    v.drain(now, &self.sent_frame_pkts, |out| {
                        self.net.borrow_mut().send_from_viewer(vid, out);
                    });
                }
            }
            v.handle_timeout(now);
            v.drain(now, &self.sent_frame_pkts, |pkt| {
                self.net.borrow_mut().send_from_viewer(vid, pkt);
            });
        }
    }

    fn step_encoder(&mut self, now: Instant) {
        let mut saw_pli = false;
        while self.pli_rx.try_recv().is_ok() {
            saw_pli = true;
        }
        if saw_pli && self.encoder.request_pli(now) {
            self.relay_plis += 1;
        }

        self.encoder.poll_frames(now, &mut self.frames_buf);
        if self.frames_buf.is_empty() {
            return;
        }

        let transport = SimHostTransport(&self.net);
        for frame in &self.frames_buf {
            self.packetizer.packetize(frame, now, &mut self.rtp_buf);
            if !frame.is_video {
                for (vid, hv) in &self.host_viewers {
                    if hv.connected
                        && hv.rtc.is_alive()
                        && let Some(sv) = self.sim_viewers.get_mut(vid)
                    {
                        sv.telemetry.audio_pkts_expected += self.rtp_buf.len() as u64;
                    }
                }
            } else if let Some(first) = self.rtp_buf.first() {
                let ts = first.timestamp;
                let n_pkts = self.rtp_buf.len();
                let frame_idx = frame.pts.max(0) as u64;
                self.sent_frame_pkts.insert(
                    ts,
                    SentFrameMeta {
                        pkts: n_pkts,
                        frame_idx,
                        is_keyframe: frame.is_keyframe,
                        emitted_at: now,
                    },
                );
                self.sent_frame_order.push_back(ts);
                while self.sent_frame_order.len() > 300 {
                    if let Some(old_ts) = self.sent_frame_order.pop_front() {
                        self.sent_frame_pkts.remove(&old_ts);
                    }
                }
                for (vid, hv) in &self.host_viewers {
                    if hv.connected
                        && hv.rtc.is_alive()
                        && let Some(sv) = self.sim_viewers.get_mut(vid)
                    {
                        sv.telemetry.frames_expected += 1;
                        sv.telemetry.pkts_expected += n_pkts as u64;
                        sv.telemetry.last_expected_frame_idx = Some(frame_idx);
                    }
                }
            }
            for pkt in &self.rtp_buf {
                self.metrics.record_in(pkt.payload.len());
                fanout_rtp_shard(
                    now,
                    pkt,
                    &mut self.host_viewers,
                    &mut self.pacer,
                    self.congested,
                    &transport,
                    false,
                    &self.counters,
                    &self.pli_tx,
                );
            }
        }
    }

    fn step_host_timers(&mut self, now: Instant) {
        if self.host_viewers.is_empty() {
            return;
        }
        let transport = SimHostTransport(&self.net);
        tick_and_reap_viewers(
            now,
            &mut self.host_viewers,
            &mut self.addr_to_viewer,
            &mut self.pacer,
            &transport,
            false,
            &self.counters,
            &self.pli_tx,
        );
    }

    fn step_metrics_tick(&mut self, now: Instant) {
        self.total_ticks += 1;
        let (out_bytes, _, drops, _, _, _, connected, congested_viewers) =
            self.counters.take_interval();
        self.relay_udp_drops += drops;

        if let Some(new_congested) =
            self.metrics
                .update_congestion(now, connected, congested_viewers)
        {
            self.congested = new_congested;
            self.pacer.set_congested(self.congested);
            let t_ms = now.saturating_duration_since(self.t0).as_millis() as u64;
            self.recorder.record_event(
                t_ms,
                "congestion_state",
                if self.congested {
                    "Relay entered congested state"
                } else {
                    "Relay cleared congested state"
                },
            );
        }
        if self.congested {
            self.congested_ticks += 1;
        }

        let (host_queue_bytes, cur_host_drops) = {
            let n = self.net.borrow();
            (
                n.host_uplink.queue_depth_bytes(now),
                n.host_uplink.drops.clone(),
            )
        };
        self.recorder.record_tick(TickSnapshot {
            t_secs: self.total_ticks,
            now,
            active_viewers: connected,
            out_bytes,
            relay_udp_drops: drops,
            total_relay_plis: self.relay_plis,
            congested: self.congested,
            sim_viewers: &self.sim_viewers,
            retired_viewers: &self.retired_viewers,
            host_queue_bytes,
            cur_host_drops,
        });
    }

    fn next_deadline(
        &self,
        now: Instant,
        end_time: Instant,
        next_metrics_tick: Instant,
        next_sched: Option<Instant>,
    ) -> Instant {
        let mut next = end_time
            .min(self.encoder.next_deadline())
            .min(next_metrics_tick);
        if let Some(d) = self.net.borrow().next_delivery() {
            next = next.min(d);
        }
        if !self.host_viewers.is_empty() {
            next = next.min(compute_shard_deadline(now, &self.host_viewers, &self.pacer));
        }
        for v in self.sim_viewers.values() {
            if v.rtc.is_alive() {
                next = next.min(v.next_wakeup());
            }
        }
        if let Some(s) = next_sched {
            next = next.min(s);
        }
        // Minimum virtual-clock step quantum to guarantee forward progress when a timer is <= now.
        if next <= now {
            now + Duration::from_micros(250)
        } else {
            next
        }
    }

    fn finish(
        mut self,
        cfg: &ScenarioConfig,
        seed: u64,
        end_time: Instant,
        wall_start: Instant,
    ) -> ScenarioReport {
        let (_, _, drops, _, _, _, _, _) = self.counters.take_interval();
        self.relay_udp_drops += drops;

        let mut all_viewers = self.retired_viewers;
        for (vid, mut v) in self.sim_viewers {
            v.finalize_freeze(end_time);
            let survived = v.connected
                && v.rtc.is_alive()
                && self
                    .host_viewers
                    .get(&vid)
                    .is_some_and(|hv| hv.connected && hv.rtc.is_alive());
            all_viewers.push(ViewerResult {
                group: v.group,
                baseline: v.baseline,
                expect_connect: v.expect_connect,
                survived,
                telemetry: v.telemetry,
            });
        }

        let net_ref = self.net.borrow();
        let host_drops = net_ref.host_uplink.drops.clone();
        let host_downlink_drops = net_ref.host_downlink.drops.clone();
        let viewer_drops = net_ref.viewer_drops();
        drop(net_ref);

        // Exclude intentionally blackholed dead-handshake probes from quality & connectivity stats.
        let real_viewers: Vec<&ViewerResult> =
            all_viewers.iter().filter(|r| r.expect_connect).collect();
        let host_pkts_expected: u64 = real_viewers
            .iter()
            .map(|r| r.telemetry.pkts_expected + r.telemetry.audio_pkts_expected)
            .sum();
        let overall = summarize_group("all", &real_viewers);

        let mut group_names: Vec<&str> = real_viewers.iter().map(|r| r.group.as_str()).collect();
        group_names.sort_unstable();
        group_names.dedup();
        let groups: Vec<GroupSummary> = if group_names.len() > 1 {
            group_names
                .iter()
                .map(|&g| {
                    let subset: Vec<&ViewerResult> = real_viewers
                        .iter()
                        .copied()
                        .filter(|r| r.group == g)
                        .collect();
                    summarize_group(g, &subset)
                })
                .collect()
        } else {
            Vec::new()
        };

        let congested_pct = if self.total_ticks > 0 {
            (self.congested_ticks as f64 / self.total_ticks as f64) * 100.0
        } else {
            0.0
        };

        let cleanup_ok = self.host_viewers.len() == self.counters.viewers.load(Ordering::Relaxed)
            && self
                .addr_to_viewer
                .values()
                .all(|vid| self.host_viewers.contains_key(vid));

        let unreaped_dead_handshakes = cfg
            .viewers
            .iter()
            .filter(|vs| {
                !vs.expect_connect
                    && self.t0 + vs.join_at + Duration::from_secs(22) <= end_time
                    && self.host_viewers.contains_key(&vs.id)
            })
            .count();

        let expected_connects = cfg.viewers.iter().filter(|vs| vs.expect_connect).count();
        let expected_survivors = expected_connects;

        let has_blackout_or_stall = cfg.actions.iter().any(|a| {
            matches!(
                a.action,
                SimAction::SetHostBlackout(true)
                    | SimAction::SetViewerBlackout { blackout: true, .. }
                    | SimAction::SetViewerStalled { stalled: true, .. }
            )
        });

        let actual_load_pct = cfg.host_uplink.rate_cap_mbps().map(|cap| {
            let agg_mbps =
                (cfg.encoder.bitrate_kbps as f64 / 1_000.0) * cfg.peak_concurrent_viewers() as f64;
            (agg_mbps / cap.max(0.1)) * 100.0
        });
        let is_saturated_load = actual_load_pct.is_some_and(|p| p >= 92.0);

        let alerts = evaluate_checks(
            &overall,
            &groups,
            &self.recorder.samples,
            &CheckContext {
                expected_connects,
                expected_survivors,
                unreaped_dead_handshakes,
                in_blackout_ticks: &self.recorder.in_blackout_ticks,
                baseline_frame_pct_ticks: &self.recorder.baseline_frame_pct_ticks,
                has_blackout_or_stall,
                is_saturated_load,
                last_transient_fault_end_secs: self.recorder.last_transient_fault_end_secs,
                sim_secs: cfg.duration.as_secs(),
                congested_pct,
                relay_plis: self.relay_plis,
                relay_udp_drops: self.relay_udp_drops,
                host_pkts_expected,
                host_drops: &host_drops,
                host_downlink_drops: &host_downlink_drops,
                viewer_mtu_drops: viewer_drops.mtu,
                cleanup_ok,
            },
        );

        ScenarioReport {
            name: cfg.name.clone(),
            description: cfg.description.clone(),
            axes: cfg.axes.clone(),
            host_uplink: cfg.host_uplink.clone(),
            actual_load_pct,
            encoder_bitrate_kbps: cfg.encoder.bitrate_kbps,
            encoder_fps: cfg.encoder.fps,
            seed,
            sim_secs: cfg.duration.as_secs(),
            wall_ms: wall_start.elapsed().as_millis() as u64,
            overall: overall.metrics,
            relay_plis: self.relay_plis,
            relay_udp_drops: self.relay_udp_drops,
            congested_pct,
            host_uplink_drops_queue: host_drops.queue,
            host_uplink_drops_mtu: host_drops.mtu,
            host_uplink_drops_loss: host_drops.loss,
            host_downlink_drops_total: host_downlink_drops.total(),
            viewer_link_drops_total: viewer_drops.total(),
            groups,
            events: self.recorder.events,
            timeline: self.recorder.samples,
            alerts,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::scenario::{Bitrate, Churn, Fault, Load, ScenarioSpec, Uplink, ViewerMix};

    #[test]
    fn run_scenario_connects_delivers_and_is_clean() {
        let spec = ScenarioSpec {
            uplink: Uplink::parse("fiber-100m").unwrap(),
            bitrate: Bitrate::parse("8m").unwrap(),
            fps: 60,
            load: Load::parse("2v").unwrap(),
            viewers: ViewerMix::Wired,
            churn: Churn::Steady,
            fault: Fault::None,
        };
        let cfg = spec.build(Duration::from_secs(5), 42, 24);
        let r = run_scenario(&cfg, 42);
        assert_eq!(r.overall.viewers_connected, 2);
        assert_eq!(r.overall.viewers_survived, 2);
        assert!(
            r.overall.frame_delivery_pct > 95.0,
            "got {}",
            r.overall.frame_delivery_pct
        );
        assert!(r.alerts.is_empty(), "unexpected alerts: {:?}", r.alerts);
    }
}
