//! Self-contained pure discrete-event simulation engine with a narrow callback interface.
//!
//! [`Engine`] owns the simulated universe ([`World`]) and advances it one iteration at a
//! time via [`Engine::step`]; the caller owns the loop and termination. Events produced
//! during a step are read back with [`Engine::step_events`]; world state is read through
//! the borrowed [`World`] handle handed out by [`Engine::world`].

mod crypto;
mod entities;
mod event;
mod scheduler;
mod time;
mod world;

pub use entities::host::{EncoderProfile, EncoderStats, EncoderView, RelayStats, RelayView};
pub use entities::net::{
    DropDirection, DropReason, Jitter, Link, Loss, NetView, RateLimit, TrafficClass,
    WouldBlockCounters,
};
pub use entities::viewer::{MediaState, ViewerSpec, ViewerStall, ViewerView};
pub use event::{EventKind, SimEvent};
pub use scheduler::Next;
pub use time::{SimTime, current_sim_time};
pub use world::World;

use std::ops::ControlFlow;

use crate::random::Seed;

use crypto::init_str0m_for_seed;
use scheduler::ActionCallback;
use time::set_current_sim_time;

const IDLE_STEP_FALLBACK_US: u64 = 250;

/// Pure callback-driven discrete-event simulation engine owning one simulated universe.
///
/// The engine owns no loop and no horizon: [`Engine::step`] runs exactly one simulation
/// iteration and reports whether the run continues. Termination is the caller's decision —
/// stop calling [`Engine::step`], or let a scheduled action return [`Next::Stop`]. Events
/// produced during a step are read back with [`Engine::step_events`] until the next step
/// resets the batch.
pub struct Engine {
    world: World,
}

impl Engine {
    /// Creates a new single-shard IPv4 simulation engine for `(seed, encoder)`.
    pub fn new(seed: Seed, encoder: EncoderProfile) -> Self {
        Self::with_topology(seed, encoder, 1, false)
    }

    /// Creates a new simulation engine with `shard_count` egress shards and optional
    /// dual-stack IPv4-mapped IPv6 socket conversion.
    pub fn with_topology(
        seed: Seed,
        encoder: EncoderProfile,
        shard_count: usize,
        dual_stack: bool,
    ) -> Self {
        Self {
            world: World::new(seed, encoder, shard_count, dual_stack),
        }
    }

    /// Returns the simulation root seed.
    pub fn seed(&self) -> Seed {
        self.world.seed()
    }

    /// Returns the current elapsed simulation timestamp.
    pub fn now(&self) -> SimTime {
        self.world.now()
    }

    /// Returns a borrowed read-only handle over the simulated universe.
    pub fn world(&self) -> &World {
        &self.world
    }

    /// Registers a self-rescheduling action callback starting at elapsed timestamp `at`.
    pub fn schedule(
        &mut self,
        at: SimTime,
        f: impl FnMut(&mut World) -> Next + 'static,
    ) -> &mut Self {
        self.world.actions.push(at, Box::new(f));
        self
    }

    /// Runs one simulation iteration and returns whether the run should continue.
    ///
    /// Returns `false` when a scheduled action requests halt ([`Next::Stop`]). The first call
    /// initializes `str0m` crypto and runs at [`SimTime::ZERO`]; subsequent
    /// calls advance the clock to the next deadline before executing so [`Engine::now`] and
    /// [`World::step`] reflect the step that just ran when this returns. Events produced during
    /// the step accumulate in the engine and are read back with [`Engine::step_events`] until
    /// the next [`Engine::step`] resets the batch.
    pub fn step(&mut self) -> bool {
        let world = &mut self.world;
        if world.step == 0 {
            init_str0m_for_seed(world.seed());
        } else {
            let action_next = world.actions.next_at();
            advance_clock(world, action_next);
        }
        world.step += 1;
        world.step_events.clear();
        world.telemetry_events.clear();
        set_current_sim_time(world.now);
        world.net.borrow_mut().now = world.now;
        if run_due_actions(world).is_break() {
            drain_net_drops(world);
            return false;
        }
        deliver_network_and_relay(world);
        step_viewers(world);
        step_source(world);
        drain_telemetry(world);
        world.relay.tick_and_reap(world.now, &world.net);
        reap_closing_net_handles(world);

        if world.now >= world.next_tick {
            on_second_tick(world);
        }
        drain_net_drops(world);
        true
    }

    /// Returns the simulation events produced during the most recent [`Engine::step`].
    ///
    /// The batch is reset at the start of every step: a caller that skips reading one step's
    /// events loses them.
    pub fn step_events(&self) -> &[SimEvent] {
        &self.world.step_events
    }

    /// Returns the viewer telemetry facts produced during the most recent [`Engine::step`].
    ///
    /// Unlike [`Engine::step_events`], this stream is neither logged nor traced — it is the
    /// precise per-frame/per-sample record the caller aggregates into telemetry itself. The
    /// batch is reset at the start of every step.
    pub fn telemetry_events(&self) -> &[SimEvent] {
        &self.world.telemetry_events
    }
}

fn run_due_actions(world: &mut World) -> ControlFlow<()> {
    for slot in world.actions.take_every_step() {
        if let Some(cb) = world.actions.take_slot(slot)
            && invoke_action(slot, cb, world).is_break()
        {
            return ControlFlow::Break(());
        }
    }
    while let Some((slot, cb)) = world.actions.pop_heap(world.now) {
        if invoke_action(slot, cb, world).is_break() {
            return ControlFlow::Break(());
        }
    }
    ControlFlow::Continue(())
}

fn invoke_action(slot: usize, mut cb: ActionCallback, world: &mut World) -> ControlFlow<()> {
    let now = world.now;
    let next = cb(world);
    world.actions.finish_slot(slot, now, next, cb)
}

fn drain_net_drops(world: &mut World) {
    let drops = world.net.borrow_mut().take_pending_drops();
    for (direction, reason, is_media) in drops {
        world.push_event(EventKind::NetDrop {
            direction,
            reason,
            class: if is_media {
                TrafficClass::Media
            } else {
                TrafficClass::Ctrl
            },
        });
    }
}

fn deliver_network_and_relay(world: &mut World) {
    world.net.borrow_mut().deliver_due(world.now);
    world.relay.drain_udp(world.now, &world.net);
}

fn step_viewers(world: &mut World) {
    let now = world.now;
    let sent_frames = world.relay.sent_frames();
    for v in world.viewers.values_mut() {
        if v.stall == ViewerStall::Frozen {
            continue;
        }
        if v.stall == ViewerStall::None {
            loop {
                let pkt = world
                    .net
                    .borrow_mut()
                    .pop_viewer_packet(v.net_id, &mut world.pkt_scratch);
                let Some(src) = pkt else { break };
                v.handle_receive(now, src, &world.pkt_scratch);
                v.drain(now, sent_frames, &world.net);
            }
        }
        v.handle_timeout(now);
        v.drain(now, sent_frames, &world.net);
    }
}

fn step_source(world: &mut World) {
    let now = world.now;
    if world.relay.take_pending_pli() && world.encoder.request_pli(now) {
        world.push_event(EventKind::PliSent);
    }
    let relay = &mut world.relay;
    let viewers = &mut world.viewers;
    let net = &world.net;
    if let Some(stall_dur) = world.encoder.poll_each(now, |frame, cap_at| {
        relay.ingest_frame(now, cap_at, frame, viewers, net);
    }) {
        let stall_ms = u64::try_from(stall_dur.as_millis()).unwrap_or(u64::MAX);
        world.push_event(EventKind::EncoderStall { stall_ms });
    }
}

/// Drains each viewer's accumulated telemetry facts into the world's telemetry batch.
fn reap_closing_net_handles(world: &mut World) {
    if world.closing_viewers.is_empty() {
        return;
    }
    let relay = &world.relay;
    let net = &world.net;
    world.closing_viewers.retain(|(id, net_id)| {
        if relay.has_session(id) {
            true
        } else {
            net.borrow_mut().remove_viewer(*net_id);
            false
        }
    });
}

fn drain_telemetry(world: &mut World) {
    for v in world.viewers.values_mut() {
        v.drain_telemetry_into(&mut world.telemetry_events);
    }
}

fn on_second_tick(world: &mut World) {
    world.next_tick = world.next_tick.saturating_add_micros(1_000_000);
    let interval = world.relay.collect_interval();

    if let Some(new_cong) =
        world
            .relay
            .update_congestion(world.now, interval.connected, interval.congested_viewers)
    {
        world.push_event(EventKind::RelayCongested {
            congested: new_cong,
        });
    }
    world.relay.update_ingest_metrics(world.now);
}

fn advance_clock(world: &mut World, action_next: Option<SimTime>) {
    let mut next = world.encoder.next_deadline().min(world.next_tick);
    if let Some(d) = world.net.borrow().next_event_at() {
        next = next.min(d);
    }
    if let Some(d) = action_next {
        next = next.min(d);
    }
    if let Some(d) = world.relay.next_deadline(world.now) {
        next = next.min(d);
    }
    for v in world.viewers.values() {
        if v.is_alive() && v.stall != ViewerStall::Frozen {
            next = next.min(v.next_wakeup());
        }
    }
    world.now = if next <= world.now {
        world.now.saturating_add_micros(IDLE_STEP_FALLBACK_US)
    } else {
        next
    };
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::engine::entities::host::encoder::EncoderProfile;
    use crate::engine::entities::net::Link;
    use crate::engine::entities::viewer::{MediaState, ViewerSpec};
    use crate::random::Seed;

    use super::{DropDirection, DropReason, Engine, EventKind, Next, SimEvent, SimTime, World};

    /// Test-local one-shot sugar over [`Engine::schedule`] (the harness owns the public one-shot API).
    fn once_at(sim: &mut Engine, at: SimTime, f: impl FnOnce(&mut World) + 'static) {
        let mut opt = Some(f);
        sim.schedule(at, move |s| {
            if let Some(cb) = opt.take() {
                cb(s);
            }
            Next::Done
        });
    }

    fn set_media_at(sim: &mut Engine, at_ms: u64, id: &'static str, media: MediaState) {
        once_at(sim, SimTime::from_millis(at_ms), move |w| {
            if w.viewer(id).is_some() {
                w.set_viewer_media(id, media);
            }
        });
    }

    /// Drives [`Engine::step`] until a scheduled stop action halts the run, collecting
    /// the emitted telemetry facts.
    fn drive(sim: &mut Engine, horizon: SimTime) -> Vec<SimEvent> {
        sim.schedule(horizon, |_s| Next::Stop);
        let mut telemetry: Vec<SimEvent> = Vec::new();
        while sim.step() {
            telemetry.extend(sim.telemetry_events().iter().cloned());
        }
        telemetry
    }

    #[test]
    fn callback_media_state_combinations_cover_all_transitions() {
        let mut sim = Engine::new(
            Seed(42),
            EncoderProfile::cbr(4_000, 30).pli_cooldown(Duration::from_millis(500)),
        );
        once_at(&mut sim, SimTime::ZERO, |w| {
            for (idx, media) in MediaState::ALL.into_iter().enumerate() {
                w.after(Duration::from_millis(idx as u64 * 50), move |w| {
                    w.spawn_viewer(
                        ViewerSpec::new(format!("v{idx}"))
                            .initial_media(media)
                            .downlink(Link::new().delay(10.0))
                            .uplink(Link::new().delay(10.0)),
                    );
                });
            }
        });

        set_media_at(&mut sim, 70, "v1", MediaState::PLAYING);

        let mut t_ms = 1_500u64;
        for &from in &MediaState::ALL {
            set_media_at(&mut sim, t_ms, "v0", from);
            t_ms += 600;
            for &to in &MediaState::ALL {
                if to == from {
                    continue;
                }
                set_media_at(&mut sim, t_ms, "v0", to);
                set_media_at(&mut sim, t_ms + 300, "v0", from);
                t_ms += 600;
            }
        }

        once_at(&mut sim, SimTime::from_millis(t_ms + 200), |w| {
            for idx in 0..4 {
                if w.viewer(&format!("v{idx}")).is_some() {
                    w.set_viewer_media(&format!("v{idx}"), MediaState::PLAYING);
                }
            }
        });

        let telemetry = drive(&mut sim, SimTime::from_secs(20));

        let w = sim.world();
        assert!(w.cleanup_ok());
        assert_eq!(w.mtu_drops(), 0);
        let window_start = SimTime::from_secs(17);
        let window_end = SimTime::from_secs(20);
        for idx in 0..4 {
            let id = format!("v{idx}");
            let v = w.viewer(&id).expect("viewer present");
            assert!(v.survived(), "{id} failed");

            let mut connected = false;
            let mut bitstream_invalid = 0u64;
            let mut expected_active = 0u64;
            let mut contiguous = 0u64;
            let mut audio_rx = 0u64;
            let mut audio_expected = 0u64;
            for (at, kind) in &telemetry {
                if kind.target() != Some(id.as_str()) {
                    continue;
                }
                match kind {
                    EventKind::Connected { .. } => connected = true,
                    EventKind::FrameBitstreamInvalid { .. } => bitstream_invalid += 1,
                    EventKind::FrameExpected { active: true, .. }
                        if *at >= window_start && *at < window_end =>
                    {
                        expected_active += 1
                    }
                    EventKind::FrameDecoded {
                        contiguous: true, ..
                    } if *at >= window_start && *at < window_end => contiguous += 1,
                    EventKind::AudioRx { .. } => audio_rx += 1,
                    EventKind::AudioExpected { pkts, .. } => audio_expected += pkts,
                    _ => {}
                }
            }

            assert!(connected, "{id} never connected");
            assert_eq!(bitstream_invalid, 0, "{id} bitstream invalid");

            let dec_pct = contiguous as f64 * 100.0 / expected_active.max(1) as f64;
            assert!(
                expected_active > 0 && dec_pct >= 80.0,
                "{id} recovery decodable={dec_pct:.1}%"
            );

            let audio_pct = audio_rx as f64 * 100.0 / audio_expected.max(1) as f64;
            assert!(
                audio_expected > 0 && audio_pct >= 80.0,
                "{id} audio={audio_pct:.1}%"
            );
        }
    }

    #[test]
    fn net_drop_events_are_emitted_per_dropped_packet() {
        let mut sim = Engine::new(Seed(7), EncoderProfile::cbr(8_000, 60));
        once_at(&mut sim, SimTime::ZERO, |w| {
            w.spawn_viewer(ViewerSpec::new("v0"));
        });
        once_at(&mut sim, SimTime::from_millis(100), |w| {
            w.set_host_blackout(true)
        });
        sim.schedule(SimTime::from_secs(2), |_s| Next::Stop);

        let mut blackout_drops = 0u64;
        while sim.step() {
            for (_, kind) in sim.step_events() {
                if let EventKind::NetDrop {
                    direction, reason, ..
                } = kind
                    && *direction == DropDirection::HostUplink
                    && *reason == DropReason::Blackout
                {
                    blackout_drops += 1;
                }
            }
        }
        assert!(
            blackout_drops > 0,
            "expected host uplink blackout drop events"
        );
    }

    #[test]
    fn next_schedule_step_zero_events_and_early_stop() {
        let mut sim = Engine::new(Seed(11), EncoderProfile::cbr(8_000, 60));
        once_at(&mut sim, SimTime::ZERO, |w| {
            w.spawn_viewer(ViewerSpec::new("v0"));
        });
        sim.schedule(SimTime::from_secs(2), |w| {
            w.disconnect_viewer("v0");
            Next::Done
        });
        sim.schedule(SimTime::from_millis(100), |w| {
            if w.now() < SimTime::from_millis(300) {
                w.set_encoder_bitrate(6_000);
                Next::At(w.now() + Duration::from_millis(100))
            } else {
                Next::Done
            }
        });

        sim.schedule(SimTime::from_secs(3), |_s| Next::Stop);

        let mut steps_seen = Vec::new();
        let mut join_seen = false;
        let mut leave_seen = false;

        let mut continued = true;
        while continued && sim.now() <= SimTime::from_secs(5) {
            continued = sim.step();
            steps_seen.push((sim.world().step(), sim.now().to_duration()));
            for (_, kind) in sim.step_events() {
                if let EventKind::ViewerJoin { id, .. } = kind
                    && id.as_str() == "v0"
                {
                    join_seen = true;
                }
                if let EventKind::ViewerLeave { id, .. } = kind
                    && id.as_str() == "v0"
                {
                    leave_seen = true;
                }
            }
        }
        assert_eq!(steps_seen[0], (1, Duration::ZERO));
        assert_eq!(steps_seen[1].0, 2);
        assert!(steps_seen[1].1 > Duration::ZERO);
        assert_eq!(steps_seen[2].0, 3);
        assert!(join_seen);
        assert!(leave_seen);
        assert!(!continued);
        assert_eq!(sim.now().to_duration(), Duration::from_secs(3));
    }

    #[test]
    fn admission_rejects_when_congested_and_ingest_bps_updates_each_second() {
        use std::sync::atomic::Ordering;

        let mut sim = Engine::new(Seed(5), EncoderProfile::cbr(4_000, 30));
        once_at(&mut sim, SimTime::ZERO, |w| {
            w.set_relay_admission(0, 100.0);
            w.spawn_viewer(ViewerSpec::new("v0"));
        });
        once_at(&mut sim, SimTime::from_millis(1_100), |w| {
            w.relay.update_congestion(w.now(), 2, 2);
            w.relay
                .update_congestion(w.now() + Duration::from_secs(1), 2, 2);
            assert!(w.relay().is_congested());
            w.spawn_viewer(ViewerSpec::new("blocked"));
            w.spawn_viewer(ViewerSpec::new("bypass").bypass_admission(true));
        });
        sim.schedule(SimTime::from_millis(1_200), |_s| Next::Stop);

        let mut rejected_blocked = false;
        while sim.step() {
            for (_, kind) in sim.step_events() {
                if let EventKind::OfferRejected { id, reason } = kind
                    && id == "blocked"
                    && reason.contains("congested")
                {
                    rejected_blocked = true;
                }
            }
        }
        assert!(rejected_blocked, "expected congested offer rejection");
        assert!(sim.world().viewer("blocked").is_none());
        assert!(sim.world().viewer("bypass").is_some());
        assert!(
            sim.world()
                .relay
                .counters()
                .ingest_bps
                .load(Ordering::Relaxed)
                > 0,
            "expected 1-second tick to populate counters.ingest_bps"
        );
    }

    #[test]
    fn h265_and_av1_stream_end_to_end_with_zero_invalid_or_kf_mismatches() {
        use tiwi_daemon::direct::packetize::VideoCodec;

        for codec in [VideoCodec::H265, VideoCodec::Av1] {
            let mut sim = Engine::with_topology(
                Seed(21),
                EncoderProfile::cbr(4_000, 30)
                    .codec(codec)
                    .pli_cooldown(Duration::from_millis(500)),
                2,
                true,
            );
            once_at(&mut sim, SimTime::ZERO, |w| {
                w.spawn_viewer(
                    ViewerSpec::new("v0")
                        .downlink(Link::new().delay(10.0))
                        .uplink(Link::new().delay(10.0)),
                );
            });
            let telemetry = drive(&mut sim, SimTime::from_secs(4));
            let w = sim.world();
            assert!(w.cleanup_ok(), "{codec:?} cleanup failed");
            assert_eq!(w.mtu_drops(), 0, "{codec:?} unexpected mtu drops");
            assert_eq!(w.whip_kf_mismatches(), 0, "{codec:?} kf mismatch");
            assert!(w.packet_conservation().is_ok(), "{codec:?} conservation");
            let decoded = telemetry
                .iter()
                .filter(|(_, k)| matches!(k, EventKind::FrameDecoded { .. }))
                .count();
            let invalid = telemetry
                .iter()
                .filter(|(_, k)| matches!(k, EventKind::FrameBitstreamInvalid { .. }))
                .count();
            assert_eq!(invalid, 0, "{codec:?} invalid frames");
            assert!(decoded >= 30, "{codec:?} decoded only {decoded} frames");
        }
    }

    #[test]
    fn multi_shard_graceful_close_replace_and_clear_keep_bookkeeping_clean() {
        let mut sim = Engine::with_topology(
            Seed(13),
            EncoderProfile::cbr(4_000, 30).pli_cooldown(Duration::from_millis(500)),
            3,
            true,
        );
        once_at(&mut sim, SimTime::ZERO, |w| {
            for i in 0..3 {
                w.spawn_viewer(
                    ViewerSpec::new(format!("v{i}"))
                        .downlink(Link::new().delay(5.0))
                        .uplink(Link::new().delay(5.0)),
                );
            }
        });
        once_at(&mut sim, SimTime::from_secs(1), |w| {
            w.replace_viewer(
                ViewerSpec::new("v0")
                    .downlink(Link::new().delay(5.0))
                    .uplink(Link::new().delay(5.0)),
            );
            w.close_viewer_graceful("v1");
        });
        once_at(&mut sim, SimTime::from_secs(2), |w| {
            assert_eq!(w.relay().sessions().count(), 2, "v1 reaped via CloseNotify");
            w.clear_viewers();
            assert_eq!(w.relay().sessions().count(), 0);
        });
        let _ = drive(&mut sim, SimTime::from_secs(3));
        let w = sim.world();
        assert!(w.cleanup_ok());
        assert!(w.closing_viewers.is_empty());
        assert!(w.packet_conservation().is_ok());
    }
}
