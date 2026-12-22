//! Simulation universe: the [`World`] type carrying both the action-callback mutators and
//! the caller read surface.
//!
//! [`World`] owns the entities, clock, events, and the action queue. Mutators (`&mut self`)
//! serve action callbacks; reads (`&self`) are the caller's concern, served through the
//! borrowed handle handed out by [`Engine::world`](super::Engine::world). The clock
//! accessors ([`World::now`], [`World::step`], [`World::seed`]) stay here because every
//! action callback needs them.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use crate::random::Seed;

use super::entities::host::{EncoderProfile, EncoderState, EncoderView, Relay, RelayView};
use super::entities::net::{Link, Loss, Net, NetView, RateLimit, ViewerId};
use super::entities::viewer::{MediaState, Viewer, ViewerSpec, ViewerStall, ViewerView};
use super::event::{EventKind, SimEvent};
use super::scheduler::{ActionCallback, Next, ScheduleQueue};
use super::time::SimTime;

/// The simulation universe: entities, clock, events, and scheduled actions.
///
/// Mutators (`&mut self`) serve action callbacks; reads (`&self`) form the caller's
/// observation surface. Physics that advances the run lives in the engine driver, not here.
pub struct World {
    pub(crate) seed: Seed,
    pub(crate) now: SimTime,
    pub(crate) step: u64,
    pub(crate) next_tick: SimTime,
    pub(crate) net: RefCell<Net>,
    pub(crate) encoder: EncoderState,
    pub(crate) relay: Relay,
    pub(crate) viewers: BTreeMap<String, Viewer>,
    /// Viewers that sent DTLS `CloseNotify` and are waiting for relay reaping.
    pub(crate) closing_viewers: Vec<(String, ViewerId)>,
    pub(crate) step_events: Vec<SimEvent>,
    pub(crate) telemetry_events: Vec<SimEvent>,
    pub(crate) pkt_scratch: Vec<u8>,
    pub(crate) actions: ScheduleQueue<ActionCallback>,
}

impl World {
    pub(crate) fn new(
        seed: Seed,
        encoder_profile: EncoderProfile,
        shard_count: usize,
        dual_stack: bool,
    ) -> Self {
        SimTime::reset_run_epoch();
        let start = SimTime::ZERO;
        let host_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let net = RefCell::new(Net::with_shards(
            start,
            host_addr,
            shard_count,
            Link::new(),
            Link::new(),
            seed,
        ));
        let encoder = EncoderState::new(encoder_profile, start, seed);
        let relay = Relay::with_shards(
            start,
            host_addr,
            shard_count,
            dual_stack,
            &encoder.video_config(),
        );

        Self {
            seed,
            now: start,
            step: 0,
            next_tick: SimTime::from_secs(1),
            net,
            encoder,
            relay,
            viewers: BTreeMap::new(),
            closing_viewers: Vec::new(),
            step_events: Vec::with_capacity(16),
            telemetry_events: Vec::new(),
            pkt_scratch: Vec::with_capacity(2048),
            actions: ScheduleQueue::new(),
        }
    }

    // -----------------------------------------------------------------------
    // Read-only accessors
    // -----------------------------------------------------------------------

    /// Returns the simulation root seed.
    pub fn seed(&self) -> Seed {
        self.seed
    }

    /// Returns the current elapsed simulation timestamp.
    pub fn now(&self) -> SimTime {
        self.now
    }

    /// Returns the number of simulation steps executed so far (`0` before the first step).
    pub fn step(&self) -> u64 {
        self.step
    }

    /// Returns a read view of live viewer `id`, if present.
    pub fn viewer(&self, id: &str) -> Option<ViewerView<'_>> {
        self.viewers
            .get(id)
            .map(|viewer| ViewerView::new(viewer, self.relay.session(id), &self.relay))
    }

    /// Iterates read views over all live viewers sorted by identifier.
    pub fn viewers(&self) -> impl Iterator<Item = ViewerView<'_>> + '_ {
        self.viewers
            .values()
            .map(|viewer| ViewerView::new(viewer, self.relay.session(&viewer.id), &self.relay))
    }

    /// Returns a read view of the media encoder.
    pub fn encoder(&self) -> EncoderView<'_> {
        EncoderView::new(&self.encoder)
    }

    /// Returns a read view of the relay shard pool.
    pub fn relay(&self) -> RelayView<'_> {
        RelayView::new(&self.relay)
    }

    /// Returns a read view of the network medium.
    pub fn net(&self) -> NetView<'_> {
        NetView::new(&self.net)
    }

    /// Returns sorted identifiers of viewers currently alive and connected on the relay.
    pub fn connected_viewers(&self) -> Vec<&str> {
        self.viewers
            .iter()
            .filter(|(_, v)| self.relay.viewer_survived(v))
            .map(|(id, _)| id.as_str())
            .collect()
    }

    /// Returns sorted identifiers of all live viewers (including still-handshaking ones).
    pub fn live_viewer_ids(&self) -> Vec<&str> {
        self.viewers.keys().map(String::as_str).collect()
    }

    /// Returns whether viewer `id` exists and remains connected and alive on both sides.
    pub fn viewer_alive(&self, id: &str) -> bool {
        self.viewers
            .get(id)
            .is_some_and(|v| self.relay.viewer_survived(v))
    }

    /// Returns whether relay session, counter, address, and pacer bookkeeping is clean.
    pub fn cleanup_ok(&self) -> bool {
        self.relay.check_cleanup()
    }

    /// Returns the number of dead-handshake viewers unreaped past grace timeout at `now`.
    pub fn unreaped_dead_handshakes(&self) -> usize {
        self.relay.unreaped_dead_handshakes(&self.viewers, self.now)
    }

    /// Returns total unexpected MTU drops (`mtu >= 1280`) across host and viewer links.
    pub fn mtu_drops(&self) -> u64 {
        self.net.borrow().mtu_drops()
    }

    /// Returns cumulative `whip::ingest` keyframe-start detector mismatches on packet 0.
    pub fn whip_kf_mismatches(&self) -> u64 {
        self.relay.whip_kf_mismatches()
    }

    /// Verifies exact packet conservation (`entered == accounted`) across the simulated network.
    pub fn packet_conservation(&self) -> Result<(), (u64, u64)> {
        self.net.borrow().check_conservation().map(|_| ())
    }

    // -----------------------------------------------------------------------
    // Mutable operations (callbacks)
    // -----------------------------------------------------------------------

    /// Schedules a one-shot action callback to execute after `delay` from `now`.
    pub fn after(&mut self, delay: Duration, f: impl FnOnce(&mut World) + 'static) {
        let at = self.now.saturating_add_duration(delay);
        let mut opt = Some(f);
        self.actions.push(
            at,
            Box::new(move |s| {
                if let Some(cb) = opt.take() {
                    cb(s);
                }
                Next::Done
            }),
        );
    }

    /// Replaces the entire host uplink link configuration.
    pub fn set_host_uplink(&mut self, link: Link) {
        let now = self.now;
        let event = EventKind::HostUplink {
            rate: link.rate,
            loss: link.loss,
            base_delay_ms: link.base_delay_ms,
            mtu: link.mtu,
        };
        self.net.borrow_mut().host_uplink.set_cfg(link, now);
        self.push_event(event);
    }

    /// Replaces the entire host downlink link configuration.
    pub fn set_host_downlink(&mut self, link: Link) {
        let now = self.now;
        let event = EventKind::HostDownlink {
            loss: link.loss,
            base_delay_ms: link.base_delay_ms,
        };
        self.net.borrow_mut().host_downlink.set_cfg(link, now);
        self.push_event(event);
    }

    /// Updates only the host uplink shaper/policer rate limit.
    pub fn set_host_uplink_rate(&mut self, rate: RateLimit) {
        self.net.borrow_mut().host_uplink.set_rate(rate, self.now);
        self.push_event(EventKind::HostUplinkRate { rate });
    }

    /// Updates only the host uplink packet loss model.
    pub fn set_host_uplink_loss(&mut self, loss: Loss) {
        self.net.borrow_mut().host_uplink.cfg.loss = loss;
        self.push_event(EventKind::HostUplinkLoss { loss });
    }

    /// Enables or clears bidirectional host blackout.
    pub fn set_host_blackout(&mut self, blackout: bool) {
        {
            let mut n = self.net.borrow_mut();
            n.host_uplink.cfg.blackout = blackout;
            n.host_downlink.cfg.blackout = blackout;
        }
        self.push_event(EventKind::HostBlackout { blackout });
    }

    /// Sets probability (`0.0..=1.0`) that host UDP sends return `WouldBlock`.
    pub fn set_host_would_block(&mut self, prob: f64) {
        self.net.borrow_mut().host_would_block_prob = prob.clamp(0.0, 1.0);
        self.push_event(EventKind::HostWouldBlock { prob });
    }

    /// Sets probability (`0.0..=1.0`) that host UDP sends return a non-`WouldBlock` error.
    pub fn set_host_send_error(&mut self, prob: f64) {
        self.net.borrow_mut().host_send_error_prob = prob.clamp(0.0, 1.0);
    }

    /// Sets probability (`0.0..=1.0`) that host UDP recvs return a non-`WouldBlock` error.
    pub fn set_host_recv_error(&mut self, prob: f64) {
        self.net.borrow_mut().host_recv_error_prob = prob.clamp(0.0, 1.0);
    }

    /// Configures relay admission peer and uplink bitrate limits (`0` disables each).
    pub fn set_relay_admission(&mut self, max_peers: usize, max_uplink_mbps: f64) {
        self.relay.set_admission(max_peers, max_uplink_mbps);
    }

    /// Adjusts the media encoder's target output bitrate in kbps.
    pub fn set_encoder_bitrate(&mut self, kbps: u32) {
        self.encoder.set_bitrate_kbps(kbps);
        self.push_event(EventKind::EncoderBitrate { kbps });
    }

    /// Spawns a simulated viewer from `spec` at the current timestamp (no-op if `spec.id` exists).
    pub fn spawn_viewer(&mut self, spec: ViewerSpec) {
        if self.viewers.contains_key(&spec.id)
            || self.closing_viewers.iter().any(|(id, _)| id == &spec.id)
        {
            return;
        }
        let shard_id = self.relay.pick_least_loaded_shard();
        self.spawn_viewer_on_shard(spec, shard_id, false);
    }

    /// Replaces an existing live viewer with a fresh offer carrying the same `spec.id`
    /// on the same shard, exercising production `insert_viewer_session` cleanup.
    pub fn replace_viewer(&mut self, spec: ViewerSpec) {
        let Some(shard_id) = self.relay.shard_of(&spec.id) else {
            self.spawn_viewer(spec);
            return;
        };
        if let Some(mut old) = self.viewers.remove(&spec.id) {
            old.finalize_freeze(self.now);
            let survived = self.relay.viewer_survived(&old);
            old.close();
            old.drain(self.now, self.relay.sent_frames(), &self.net);
            old.drain_telemetry_into(&mut self.telemetry_events);
            self.net.borrow_mut().remove_viewer(old.net_id);
            self.push_event(EventKind::ViewerLeave {
                id: spec.id.clone(),
                survived,
            });
        }
        self.spawn_viewer_on_shard(spec, shard_id, true);
    }

    fn spawn_viewer_on_shard(&mut self, spec: ViewerSpec, shard_id: usize, is_replace: bool) {
        let now = self.now;
        if !is_replace && let Err(reason) = self.relay.check_admission(now, spec.bypass_admission) {
            self.push_event(EventKind::OfferRejected {
                id: spec.id.clone(),
                reason,
            });
            return;
        }

        let (net_id, addr) = self.net.borrow_mut().add_viewer_on_shard(
            shard_id,
            spec.downlink.clone(),
            spec.uplink.clone(),
        );
        match self
            .relay
            .add_viewer(now, shard_id, &spec, net_id, addr, &self.net)
        {
            Ok(viewer) => {
                let id = viewer.id.clone();
                self.viewers.insert(id.clone(), viewer);
                self.push_event(EventKind::ViewerJoin {
                    id,
                    expect_connect: spec.expect_connect,
                    down_rate: spec.downlink.rate,
                    down_delay_ms: spec.downlink.base_delay_ms,
                });
            }
            Err(reason) => {
                if is_replace {
                    self.relay.remove_viewer(&spec.id, &self.net);
                }
                self.net.borrow_mut().remove_viewer(net_id);
                self.push_event(EventKind::OfferRejected {
                    id: spec.id,
                    reason,
                });
            }
        }
    }

    /// Replaces a live viewer's downlink and uplink impairment configurations.
    pub fn set_viewer_links(&mut self, id: &str, downlink: Link, uplink: Link) {
        if let Some(v) = self.viewers.get(id) {
            self.net
                .borrow_mut()
                .set_viewer_links(v.net_id, downlink, uplink);
        }
    }

    /// Simulates a viewer NAT source-port rebind.
    pub fn rebind_viewer(&mut self, id: &str) {
        self.rebind_viewer_ext(id, false);
    }

    /// Simulates a viewer NAT rebind, optionally changing the viewer's public IP address.
    pub fn rebind_viewer_ext(&mut self, id: &str, change_ip: bool) {
        let new_addr = self
            .viewers
            .get(id)
            .and_then(|v| self.net.borrow_mut().rebind_viewer_ext(v.net_id, change_ip));
        if let Some(addr) = new_addr {
            self.push_event(EventKind::NatRebind {
                id: id.to_owned(),
                port: addr.port(),
            });
        }
    }

    /// Sets the playback/process stall mode on viewer `id` (no-op if viewer departed).
    pub fn set_viewer_stall(&mut self, id: &str, stall: ViewerStall) {
        let Some(v) = self.viewers.get_mut(id) else {
            return;
        };
        v.stall = stall;
        self.push_event(EventKind::ViewerStall {
            id: id.to_owned(),
            stall,
        });
    }

    /// Switches audio/video subscription state for viewer `id` over the `"player"` data channel.
    pub fn set_viewer_media(&mut self, id: &str, media: MediaState) {
        let now = self.now;
        if let Some(v) = self.viewers.get_mut(id) {
            v.set_media(now, media);
            v.drain_telemetry_into(&mut self.telemetry_events);
        }
        self.push_event(EventKind::ViewerMedia {
            id: id.to_owned(),
            media,
        });
    }

    /// Gracefully closes viewer `id` by sending DTLS `CloseNotify` and letting the relay
    /// reap the session via `drain_shard_udp` and `tick_and_reap_viewers`.
    pub fn close_viewer_graceful(&mut self, id: &str) {
        let Some(mut v) = self.viewers.remove(id) else {
            return;
        };
        v.finalize_freeze(self.now);
        let survived = self.relay.viewer_survived(&v);
        v.close();
        v.drain(self.now, self.relay.sent_frames(), &self.net);
        v.drain_telemetry_into(&mut self.telemetry_events);
        self.closing_viewers.push((id.to_owned(), v.net_id));
        self.push_event(EventKind::ViewerLeave {
            id: id.to_owned(),
            survived,
        });
    }

    /// Immediately disconnects viewer `id` and removes its relay session synchronously.
    pub fn disconnect_viewer(&mut self, id: &str) {
        if let Some(mut v) = self.viewers.remove(id) {
            v.finalize_freeze(self.now);
            let survived = self.relay.viewer_survived(&v);
            v.close();
            v.drain(self.now, self.relay.sent_frames(), &self.net);
            v.drain_telemetry_into(&mut self.telemetry_events);
            self.relay.remove_viewer(id, &self.net);
            self.net.borrow_mut().remove_viewer(v.net_id);
            self.push_event(EventKind::ViewerLeave {
                id: id.to_owned(),
                survived,
            });
        } else {
            self.relay.remove_viewer(id, &self.net);
            self.push_event(EventKind::ViewerLeave {
                id: id.to_owned(),
                survived: false,
            });
        }
    }

    /// Clears all viewer sessions across every shard via production `clear_shard_viewers`
    /// (modeling a stream restart).
    pub fn clear_viewers(&mut self) {
        let departed: Vec<(String, Viewer)> =
            std::mem::take(&mut self.viewers).into_iter().collect();
        for (id, mut v) in departed {
            v.finalize_freeze(self.now);
            let survived = self.relay.viewer_survived(&v);
            v.close();
            v.drain(self.now, self.relay.sent_frames(), &self.net);
            v.drain_telemetry_into(&mut self.telemetry_events);
            self.net.borrow_mut().remove_viewer(v.net_id);
            self.push_event(EventKind::ViewerLeave { id, survived });
        }
        for (_, net_id) in self.closing_viewers.drain(..) {
            self.net.borrow_mut().remove_viewer(net_id);
        }
        self.relay.clear_viewers(&self.net);
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    pub(crate) fn push_event(&mut self, kind: EventKind) {
        match kind.target() {
            Some(target) => tracing::info!(kind = kind.as_str(), target, detail = %kind.detail()),
            None => tracing::info!(kind = kind.as_str(), detail = %kind.detail()),
        }
        self.step_events.push((self.now, kind));
    }
}
