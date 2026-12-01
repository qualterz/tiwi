use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::ops::AddAssign;
use std::time::{Duration, Instant};

use rand::Rng;
use rand::rngs::StdRng;
use serde::Serialize;

use crate::relay::UdpTransport;

const IP_UDP_OVERHEAD: usize = 28;
/// Simulated per-viewer OS UDP socket receive buffer cap (~300 KB at 1200B/pkt).
const VIEWER_RECV_BUF_PACKETS: usize = 256;

/// Configurable statistical model for one directed 2-hop link segment (Streamer ISP or Viewer ISP).
///
/// - Bandwidth & congestion: single-scalar backlog (`busy_until`) with linear drop ramp
///   between `soft_buffer_ms` and `max_buffer_ms` (`soft == max` = tail-drop/policer;
///   `soft < max` = AQM early drop).
/// - Delay & jitter: `base_delay_ms` + heavy-tailed Log-Normal jitter (`jitter_ms`, `jitter_tail`).
/// - Loss: 2-state Markov burst loss parameterized directly by `(loss_rate, loss_burst_len)`.
/// - Path constraints: `reorder_prob` and `mtu`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LinkModel {
    /// Bandwidth cap in Mbps (`0.0` = unlimited).
    pub rate_mbps: f64,
    /// Base one-way propagation delay in ms (access medium + geographic distance).
    pub base_delay_ms: f64,
    /// Typical jitter scale in ms (`0.0` = no jitter).
    pub jitter_ms: f64,
    /// Heavy-tail log-normal sigma (`0.0` = bounded uniform `[0, jitter_ms]`, `>0.0` = heavy tail).
    pub jitter_tail: f64,
    /// Soft queue-delay threshold in ms where statistical congestion drop probability ramps `0..1`.
    pub soft_buffer_ms: f64,
    /// Hard queue-delay ceiling in ms (`0.0` when `rate_mbps == 0.0`).
    pub max_buffer_ms: f64,
    /// Steady-state packet loss probability (`0.0..=1.0`).
    pub loss_rate: f64,
    /// Mean consecutive dropped packets per loss episode (`1.0` = independent random, `>1.0` = bursty).
    pub loss_burst_len: f64,
    /// Out-of-order probability (`0.0..=1.0`).
    pub reorder_prob: f64,
    /// Path MTU in bytes (`0` = unlimited). Drops datagrams where `payload.len() + 28 > mtu`.
    pub mtu: usize,
}

impl Default for LinkModel {
    fn default() -> Self {
        Self::unlimited()
    }
}

impl LinkModel {
    /// Unconstrained low-latency link (useful for unit tests and clean baselines).
    pub fn unlimited() -> Self {
        Self {
            rate_mbps: 0.0,
            base_delay_ms: 10.0,
            jitter_ms: 0.0,
            jitter_tail: 0.0,
            soft_buffer_ms: 0.0,
            max_buffer_ms: 0.0,
            loss_rate: 0.0,
            loss_burst_len: 1.0,
            reorder_prob: 0.0,
            mtu: 0,
        }
    }

    /// Adds one-way geographic distance delay in ms.
    pub fn with_distance_ms(mut self, extra_ms: f64) -> Self {
        self.base_delay_ms = (self.base_delay_ms + extra_ms).max(0.0);
        self
    }

    /// Configures statistical queue drop curve (`soft_ms == max_ms` => tail-drop/policer;
    /// `soft_ms < max_ms` => smooth AQM ramp).
    pub fn with_buffer(mut self, soft_ms: f64, max_ms: f64) -> Self {
        let max_ms = max_ms.max(0.5);
        self.soft_buffer_ms = soft_ms.clamp(0.5, max_ms);
        self.max_buffer_ms = max_ms;
        self
    }

    pub fn with_jitter(mut self, jitter_ms: f64, jitter_tail: f64) -> Self {
        self.jitter_ms = jitter_ms.max(0.0);
        self.jitter_tail = jitter_tail.max(0.0);
        self
    }

    pub fn with_loss(mut self, loss_rate: f64, loss_burst_len: f64) -> Self {
        self.loss_rate = loss_rate.clamp(0.0, 1.0);
        self.loss_burst_len = loss_burst_len.max(1.0);
        self
    }

    pub fn with_reorder(mut self, reorder_prob: f64) -> Self {
        self.reorder_prob = reorder_prob.clamp(0.0, 0.5);
        self
    }

    pub fn with_mtu(mut self, mtu: usize) -> Self {
        self.mtu = mtu;
        self
    }

    /// Applies deterministic seeded ISP diversity around this medium's statistical baseline
    /// so multi-viewer crowds experience distinct realistic ISP delay, buffer, jitter, and loss
    /// characteristics without hand-authoring separate ISP structs.
    pub fn with_isp_variance(mut self, rng: &mut StdRng) -> Self {
        self.base_delay_ms = (self.base_delay_ms * rng.gen_range(0.80..=1.25)).max(1.0);
        if self.jitter_ms > 0.0 {
            self.jitter_ms *= rng.gen_range(0.75..=1.35);
        }
        if self.rate_mbps > 0.0 {
            self.rate_mbps = (self.rate_mbps * rng.gen_range(0.85..=1.20)).max(1.0);
            let scale = rng.gen_range(0.75..=1.30);
            self.max_buffer_ms = (self.max_buffer_ms * scale).max(2.0);
            self.soft_buffer_ms = (self.soft_buffer_ms * scale).clamp(1.0, self.max_buffer_ms);
        }
        if self.loss_rate > 0.0 {
            self.loss_rate = (self.loss_rate * rng.gen_range(0.65..=1.40)).clamp(0.0, 0.25);
        }
        self
    }

    /// Configured bandwidth cap in Mbps, if this link is rate-limited.
    pub fn rate_cap_mbps(&self) -> Option<f64> {
        (self.rate_mbps > 0.0).then_some(self.rate_mbps)
    }

    /// Stacks additive path loss onto the existing loss model (independent survival combination).
    pub fn stack_loss(&mut self, extra_rate: f64, extra_burst_len: f64) {
        let extra_rate = extra_rate.clamp(0.0, 1.0);
        if extra_rate <= 0.0 {
            return;
        }
        let combined = 1.0 - (1.0 - self.loss_rate) * (1.0 - extra_rate);
        if self.loss_rate <= 0.0 {
            self.loss_burst_len = extra_burst_len.max(1.0);
        } else {
            self.loss_burst_len = self.loss_burst_len.max(extra_burst_len).max(1.0);
        }
        self.loss_rate = combined;
    }
}

#[derive(Debug, Default, Clone)]
pub struct LinkDrops {
    pub mtu: u64,
    pub queue: u64,
    pub loss: u64,
    pub blackout: u64,
}

impl LinkDrops {
    pub fn total(&self) -> u64 {
        self.mtu + self.queue + self.loss + self.blackout
    }
}

impl AddAssign<&LinkDrops> for LinkDrops {
    fn add_assign(&mut self, other: &LinkDrops) {
        self.mtu += other.mtu;
        self.queue += other.queue;
        self.loss += other.loss;
        self.blackout += other.blackout;
    }
}

pub struct LinkState {
    pub model: LinkModel,
    pub blackout: bool,
    pub drops: LinkDrops,
    /// Single-scalar virtual transmission clock capturing bandwidth saturation and queueing delay.
    busy_until: Instant,
    /// 1-bit Markov fade state for correlated burst packet loss.
    in_fade: bool,
}

impl LinkState {
    pub fn new(model: LinkModel, now: Instant) -> Self {
        Self {
            model,
            blackout: false,
            drops: LinkDrops::default(),
            busy_until: now,
            in_fade: false,
        }
    }

    pub fn set_rate_mbps(&mut self, rate_mbps: f64) {
        self.model.rate_mbps = rate_mbps.max(0.0);
    }

    /// Current instantaneous virtual queue backlog in bytes (for timeline observability).
    pub fn queue_depth_bytes(&self, now: Instant) -> usize {
        if self.model.rate_mbps <= 0.0 {
            return 0;
        }
        let rate_bps = (self.model.rate_mbps * 1_000_000.0 / 8.0).max(1.0);
        let backlog_secs = self.busy_until.saturating_duration_since(now).as_secs_f64();
        (backlog_secs * rate_bps) as usize
    }

    /// Deterministic statistical hop sampler: returns `Some(one_way_delay)` if forwarded,
    /// or `None` if dropped (incrementing the corresponding counter in `self.drops`).
    pub fn sample_hop(
        &mut self,
        now: Instant,
        payload_len: usize,
        rng: &mut StdRng,
    ) -> Option<Duration> {
        if self.blackout {
            self.drops.blackout += 1;
            return None;
        }

        let wire_len = payload_len + IP_UDP_OVERHEAD;
        if self.model.mtu > 0 && wire_len > self.model.mtu {
            self.drops.mtu += 1;
            return None;
        }

        // 1. Load-sensitive virtual queue with optional smooth AQM ramp (`soft_buffer_ms..max_buffer_ms`).
        let queue_delay = if self.model.rate_mbps > 0.0 {
            let rate_bps = (self.model.rate_mbps * 1_000_000.0 / 8.0).max(1.0);
            let tx_secs = wire_len as f64 / rate_bps;
            let backlog_ms = self.busy_until.saturating_duration_since(now).as_secs_f64() * 1000.0;
            let new_backlog_ms = backlog_ms + tx_secs * 1000.0;

            if self.model.max_buffer_ms > 0.0 && new_backlog_ms > self.model.max_buffer_ms {
                self.drops.queue += 1;
                return None;
            }
            if self.model.soft_buffer_ms < self.model.max_buffer_ms
                && backlog_ms > self.model.soft_buffer_ms
            {
                let span = (self.model.max_buffer_ms - self.model.soft_buffer_ms).max(0.5);
                let drop_prob = ((backlog_ms - self.model.soft_buffer_ms) / span).clamp(0.0, 0.95);
                if rng.r#gen::<f64>() < drop_prob {
                    self.drops.queue += 1;
                    return None;
                }
            }

            let finish = self.busy_until.max(now) + Duration::from_secs_f64(tx_secs);
            self.busy_until = finish;
            finish.saturating_duration_since(now)
        } else {
            Duration::ZERO
        };

        // 2. Statistical packet loss: Bernoulli when `loss_burst_len <= 1.0`,
        //    exact 2-state Markov fade chain when `loss_burst_len > 1.0`.
        if self.sample_loss(rng) {
            self.drops.loss += 1;
            return None;
        }

        // 3. Statistical propagation + heavy-tailed jitter + optional reordering delay.
        let mut delay_ms = self.model.base_delay_ms + queue_delay.as_secs_f64() * 1000.0;
        if self.model.jitter_ms > 0.0 {
            delay_ms += sample_jitter_ms(self.model.jitter_ms, self.model.jitter_tail, rng);
        }
        if self.model.reorder_prob > 0.0 && rng.r#gen::<f64>() < self.model.reorder_prob {
            delay_ms += rng.gen_range(8.0..=25.0);
        }

        Some(Duration::from_secs_f64((delay_ms / 1000.0).max(0.0)))
    }

    fn sample_loss(&mut self, rng: &mut StdRng) -> bool {
        let p = self.model.loss_rate;
        if p <= 0.0 {
            self.in_fade = false;
            return false;
        }
        if p >= 1.0 {
            self.in_fade = true;
            return true;
        }
        if self.model.loss_burst_len <= 1.0 {
            self.in_fade = false;
            return rng.r#gen::<f64>() < p;
        }

        // Exact 2-state Markov burst chain (Good = 0% loss, Fade = 100% loss):
        //   p_fade_to_good = 1 / loss_burst_len
        //   p_good_to_fade = p_fade_to_good * p / (1 - p)
        // Stationary loss probability equals `p` and expected burst length equals `loss_burst_len`.
        let p_b2g = (1.0 / self.model.loss_burst_len).clamp(0.01, 1.0);
        let p_g2b = (p_b2g * p / (1.0 - p)).clamp(0.0, 1.0);
        let u: f64 = rng.r#gen();
        if self.in_fade {
            if u < p_b2g {
                self.in_fade = false;
            }
        } else if u < p_g2b {
            self.in_fade = true;
        }
        self.in_fade
    }
}

/// Samples non-negative jitter in milliseconds.
/// When `tail <= 0.0`, draws bounded uniform `[0, scale]`.
/// When `tail > 0.0`, draws a Log-Normal heavy-tailed spike capped at `12 * scale`.
fn sample_jitter_ms(scale_ms: f64, tail: f64, rng: &mut StdRng) -> f64 {
    if tail <= 0.0 {
        return rng.gen_range(0.0..=scale_ms);
    }
    let u1 = rng.r#gen::<f64>().max(1e-12);
    let u2 = rng.r#gen::<f64>();
    let z = (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos();
    let sample = scale_ms * (z * tail).exp();
    sample.clamp(0.0, scale_ms * 12.0)
}

#[derive(Debug, Clone)]
enum Endpoint {
    /// Arrived at the host ISP ingress; still needs to traverse `host_downlink`.
    HostDownlink,
    /// Arrived at the host UDP socket.
    Host,
    /// Arrived at the viewer ISP ingress; still needs to traverse `vlink.downlink`.
    ViewerDownlink(String),
    /// Arrived at the viewer UDP socket.
    Viewer(String),
}

struct InFlight {
    deliver_at: Instant,
    seq: u64,
    src: SocketAddr,
    dst: Endpoint,
    data: Vec<u8>,
}

impl PartialEq for InFlight {
    fn eq(&self, other: &Self) -> bool {
        self.deliver_at == other.deliver_at && self.seq == other.seq
    }
}
impl Eq for InFlight {}
impl PartialOrd for InFlight {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for InFlight {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse order for min-heap
        other
            .deliver_at
            .cmp(&self.deliver_at)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

pub struct ViewerLink {
    pub public_addr: SocketAddr,
    pub downlink: LinkState,
    pub uplink: LinkState,
    inbox: VecDeque<(SocketAddr, Vec<u8>)>,
}

/// Deterministic discrete-event 2-hop virtual network connecting the `tiwi` host shard
/// (through shared Streamer ISP uplink & downlink) to N simulated viewers (each with its own
/// Viewer ISP downlink & uplink).
pub struct SimNet {
    now: Instant,
    pub host_addr: SocketAddr,
    pub host_uplink: LinkState,
    pub host_downlink: LinkState,
    rng: StdRng,
    viewers: HashMap<String, ViewerLink>,
    addr_to_viewer: HashMap<SocketAddr, String>,
    in_flight: BinaryHeap<InFlight>,
    next_seq: u64,
    host_inbox: VecDeque<(SocketAddr, Vec<u8>)>,
    retired_viewer_drops: LinkDrops,
}

impl SimNet {
    pub fn new(
        now: Instant,
        host_addr: SocketAddr,
        host_uplink: LinkModel,
        host_downlink: LinkModel,
        rng: StdRng,
    ) -> Self {
        Self {
            now,
            host_addr,
            host_uplink: LinkState::new(host_uplink, now),
            host_downlink: LinkState::new(host_downlink, now),
            rng,
            viewers: HashMap::new(),
            addr_to_viewer: HashMap::new(),
            in_flight: BinaryHeap::new(),
            next_seq: 0,
            host_inbox: VecDeque::new(),
            retired_viewer_drops: LinkDrops::default(),
        }
    }

    pub fn set_now(&mut self, now: Instant) {
        self.now = now;
    }

    pub fn add_viewer(
        &mut self,
        viewer_id: String,
        addr: SocketAddr,
        downlink: LinkModel,
        uplink: LinkModel,
    ) {
        self.addr_to_viewer.insert(addr, viewer_id.clone());
        self.viewers.insert(
            viewer_id,
            ViewerLink {
                public_addr: addr,
                downlink: LinkState::new(downlink, self.now),
                uplink: LinkState::new(uplink, self.now),
                inbox: VecDeque::new(),
            },
        );
    }

    /// Removes a disconnected viewer, preserving its accumulated link drop counts.
    pub fn remove_viewer(&mut self, viewer_id: &str) {
        if let Some(link) = self.viewers.remove(viewer_id) {
            self.addr_to_viewer.remove(&link.public_addr);
            self.retired_viewer_drops += &link.downlink.drops;
            self.retired_viewer_drops += &link.uplink.drops;
        }
    }

    /// Simulates CGNAT / mobile IP:port rebinding for a viewer.
    pub fn rebind_viewer(&mut self, viewer_id: &str, new_addr: SocketAddr) {
        if let Some(link) = self.viewers.get_mut(viewer_id) {
            self.addr_to_viewer.remove(&link.public_addr);
            link.public_addr = new_addr;
            self.addr_to_viewer.insert(new_addr, viewer_id.to_string());
        }
    }

    pub fn viewer_link_mut(&mut self, viewer_id: &str) -> Option<&mut ViewerLink> {
        self.viewers.get_mut(viewer_id)
    }

    pub fn viewer_link(&self, viewer_id: &str) -> Option<&ViewerLink> {
        self.viewers.get(viewer_id)
    }

    /// Aggregate drop counters across all active and retired viewer links.
    pub fn viewer_drops(&self) -> LinkDrops {
        let mut total = self.retired_viewer_drops.clone();
        for link in self.viewers.values() {
            total += &link.downlink.drops;
            total += &link.uplink.drops;
        }
        total
    }

    /// Host sends a UDP datagram to `dest`: traverses shared `host_uplink`, then
    /// traverses the viewer's `downlink` at exact arrival time inside `deliver_due()`.
    pub fn send_from_host(&mut self, data: &[u8], dest: SocketAddr) {
        let Some(uplink_delay) = self
            .host_uplink
            .sample_hop(self.now, data.len(), &mut self.rng)
        else {
            return;
        };
        let Some(vid) = self.addr_to_viewer.get(&dest).cloned() else {
            return;
        };

        self.next_seq += 1;
        self.in_flight.push(InFlight {
            deliver_at: self.now + uplink_delay,
            seq: self.next_seq,
            src: self.host_addr,
            dst: Endpoint::ViewerDownlink(vid),
            data: data.to_vec(),
        });
    }

    /// Viewer sends a UDP datagram to the host: traverses viewer `uplink`, then
    /// traverses `host_downlink` at exact arrival time inside `deliver_due()`.
    pub fn send_from_viewer(&mut self, viewer_id: &str, data: &[u8]) {
        let Some(vlink) = self.viewers.get_mut(viewer_id) else {
            return;
        };
        let src_addr = vlink.public_addr;
        let Some(viewer_up_delay) = vlink.uplink.sample_hop(self.now, data.len(), &mut self.rng)
        else {
            return;
        };

        self.next_seq += 1;
        self.in_flight.push(InFlight {
            deliver_at: self.now + viewer_up_delay,
            seq: self.next_seq,
            src: src_addr,
            dst: Endpoint::HostDownlink,
            data: data.to_vec(),
        });
    }

    pub fn next_delivery(&self) -> Option<Instant> {
        self.in_flight.peek().map(|p| p.deliver_at)
    }

    /// Advances all in-flight packets with `deliver_at <= now` through second-hop links
    /// and into endpoint inboxes in strict chronological order.
    pub fn deliver_due(&mut self, now: Instant) {
        self.now = now;
        while let Some(top) = self.in_flight.peek() {
            if top.deliver_at > now {
                break;
            }
            let pkt = self.in_flight.pop().unwrap();
            match pkt.dst {
                Endpoint::HostDownlink => {
                    if let Some(down_delay) =
                        self.host_downlink
                            .sample_hop(pkt.deliver_at, pkt.data.len(), &mut self.rng)
                    {
                        self.next_seq += 1;
                        self.in_flight.push(InFlight {
                            deliver_at: pkt.deliver_at + down_delay,
                            seq: self.next_seq,
                            src: pkt.src,
                            dst: Endpoint::Host,
                            data: pkt.data,
                        });
                    }
                }
                Endpoint::Host => {
                    if self.host_downlink.blackout {
                        self.host_downlink.drops.blackout += 1;
                    } else {
                        self.host_inbox.push_back((pkt.src, pkt.data));
                    }
                }
                Endpoint::ViewerDownlink(vid) => {
                    if let Some(vlink) = self.viewers.get_mut(&vid)
                        && let Some(down_delay) =
                            vlink
                                .downlink
                                .sample_hop(pkt.deliver_at, pkt.data.len(), &mut self.rng)
                    {
                        self.next_seq += 1;
                        self.in_flight.push(InFlight {
                            deliver_at: pkt.deliver_at + down_delay,
                            seq: self.next_seq,
                            src: pkt.src,
                            dst: Endpoint::Viewer(vid),
                            data: pkt.data,
                        });
                    }
                }
                Endpoint::Viewer(vid) => {
                    if let Some(vlink) = self.viewers.get_mut(&vid) {
                        if vlink.downlink.blackout {
                            vlink.downlink.drops.blackout += 1;
                        } else if vlink.inbox.len() >= VIEWER_RECV_BUF_PACKETS {
                            vlink.downlink.drops.queue += 1;
                        } else {
                            vlink.inbox.push_back((pkt.src, pkt.data));
                        }
                    }
                }
            }
        }
    }

    pub fn pop_viewer_packet(&mut self, viewer_id: &str) -> Option<(SocketAddr, Vec<u8>)> {
        self.viewers.get_mut(viewer_id)?.inbox.pop_front()
    }

    pub fn has_host_packets(&self) -> bool {
        !self.host_inbox.is_empty()
    }
}

/// Adapter implementing `crate::relay::UdpTransport` on top of a `RefCell<SimNet>`.
pub struct SimHostTransport<'a>(pub &'a RefCell<SimNet>);

impl UdpTransport for SimHostTransport<'_> {
    fn send_to(&self, buf: &[u8], addr: SocketAddr) -> io::Result<usize> {
        self.0.borrow_mut().send_from_host(buf, addr);
        Ok(buf.len())
    }

    fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let mut net = self.0.borrow_mut();
        match net.host_inbox.pop_front() {
            Some((src, data)) => {
                let n = data.len().min(buf.len());
                buf[..n].copy_from_slice(&data[..n]);
                Ok((n, src))
            }
            None => Err(io::Error::from(ErrorKind::WouldBlock)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::scenario::LinkMedium;
    use rand::SeedableRng;
    use std::net::{IpAddr, Ipv4Addr};

    #[test]
    fn remove_viewer_preserves_drops_and_clears_addr() {
        let t0 = Instant::now();
        let host = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let viewer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 1, 0, 1)), 40000);
        let mut net = SimNet::new(
            t0,
            host,
            LinkModel::unlimited(),
            LinkModel::unlimited(),
            StdRng::seed_from_u64(1),
        );

        let mtu_link = LinkModel::unlimited().with_mtu(1280);
        net.add_viewer("v0".to_string(), viewer_addr, mtu_link.clone(), mtu_link);
        net.send_from_host(&[0u8; 1300], viewer_addr);
        net.deliver_due(t0 + Duration::from_millis(20));
        assert_eq!(net.viewer_drops().mtu, 1);

        net.remove_viewer("v0");
        assert!(net.viewer_link("v0").is_none());
        assert_eq!(net.viewer_drops().mtu, 1);

        net.send_from_host(&[0u8; 1300], viewer_addr);
        net.deliver_due(t0 + Duration::from_millis(40));
        assert_eq!(net.viewer_drops().mtu, 1);
    }

    #[test]
    fn viewer_to_host_traverses_host_downlink() {
        let t0 = Instant::now();
        let host = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let viewer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 1, 0, 1)), 40000);
        let host_down = LinkModel::unlimited()
            .with_distance_ms(30.0) // 10 + 30 = 40ms
            .with_mtu(1280);
        let mut net = SimNet::new(
            t0,
            host,
            LinkModel::unlimited(),
            host_down,
            StdRng::seed_from_u64(1),
        );
        let viewer_link = LinkModel::unlimited().with_distance_ms(5.0); // 10 + 5 = 15ms
        net.add_viewer(
            "v0".to_string(),
            viewer_addr,
            viewer_link.clone(),
            viewer_link,
        );

        net.send_from_viewer("v0", &[0u8; 1300]);
        assert_eq!(net.next_delivery(), Some(t0 + Duration::from_millis(15)));
        net.deliver_due(t0 + Duration::from_millis(15));
        assert_eq!(net.host_downlink.drops.mtu, 1);
        assert!(net.next_delivery().is_none());

        net.set_now(t0);
        net.send_from_viewer("v0", &[0u8; 64]);
        net.deliver_due(t0 + Duration::from_millis(15));
        assert_eq!(net.next_delivery(), Some(t0 + Duration::from_millis(55)));
        net.deliver_due(t0 + Duration::from_millis(55));
        assert!(net.has_host_packets());
    }

    #[test]
    fn mixed_latency_viewers_do_not_create_phantom_host_downlink_backlog() {
        let t0 = Instant::now();
        let host = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let slow_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 1, 0, 1)), 40001);
        let fast_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 1, 0, 2)), 40002);
        let host_down = LinkMedium::Fiber.link_model(1_000.0).with_jitter(0.0, 0.0);
        let mut net = SimNet::new(
            t0,
            host,
            LinkModel::unlimited(),
            host_down,
            StdRng::seed_from_u64(7),
        );
        let slow_link = LinkModel::unlimited().with_distance_ms(90.0);
        let fast_link = LinkModel::unlimited();
        net.add_viewer("slow".to_string(), slow_addr, slow_link.clone(), slow_link);
        net.add_viewer("fast".to_string(), fast_addr, fast_link.clone(), fast_link);

        net.send_from_viewer("slow", &[0u8; 100]);
        net.set_now(t0 + Duration::from_millis(1));
        net.send_from_viewer("fast", &[0u8; 100]);

        net.deliver_due(t0 + Duration::from_millis(20));
        assert!(
            net.has_host_packets(),
            "fast viewer packet should have arrived by t0+20ms without phantom backlog"
        );
    }

    #[test]
    fn markov_burst_loss_matches_configured_rate_and_burst_length() {
        let t0 = Instant::now();
        let model = LinkModel::unlimited().with_loss(0.05, 4.0);
        let mut state = LinkState::new(model, t0);
        let mut rng = StdRng::seed_from_u64(12345);

        let n = 100_000;
        let mut drops = 0u64;
        let mut episodes = 0u64;
        let mut prev_dropped = false;
        for _ in 0..n {
            let dropped = state.sample_hop(t0, 1000, &mut rng).is_none();
            if dropped {
                drops += 1;
                if !prev_dropped {
                    episodes += 1;
                }
            }
            prev_dropped = dropped;
        }
        let observed_rate = drops as f64 / n as f64;
        let observed_burst = drops as f64 / episodes.max(1) as f64;
        assert!(
            (observed_rate - 0.05).abs() < 0.01,
            "expected ~5% loss, got {:.3}%",
            observed_rate * 100.0
        );
        assert!(
            (observed_burst - 4.0).abs() < 0.5,
            "expected ~4.0 mean burst, got {:.2}",
            observed_burst
        );
    }

    #[test]
    fn soft_buffer_ramps_early_drops_before_hard_ceiling() {
        let t0 = Instant::now();
        // 10 Mbps => 1250 bytes/ms; each 1222B payload + 28B header = 1250B = exactly 1.0ms tx time.
        let model = LinkMedium::Fiber
            .link_model(10.0)
            .with_jitter(0.0, 0.0)
            .with_buffer(10.0, 30.0);
        let mut state = LinkState::new(model, t0);
        let mut rng = StdRng::seed_from_u64(99);

        for _ in 0..10 {
            assert!(state.sample_hop(t0, 1222, &mut rng).is_some());
        }
        assert_eq!(state.drops.queue, 0);

        for _ in 0..40 {
            let _ = state.sample_hop(t0, 1222, &mut rng);
        }
        assert!(
            state.drops.queue > 0,
            "expected queue drops above soft buffer"
        );
    }

    #[test]
    fn heavy_tail_jitter_produces_wider_spikes_than_fiber() {
        let t0 = Instant::now();
        let mut fiber = LinkState::new(LinkMedium::Fiber.link_model(0.0), t0);
        let mut wifi24 = LinkState::new(LinkMedium::Wifi24.link_model(0.0).with_loss(0.0, 1.0), t0);
        let mut rng = StdRng::seed_from_u64(77);

        let mut fiber_max = Duration::ZERO;
        let mut wifi_max = Duration::ZERO;
        for _ in 0..2_000 {
            if let Some(d) = fiber.sample_hop(t0, 500, &mut rng) {
                fiber_max = fiber_max.max(d);
            }
            if let Some(d) = wifi24.sample_hop(t0, 500, &mut rng) {
                wifi_max = wifi_max.max(d);
            }
        }
        assert!(
            wifi_max > fiber_max + Duration::from_millis(25),
            "expected wifi24 tail ({wifi_max:?}) >> fiber ({fiber_max:?})"
        );
    }
}
