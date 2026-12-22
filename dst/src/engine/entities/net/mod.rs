//! Network medium: link impairments, reusable packet pool, 2-hop topology, and transport.
//!
//! Host and viewer sends allocate datagrams in [`PacketPool`](pool::PacketPool), apply the
//! sender's uplink impairment, and schedule transitions directly onto [`Net`]'s causal
//! priority queue. This guarantees true chronological arrival order when multiple viewers
//! converge on `host_downlink`.

pub mod config;
mod drops;
mod link;
mod pool;
pub mod transport;
mod view;
mod viewers;

pub use config::{Jitter, Link, Loss, RateLimit};
pub use drops::{DropDirection, DropReason, TrafficClass};
pub use transport::HostTransport;
pub use view::NetView;
pub use viewers::ViewerId;

use std::cmp::Ordering;
use std::collections::{BinaryHeap, VecDeque};
use std::net::SocketAddr;

use crate::engine::time::SimTime;
use crate::random::{Seed, StreamId};

use drops::{Drops, is_rtp_media};
use link::{LinkSample, LinkState};
use pool::{PacketId, PacketPool};
use transport::WouldBlockRngs;
use viewers::ViewerTable;

/// Separate `WouldBlock` error counts recorded at `HostTransport::send_to`.
///
/// Tracked outside `Net` packet conservation because `ShardPacer` retains and
/// retries `WouldBlock` media packets before they enter `Net`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WouldBlockCounters {
    /// Number of media `send_to` attempts rejected with `WouldBlock`.
    pub media: u64,
    /// Number of control `send_to` attempts rejected with `WouldBlock`.
    pub ctrl: u64,
}

/// Simulated 2-hop IPv4/UDP network with exact packet conservation accounting.
pub struct Net {
    /// Current logical simulation clock.
    pub now: SimTime,
    /// Host uplink direction (host -> viewers).
    pub host_uplink: LinkState,
    /// Host downlink direction (viewers -> host).
    pub host_downlink: LinkState,
    /// Probability that `HostTransport::send_to` fails with `WouldBlock`.
    pub host_would_block_prob: f64,
    /// Probability that `HostTransport::send_to` fails with a non-`WouldBlock` error.
    pub host_send_error_prob: f64,
    /// Probability that `HostTransport::recv_from` fails with a non-`WouldBlock` error.
    pub host_recv_error_prob: f64,
    /// Diagnostic `WouldBlock` counters recorded by `HostTransport`.
    pub would_block: WouldBlockCounters,
    /// Non-`WouldBlock` `send_to` errors recorded by `HostTransport`.
    pub send_errors: WouldBlockCounters,
    /// Non-`WouldBlock` `recv_from` errors recorded by `HostTransport`.
    pub recv_errors: u64,
    /// Total payload bytes injected into `host_uplink`.
    pub host_tx_bytes_total: u64,
    /// Total packets injected into `host_uplink`.
    pub host_tx_pkts_total: u64,
    pub(in crate::engine::entities::net) wb_rngs: WouldBlockRngs,
    seed: Seed,
    host_addrs: Vec<SocketAddr>,
    pool: PacketPool,
    viewers: ViewerTable,
    host_recv_bufs: Vec<VecDeque<(SocketAddr, PacketId)>>,
    events: BinaryHeap<QueuedNet>,
    next_event_seq: u64,
    host_rx_pkts_total: u64,
    viewer_tx_pkts_total: u64,
    viewer_rx_pkts_total: u64,
    dup_pkts_total: u64,
    pending_drops: Vec<(DropDirection, DropReason, bool)>,
}

impl Net {
    /// Creates a new single-shard 2-hop network anchored at `now` and derived from `seed`.
    #[cfg(test)]
    pub fn new(
        now: SimTime,
        host_addr: SocketAddr,
        host_uplink: Link,
        host_downlink: Link,
        seed: Seed,
    ) -> Self {
        Self::with_shards(now, host_addr, 1, host_uplink, host_downlink, seed)
    }

    /// Creates a new 2-hop network with `shard_count` host shard sockets sharing the host links.
    pub fn with_shards(
        now: SimTime,
        base_host_addr: SocketAddr,
        shard_count: usize,
        host_uplink: Link,
        host_downlink: Link,
        seed: Seed,
    ) -> Self {
        let count = shard_count.max(1);
        let host_addrs = (0..count)
            .map(|i| {
                SocketAddr::new(
                    base_host_addr.ip(),
                    base_host_addr.port().wrapping_add(i as u16),
                )
            })
            .collect();
        let host_recv_bufs = (0..count).map(|_| VecDeque::new()).collect();
        Self {
            now,
            host_uplink: LinkState::new(
                host_uplink,
                now,
                seed,
                StreamId::HostUplinkMedia,
                StreamId::HostUplinkCtrl,
            ),
            host_downlink: LinkState::new(
                host_downlink,
                now,
                seed,
                StreamId::HostDownlinkMedia,
                StreamId::HostDownlinkCtrl,
            ),
            host_would_block_prob: 0.0,
            host_send_error_prob: 0.0,
            host_recv_error_prob: 0.0,
            wb_rngs: WouldBlockRngs::new(seed),
            would_block: WouldBlockCounters::default(),
            send_errors: WouldBlockCounters::default(),
            recv_errors: 0,
            seed,
            host_addrs,
            pool: PacketPool::with_capacity(INITIAL_POOL_CAPACITY),
            viewers: ViewerTable::new(),
            host_recv_bufs,
            events: BinaryHeap::with_capacity(256),
            next_event_seq: 0,
            host_tx_bytes_total: 0,
            host_tx_pkts_total: 0,
            host_rx_pkts_total: 0,
            viewer_tx_pkts_total: 0,
            viewer_rx_pkts_total: 0,
            dup_pkts_total: 0,
            pending_drops: Vec::with_capacity(64),
        }
    }

    /// Registers a new viewer attached to host shard `0`.
    #[cfg(test)]
    pub fn add_viewer(&mut self, downlink: Link, uplink: Link) -> (ViewerId, SocketAddr) {
        self.add_viewer_on_shard(0, downlink, uplink)
    }

    /// Registers a new viewer attached to host shard `shard`.
    pub fn add_viewer_on_shard(
        &mut self,
        shard: usize,
        downlink: Link,
        uplink: Link,
    ) -> (ViewerId, SocketAddr) {
        self.viewers
            .add(self.now, self.seed, shard, downlink, uplink)
    }

    /// Removes a viewer, records its drop stats, and frees any buffered unread packets.
    pub fn remove_viewer(&mut self, id: ViewerId) {
        let Some(mut link) = self.viewers.remove(id) else {
            return;
        };
        while let Some((_, pkt)) = link.recv_buf.pop_front() {
            let is_media = self.pool.get(pkt).is_some_and(is_rtp_media);
            self.viewers.record_gone_drop(is_media);
            self.record_drop(
                DropDirection::ViewerDownlink,
                DropReason::ViewerGone,
                is_media,
            );
            self.pool.free(pkt);
        }
    }

    /// Simulates a NAT rebind on `id`, optionally changing its public IP address as well.
    pub fn rebind_viewer_ext(&mut self, id: ViewerId, change_ip: bool) -> Option<SocketAddr> {
        self.viewers.rebind(id, change_ip)
    }

    /// Replaces a live viewer's downlink and uplink configurations while rescaling backlog.
    pub fn set_viewer_links(&mut self, id: ViewerId, downlink: Link, uplink: Link) {
        let now = self.now;
        if let Some(link) = self.viewers.get_mut(id) {
            link.downlink.set_cfg(downlink, now);
            link.uplink.set_cfg(uplink, now);
        }
    }

    /// Sends one UDP datagram from host shard `0` toward `dest`.
    #[cfg(test)]
    pub fn send_from_host(&mut self, data: &[u8], dest: SocketAddr) {
        self.send_from_host_shard(0, data, dest);
    }

    /// Sends one UDP datagram from host shard `shard` toward `dest`.
    pub fn send_from_host_shard(&mut self, shard: usize, data: &[u8], dest: SocketAddr) {
        let src = self.host_addrs[shard];
        self.host_tx_bytes_total += data.len() as u64;
        self.host_tx_pkts_total += 1;
        let is_media = is_rtp_media(data);
        let pkt = self.pool.alloc(data);

        let delay = match self.host_uplink.sample(self.now, data.len(), is_media) {
            LinkSample::Delivered(delay) => delay,
            LinkSample::Dropped(reason) => {
                self.record_drop(DropDirection::HostUplink, reason, is_media);
                self.pool.free(pkt);
                return;
            }
        };
        let dup_extra = self.host_uplink.sample_dup(is_media);
        let Some(viewer) = self.viewers.lookup_addr(dest) else {
            self.host_uplink.drops.bucket_mut(is_media).unroutable_nat += 1;
            self.record_drop(
                DropDirection::HostUplink,
                DropReason::UnroutableNat,
                is_media,
            );
            self.pool.free(pkt);
            return;
        };
        let deliver_at = self.now + delay;
        if let Some(extra) = dup_extra
            && let Some(dup_pkt) = self.alloc_dup(pkt)
        {
            self.schedule_event(
                deliver_at + extra,
                NetEvent::CoreToViewer {
                    pkt: dup_pkt,
                    viewer,
                    src,
                },
            );
        }
        self.schedule_event(deliver_at, NetEvent::CoreToViewer { pkt, viewer, src });
    }

    /// Sends one UDP datagram from a live viewer toward its assigned host shard.
    pub fn send_from_viewer(&mut self, id: ViewerId, data: &[u8]) {
        let now = self.now;
        let Some(link) = self.viewers.get_mut(id) else {
            return;
        };
        let src = link.public_addr;
        let shard = link.host_shard;
        let is_media = is_rtp_media(data);
        let sample = link.uplink.sample(now, data.len(), is_media);
        let dup_extra = if matches!(sample, LinkSample::Delivered(_)) {
            link.uplink.sample_dup(is_media)
        } else {
            None
        };

        self.viewer_tx_pkts_total += 1;
        let pkt = self.pool.alloc(data);
        let delay = match sample {
            LinkSample::Delivered(delay) => delay,
            LinkSample::Dropped(reason) => {
                self.record_drop(DropDirection::ViewerUplink, reason, is_media);
                self.pool.free(pkt);
                return;
            }
        };
        let deliver_at = now + delay;
        if let Some(extra) = dup_extra
            && let Some(dup_pkt) = self.alloc_dup(pkt)
        {
            self.schedule_event(
                deliver_at + extra,
                NetEvent::CoreToHost {
                    pkt: dup_pkt,
                    src,
                    shard,
                },
            );
        }
        self.schedule_event(deliver_at, NetEvent::CoreToHost { pkt, src, shard });
    }

    /// Returns the earliest pending network transition timestamp, if any.
    pub fn next_event_at(&self) -> Option<SimTime> {
        self.events.peek().map(|q| q.at)
    }

    /// Delivers all scheduled 2-hop network transitions with arrival time `<= now`.
    pub fn deliver_due(&mut self, now: SimTime) {
        while let Some(&top) = self.events.peek() {
            if top.at > now {
                break;
            }
            self.events.pop();
            match top.event {
                NetEvent::CoreToViewer { pkt, viewer, src } => {
                    self.on_core_to_viewer(top.at, pkt, viewer, src);
                }
                NetEvent::DeliverToViewer { pkt, viewer, src } => {
                    self.on_deliver_to_viewer(pkt, viewer, src);
                }
                NetEvent::CoreToHost { pkt, src, shard } => {
                    self.on_core_to_host(top.at, pkt, src, shard);
                }
                NetEvent::DeliverToHost { pkt, src, shard } => {
                    self.on_deliver_to_host(pkt, src, shard);
                }
            }
        }
    }

    /// Pops one delivered datagram from shard `0`'s receive buffer into `buf`.
    #[cfg(test)]
    pub fn recv_host_packet(&mut self, buf: &mut [u8]) -> Option<(usize, SocketAddr)> {
        self.recv_host_packet_shard(0, buf)
    }

    /// Pops one delivered datagram from `shard`'s receive buffer into `buf`.
    pub fn recv_host_packet_shard(
        &mut self,
        shard: usize,
        buf: &mut [u8],
    ) -> Option<(usize, SocketAddr)> {
        let (src, pkt) = self.host_recv_bufs[shard].pop_front()?;
        let n = self.pool.get(pkt).map_or(0, |bytes| {
            let copy_len = bytes.len().min(buf.len());
            buf[..copy_len].copy_from_slice(&bytes[..copy_len]);
            copy_len
        });
        self.pool.free(pkt);
        self.host_rx_pkts_total += 1;
        Some((n, src))
    }

    /// Pops the oldest delivered datagram for `id`, copying its bytes into `out`.
    pub fn pop_viewer_packet(&mut self, id: ViewerId, out: &mut Vec<u8>) -> Option<SocketAddr> {
        let pkt = self.viewers.get_mut(id)?.recv_buf.pop_front()?;
        out.clear();
        if let Some(bytes) = self.pool.get(pkt.1) {
            out.extend_from_slice(bytes);
        }
        self.pool.free(pkt.1);
        self.viewer_rx_pkts_total += 1;
        Some(pkt.0)
    }

    /// Returns whether `shard`'s receive buffer currently holds any datagrams.
    pub fn has_host_packets_shard(&self, shard: usize) -> bool {
        !self.host_recv_bufs[shard].is_empty()
    }

    /// Sums drops across all live and closed viewers.
    pub fn viewer_drops(&self) -> Drops {
        self.viewers.total_drops()
    }

    /// Returns unexpected MTU drops across links with standard WebRTC MTU (`>= 1280` bytes).
    pub fn mtu_drops(&self) -> u64 {
        self.host_uplink.unexpected_mtu_drops
            + self.host_downlink.unexpected_mtu_drops
            + self.viewers.total_unexpected_mtu_drops()
    }

    /// Drains every packet drop buffered during the current simulation step.
    ///
    /// Each entry is `(direction, reason, is_media)`; the engine drains this at the step
    /// boundary and emits one [`EventKind::NetDrop`](crate::engine::EventKind) per packet.
    pub fn take_pending_drops(&mut self) -> Vec<(DropDirection, DropReason, bool)> {
        std::mem::take(&mut self.pending_drops)
    }

    /// Returns the count of live in-flight packets currently held by the network pool.
    pub fn in_flight_pkts(&self) -> usize {
        self.pool.live_count()
    }

    /// Returns total packets accounted for (`entered == accounted`) or mismatches `(entered, accounted)`.
    pub fn check_conservation(&self) -> Result<(u64, u64), (u64, u64)> {
        let entered = self.host_tx_pkts_total + self.viewer_tx_pkts_total + self.dup_pkts_total;
        let delivered = self.host_rx_pkts_total + self.viewer_rx_pkts_total;
        let dropped = self.host_uplink.drops.total()
            + self.host_downlink.drops.total()
            + self.viewer_drops().total();
        let accounted = delivered + dropped + self.pool.live_count() as u64;
        (entered == accounted)
            .then_some((entered, accounted))
            .ok_or((entered, accounted))
    }

    fn schedule_event(&mut self, at: SimTime, event: NetEvent) {
        let seq = self.next_event_seq;
        self.next_event_seq = self.next_event_seq.wrapping_add(1);
        self.events.push(QueuedNet { at, seq, event });
    }

    fn alloc_dup(&mut self, pkt: PacketId) -> Option<PacketId> {
        let copy = self.pool.get(pkt)?.to_vec();
        self.dup_pkts_total += 1;
        Some(self.pool.alloc(&copy))
    }

    fn record_drop(&mut self, direction: DropDirection, reason: DropReason, is_media: bool) {
        self.pending_drops.push((direction, reason, is_media));
    }

    fn on_core_to_viewer(
        &mut self,
        now: SimTime,
        pkt: PacketId,
        viewer: ViewerId,
        src: SocketAddr,
    ) {
        let Some(bytes) = self.pool.get(pkt) else {
            return;
        };
        let len = bytes.len();
        let is_media = is_rtp_media(bytes);

        let Some(link) = self.viewers.get_mut(viewer) else {
            self.viewers.record_gone_drop(is_media);
            self.record_drop(
                DropDirection::ViewerDownlink,
                DropReason::ViewerGone,
                is_media,
            );
            self.pool.free(pkt);
            return;
        };
        let delay = match link.downlink.sample(now, len, is_media) {
            LinkSample::Delivered(delay) => delay,
            LinkSample::Dropped(reason) => {
                self.record_drop(DropDirection::ViewerDownlink, reason, is_media);
                self.pool.free(pkt);
                return;
            }
        };
        let dup_extra = link.downlink.sample_dup(is_media);
        let deliver_at = now + delay;
        if let Some(extra) = dup_extra
            && let Some(dup_pkt) = self.alloc_dup(pkt)
        {
            self.schedule_event(
                deliver_at + extra,
                NetEvent::DeliverToViewer {
                    pkt: dup_pkt,
                    viewer,
                    src,
                },
            );
        }
        self.schedule_event(deliver_at, NetEvent::DeliverToViewer { pkt, viewer, src });
    }

    fn on_deliver_to_viewer(&mut self, pkt: PacketId, viewer: ViewerId, src: SocketAddr) {
        let is_media = self.pool.get(pkt).is_some_and(is_rtp_media);
        let Some(link) = self.viewers.get_mut(viewer) else {
            self.viewers.record_gone_drop(is_media);
            self.record_drop(
                DropDirection::ViewerDownlink,
                DropReason::ViewerGone,
                is_media,
            );
            self.pool.free(pkt);
            return;
        };
        if link.downlink.cfg.blackout {
            link.downlink.drops.bucket_mut(is_media).blackout += 1;
            self.record_drop(
                DropDirection::ViewerDownlink,
                DropReason::Blackout,
                is_media,
            );
            self.pool.free(pkt);
            return;
        }
        if link.recv_buf.len() >= VIEWER_RECV_BUF_PACKETS {
            link.downlink.drops.bucket_mut(is_media).recv_buf += 1;
            self.record_drop(DropDirection::ViewerDownlink, DropReason::RecvBuf, is_media);
            self.pool.free(pkt);
            return;
        }
        link.recv_buf.push_back((src, pkt));
    }

    fn on_core_to_host(&mut self, now: SimTime, pkt: PacketId, src: SocketAddr, shard: usize) {
        let Some(bytes) = self.pool.get(pkt) else {
            return;
        };
        let len = bytes.len();
        let is_media = is_rtp_media(bytes);
        let delay = match self.host_downlink.sample(now, len, is_media) {
            LinkSample::Delivered(delay) => delay,
            LinkSample::Dropped(reason) => {
                self.record_drop(DropDirection::HostDownlink, reason, is_media);
                self.pool.free(pkt);
                return;
            }
        };
        let dup_extra = self.host_downlink.sample_dup(is_media);
        let deliver_at = now + delay;
        if let Some(extra) = dup_extra
            && let Some(dup_pkt) = self.alloc_dup(pkt)
        {
            self.schedule_event(
                deliver_at + extra,
                NetEvent::DeliverToHost {
                    pkt: dup_pkt,
                    src,
                    shard,
                },
            );
        }
        self.schedule_event(deliver_at, NetEvent::DeliverToHost { pkt, src, shard });
    }

    fn on_deliver_to_host(&mut self, pkt: PacketId, src: SocketAddr, shard: usize) {
        let is_media = self.pool.get(pkt).is_some_and(is_rtp_media);
        if self.host_downlink.cfg.blackout {
            self.host_downlink.drops.bucket_mut(is_media).blackout += 1;
            self.record_drop(DropDirection::HostDownlink, DropReason::Blackout, is_media);
            self.pool.free(pkt);
            return;
        }
        if self.host_recv_bufs[shard].len() >= HOST_RECV_BUF_PACKETS {
            self.host_downlink.drops.bucket_mut(is_media).host_recv_buf += 1;
            self.record_drop(
                DropDirection::HostDownlink,
                DropReason::HostRecvBuf,
                is_media,
            );
            self.pool.free(pkt);
            return;
        }
        self.host_recv_bufs[shard].push_back((src, pkt));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NetEvent {
    CoreToViewer {
        pkt: PacketId,
        viewer: ViewerId,
        src: SocketAddr,
    },
    DeliverToViewer {
        pkt: PacketId,
        viewer: ViewerId,
        src: SocketAddr,
    },
    CoreToHost {
        pkt: PacketId,
        src: SocketAddr,
        shard: usize,
    },
    DeliverToHost {
        pkt: PacketId,
        src: SocketAddr,
        shard: usize,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct QueuedNet {
    at: SimTime,
    seq: u64,
    event: NetEvent,
}

impl Ord for QueuedNet {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .at
            .cmp(&self.at)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

impl PartialOrd for QueuedNet {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

const INITIAL_POOL_CAPACITY: usize = 512;
const VIEWER_RECV_BUF_PACKETS: usize = 256;
const HOST_RECV_BUF_PACKETS: usize = 4096;

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use crate::engine::time::SimTime;
    use crate::random::Seed;

    use super::Net;
    use super::config::Link;

    #[test]
    fn causal_two_hop_and_exact_conservation_and_aba_guard() {
        let host = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let mut net = Net::new(
            SimTime::ZERO,
            host,
            Link::new().shaper(20.0, 50.0).delay(5.0),
            Link::new().shaper(20.0, 50.0).delay(5.0),
            Seed(42),
        );

        let (v_slow, _) = net.add_viewer(Link::new(), Link::new().delay(100.0));
        let (v_fast, fast_addr) = net.add_viewer(Link::new().delay(2.0), Link::new().delay(2.0));

        net.send_from_viewer(v_slow, &[0x80, 96, 1, 2]);
        net.now = SimTime::from_millis(1);
        net.send_from_viewer(v_fast, &[0x80, 96, 3, 4]);

        // Unroutable NAT address and live viewer packets both conserve exactly.
        let rogue = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 9, 9, 9)), 9999);
        net.send_from_host(&[0x80, 96, 5, 6], rogue);
        net.send_from_host(&[0x80, 96, 7, 8], fast_addr);
        net.deliver_due(SimTime::from_millis(200));

        let mut buf = [0u8; 64];
        let (_, first_src) = net.recv_host_packet(&mut buf).expect("fast packet first");
        assert_eq!(first_src, fast_addr);
        assert!(net.recv_host_packet(&mut buf).is_some());

        let mut scratch = Vec::new();
        assert_eq!(net.pop_viewer_packet(v_fast, &mut scratch), Some(host));
        assert_eq!(scratch, vec![0x80, 96, 7, 8]);

        // Remove and reallocate slot 0: old ViewerId must be ignored (no ABA leak).
        net.remove_viewer(v_slow);
        let (v_reused, _) = net.add_viewer(Link::new(), Link::new());
        assert_eq!(v_reused.slot, v_slow.slot);
        assert_ne!(v_reused.generation, v_slow.generation);
        assert!(net.check_conservation().is_ok());
        assert_eq!(net.in_flight_pkts(), 0);
    }

    #[test]
    fn deliver_due_does_not_rewind_now() {
        let host = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let mut net = Net::new(SimTime::ZERO, host, Link::new(), Link::new(), Seed(1));
        let (_, addr) = net.add_viewer(Link::new().delay(2.0), Link::new());

        net.send_from_host(&[0x80, 96, 0, 1], addr);
        net.now = SimTime::from_millis(50);
        net.deliver_due(net.now);

        assert_eq!(net.now, SimTime::from_millis(50));
    }

    #[test]
    fn packet_duplication_delivers_copies_and_conserves_packets() {
        let host = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let mut net = Net::new(
            SimTime::ZERO,
            host,
            Link::new().delay(1.0).dup(0.2),
            Link::new().delay(1.0).dup(0.2),
            Seed(99),
        );
        let (v, v_addr) = net.add_viewer(Link::new().delay(1.0).dup(0.2), Link::new().dup(0.2));

        for i in 0..100u8 {
            net.send_from_host(&[0x80, 96, 0, i], v_addr);
            net.send_from_viewer(v, &[0x80, 96, 1, i]);
        }
        net.deliver_due(SimTime::from_millis(100));

        let mut scratch = Vec::new();
        let mut viewer_rx = 0usize;
        while net.pop_viewer_packet(v, &mut scratch).is_some() {
            viewer_rx += 1;
        }
        let mut buf = [0u8; 64];
        let mut host_rx = 0usize;
        while net.recv_host_packet(&mut buf).is_some() {
            host_rx += 1;
        }

        assert!(
            viewer_rx > 100,
            "expected host->viewer duplicates, got {viewer_rx}"
        );
        assert!(
            host_rx > 100,
            "expected viewer->host duplicates, got {host_rx}"
        );
        assert!(net.check_conservation().is_ok());
        assert_eq!(net.in_flight_pkts(), 0);
    }
}
