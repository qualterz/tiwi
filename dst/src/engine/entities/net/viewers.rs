//! Generational viewer slab, address allocation, and closed-viewer drop accounting.

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use crate::engine::time::SimTime;
use crate::random::{Seed, StreamId};

use super::config::Link;
use super::drops::Drops;
use super::link::LinkState;
use super::pool::PacketId;

/// Generational handle identifying a live viewer inside [`Net`](super::Net).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ViewerId {
    /// Index into the viewer slot table.
    pub slot: u32,
    /// Generation counter incremented on slot removal to prevent ABA bugs.
    pub generation: u32,
}

pub(super) struct ViewerTable {
    slots: Vec<ViewerSlot>,
    free_slots: Vec<u32>,
    next_seq: u32,
    addr_to_viewer: HashMap<SocketAddr, ViewerId>,
    closed_drops: Drops,
    closed_unexpected_mtu_drops: u64,
}

impl ViewerTable {
    pub(super) fn new() -> Self {
        Self {
            slots: Vec::new(),
            free_slots: Vec::new(),
            next_seq: 0,
            addr_to_viewer: HashMap::new(),
            closed_drops: Drops::default(),
            closed_unexpected_mtu_drops: 0,
        }
    }

    pub(super) fn add(
        &mut self,
        now: SimTime,
        seed: Seed,
        shard: usize,
        downlink: Link,
        uplink: Link,
    ) -> (ViewerId, SocketAddr) {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        let mut public_addr = alloc_viewer_addr(seq);
        while self.addr_to_viewer.contains_key(&public_addr) {
            public_addr = bump_port(public_addr);
        }

        let down_state = LinkState::new(
            downlink,
            now,
            seed,
            StreamId::ViewerDownlinkMedia(seq),
            StreamId::ViewerDownlinkCtrl(seq),
        );
        let up_state = LinkState::new(
            uplink,
            now,
            seed,
            StreamId::ViewerUplinkMedia(seq),
            StreamId::ViewerUplinkCtrl(seq),
        );
        let link = ViewerLink {
            public_addr,
            host_shard: shard,
            downlink: down_state,
            uplink: up_state,
            recv_buf: VecDeque::with_capacity(16),
            rebinds: 0,
        };

        let viewer_id = if let Some(slot) = self.free_slots.pop() {
            let entry = &mut self.slots[slot as usize];
            entry.link = Some(link);
            ViewerId {
                slot,
                generation: entry.generation,
            }
        } else {
            let slot = u32::try_from(self.slots.len()).expect("viewer slot index overflow");
            self.slots.push(ViewerSlot {
                generation: 0,
                link: Some(link),
            });
            ViewerId {
                slot,
                generation: 0,
            }
        };

        self.addr_to_viewer.insert(public_addr, viewer_id);
        (viewer_id, public_addr)
    }

    pub(super) fn remove(&mut self, id: ViewerId) -> Option<ViewerLink> {
        let entry = self.slots.get_mut(id.slot as usize)?;
        if entry.generation != id.generation {
            return None;
        }
        let link = entry.link.take()?;
        entry.generation = entry.generation.wrapping_add(1);
        self.free_slots.push(id.slot);
        self.addr_to_viewer.remove(&link.public_addr);
        self.closed_drops += link.downlink.drops;
        self.closed_drops += link.uplink.drops;
        self.closed_unexpected_mtu_drops +=
            link.downlink.unexpected_mtu_drops + link.uplink.unexpected_mtu_drops;
        Some(link)
    }

    pub(super) fn rebind(&mut self, id: ViewerId, change_ip: bool) -> Option<SocketAddr> {
        let old_addr = self.get_mut(id)?.public_addr;
        let rebinds = {
            let link = self.get_mut(id)?;
            link.rebinds = link.rebinds.wrapping_add(1);
            link.rebinds
        };
        let mut new_addr = if change_ip {
            let ip = match old_addr.ip() {
                IpAddr::V4(v4) => {
                    let o = v4.octets();
                    Ipv4Addr::new(
                        o[0],
                        o[1],
                        o[2].wrapping_add(1),
                        o[3].wrapping_add(rebinds as u8),
                    )
                }
                IpAddr::V6(_) => Ipv4Addr::new(10, 2, (rebinds >> 8) as u8, rebinds as u8),
            };
            SocketAddr::new(IpAddr::V4(ip), old_addr.port().wrapping_add(37).max(1024))
        } else {
            bump_port(old_addr)
        };
        while new_addr == old_addr || self.addr_to_viewer.contains_key(&new_addr) {
            new_addr = bump_port(new_addr);
        }
        self.addr_to_viewer.remove(&old_addr);
        self.addr_to_viewer.insert(new_addr, id);
        if let Some(link) = self.get_mut(id) {
            link.public_addr = new_addr;
        }
        Some(new_addr)
    }

    pub(super) fn get_mut(&mut self, id: ViewerId) -> Option<&mut ViewerLink> {
        let entry = self.slots.get_mut(id.slot as usize)?;
        (entry.generation == id.generation)
            .then_some(entry.link.as_mut())
            .flatten()
    }

    pub(super) fn lookup_addr(&self, addr: SocketAddr) -> Option<ViewerId> {
        self.addr_to_viewer.get(&addr).copied()
    }

    pub(super) fn record_gone_drop(&mut self, is_media: bool) {
        self.closed_drops.bucket_mut(is_media).viewer_gone += 1;
    }

    pub(super) fn total_drops(&self) -> Drops {
        let mut total = self.closed_drops;
        for link in self.slots.iter().filter_map(|e| e.link.as_ref()) {
            total += link.downlink.drops;
            total += link.uplink.drops;
        }
        total
    }

    pub(super) fn total_unexpected_mtu_drops(&self) -> u64 {
        let mut total = self.closed_unexpected_mtu_drops;
        for link in self.slots.iter().filter_map(|e| e.link.as_ref()) {
            total += link.downlink.unexpected_mtu_drops + link.uplink.unexpected_mtu_drops;
        }
        total
    }
}

#[derive(Debug)]
pub(super) struct ViewerLink {
    pub(super) public_addr: SocketAddr,
    pub(super) host_shard: usize,
    pub(super) downlink: LinkState,
    pub(super) uplink: LinkState,
    pub(super) recv_buf: VecDeque<(SocketAddr, PacketId)>,
    rebinds: u16,
}

#[derive(Debug)]
struct ViewerSlot {
    generation: u32,
    link: Option<ViewerLink>,
}

/// Deterministic address allocator mixing shared CGNAT IPs (1 in 3 viewers behind a small
/// pool so multiple viewers share an IP and departed ports are recycled) with unique IPs.
fn alloc_viewer_addr(seq: u32) -> SocketAddr {
    if seq.is_multiple_of(3) {
        let nat_host = (seq % SHARED_NAT_IPS) as u8;
        let ip = Ipv4Addr::new(10, 1, 250, nat_host);
        let port = SHARED_NAT_BASE_PORT.wrapping_add(((seq / SHARED_NAT_IPS) % 16) as u16);
        return SocketAddr::new(IpAddr::V4(ip), port.max(1024));
    }
    let subnet_hi = ((seq >> 8) & 0x7F) as u8;
    let subnet_lo = (seq & 0xFF) as u8;
    let ip = Ipv4Addr::new(10, 1, subnet_hi, subnet_lo);
    let port = VIEWER_BASE_PORT.wrapping_add(((seq >> 16) as u16).wrapping_mul(17));
    SocketAddr::new(IpAddr::V4(ip), port)
}

fn bump_port(addr: SocketAddr) -> SocketAddr {
    let next = addr.port().wrapping_add(1).max(1024);
    SocketAddr::new(addr.ip(), next)
}

const VIEWER_BASE_PORT: u16 = 20_000;
const SHARED_NAT_BASE_PORT: u16 = 30_000;
const SHARED_NAT_IPS: u32 = 4;
