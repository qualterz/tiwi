//! Daemon `UdpTransport` adapter backed by [`RefCell<Net>`].

use std::cell::RefCell;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;

use rand::Rng;
use rand::rngs::StdRng;

use tiwi_daemon::relay::UdpTransport;
use tiwi_daemon::relay::net::{from_socket_addr, to_socket_addr};

use crate::random::{Seed, StreamId};

use super::drops::is_rtp_media;
use super::{Net, WouldBlockCounters};

/// Bridges `tiwi_daemon` UDP calls onto one shard socket of a deterministic [`Net`] instance.
pub struct HostTransport<'a> {
    /// Shared network medium.
    pub net: &'a RefCell<Net>,
    /// Host shard index owning this transport socket.
    pub shard_id: usize,
    /// Mirrors production dual-stack IPv4-mapped IPv6 socket conversion.
    pub is_dual_stack: bool,
}

impl<'a> HostTransport<'a> {
    /// Creates a transport bound to shard `0` with plain IPv4 addresses.
    #[cfg(test)]
    pub fn new(net: &'a RefCell<Net>) -> Self {
        Self {
            net,
            shard_id: 0,
            is_dual_stack: false,
        }
    }

    /// Creates a transport bound to `shard_id` with optional dual-stack address mapping.
    pub fn for_shard(net: &'a RefCell<Net>, shard_id: usize, is_dual_stack: bool) -> Self {
        Self {
            net,
            shard_id,
            is_dual_stack,
        }
    }
}

impl UdpTransport for HostTransport<'_> {
    fn send_to(&self, buf: &[u8], addr: SocketAddr) -> io::Result<usize> {
        let dest = if self.is_dual_stack {
            from_socket_addr(addr)
        } else {
            addr
        };
        let is_media = is_rtp_media(buf);
        let net = &mut *self.net.borrow_mut();
        if net
            .wb_rngs
            .sample_would_block(net.host_would_block_prob, is_media, &mut net.would_block)
        {
            return Err(io::Error::from(ErrorKind::WouldBlock));
        }
        if net
            .wb_rngs
            .sample_send_error(net.host_send_error_prob, is_media, &mut net.send_errors)
        {
            return Err(io::Error::from(ErrorKind::OutOfMemory));
        }
        net.send_from_host_shard(self.shard_id, buf, dest);
        Ok(buf.len())
    }

    fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let mut net_guard = self.net.borrow_mut();
        let net = &mut *net_guard;
        if net.has_host_packets_shard(self.shard_id)
            && net
                .wb_rngs
                .sample_recv_error(net.host_recv_error_prob, &mut net.recv_errors)
        {
            return Err(io::Error::from(ErrorKind::ConnectionReset));
        }
        let (n, src) = net
            .recv_host_packet_shard(self.shard_id, buf)
            .ok_or_else(|| io::Error::from(ErrorKind::WouldBlock))?;
        Ok((n, to_socket_addr(src, self.is_dual_stack)))
    }
}

pub(super) struct WouldBlockRngs {
    media: StdRng,
    ctrl: StdRng,
    send_err_media: StdRng,
    send_err_ctrl: StdRng,
    recv_err: StdRng,
}

impl WouldBlockRngs {
    pub(super) fn new(seed: Seed) -> Self {
        Self {
            media: seed.rng(StreamId::HostWouldBlockMedia),
            ctrl: seed.rng(StreamId::HostWouldBlockCtrl),
            send_err_media: seed.rng(StreamId::HostSendErrorMedia),
            send_err_ctrl: seed.rng(StreamId::HostSendErrorCtrl),
            recv_err: seed.rng(StreamId::HostRecvError),
        }
    }

    pub(super) fn sample_would_block(
        &mut self,
        prob: f64,
        is_media: bool,
        counters: &mut WouldBlockCounters,
    ) -> bool {
        sample_pair(prob, is_media, &mut self.media, &mut self.ctrl, counters)
    }

    pub(super) fn sample_send_error(
        &mut self,
        prob: f64,
        is_media: bool,
        counters: &mut WouldBlockCounters,
    ) -> bool {
        sample_pair(
            prob,
            is_media,
            &mut self.send_err_media,
            &mut self.send_err_ctrl,
            counters,
        )
    }

    pub(super) fn sample_recv_error(&mut self, prob: f64, counter: &mut u64) -> bool {
        if prob <= 0.0 || !self.recv_err.gen_bool(prob.clamp(0.0, 1.0)) {
            return false;
        }
        *counter += 1;
        true
    }
}

fn sample_pair(
    prob: f64,
    is_media: bool,
    media_rng: &mut StdRng,
    ctrl_rng: &mut StdRng,
    counters: &mut WouldBlockCounters,
) -> bool {
    if prob <= 0.0 {
        return false;
    }
    let (rng, count) = if is_media {
        (media_rng, &mut counters.media)
    } else {
        (ctrl_rng, &mut counters.ctrl)
    };
    if !rng.gen_bool(prob.clamp(0.0, 1.0)) {
        return false;
    }
    *count += 1;
    true
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::io::ErrorKind;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use tiwi_daemon::relay::UdpTransport;

    use crate::engine::time::SimTime;
    use crate::random::Seed;

    use super::super::Net;
    use super::super::config::Link;
    use super::HostTransport;

    #[test]
    fn would_block_counts_separately_without_breaking_conservation() {
        let host = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let net = RefCell::new(Net::new(
            SimTime::ZERO,
            host,
            Link::new(),
            Link::new(),
            Seed(1),
        ));
        let (_, viewer_addr) = net.borrow_mut().add_viewer(Link::new(), Link::new());
        net.borrow_mut().host_would_block_prob = 1.0;

        let transport = HostTransport::new(&net);
        let err = transport
            .send_to(&[0x80, 96, 0, 1], viewer_addr)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::WouldBlock);
        assert_eq!(net.borrow().would_block.media, 1);
        assert_eq!(net.borrow().host_tx_pkts_total, 0);
        assert!(net.borrow().check_conservation().is_ok());
    }

    #[test]
    fn send_and_recv_errors_preserve_packet_conservation() {
        let host = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let net = RefCell::new(Net::new(
            SimTime::ZERO,
            host,
            Link::new(),
            Link::new(),
            Seed(2),
        ));
        let (v, v_addr) = net.borrow_mut().add_viewer(Link::new(), Link::new());
        net.borrow_mut().send_from_viewer(v, &[0x80, 96, 0, 2]);
        net.borrow_mut().deliver_due(SimTime::ZERO);

        net.borrow_mut().host_send_error_prob = 1.0;
        net.borrow_mut().host_recv_error_prob = 1.0;
        let transport = HostTransport::for_shard(&net, 0, true);
        let mapped = SocketAddr::new(
            IpAddr::V6(Ipv4Addr::new(10, 1, 250, 0).to_ipv6_mapped()),
            v_addr.port(),
        );
        assert_eq!(
            transport
                .send_to(&[0x80, 96, 0, 1], mapped)
                .unwrap_err()
                .kind(),
            ErrorKind::OutOfMemory
        );
        let mut buf = [0u8; 64];
        assert_eq!(
            transport.recv_from(&mut buf).unwrap_err().kind(),
            ErrorKind::ConnectionReset
        );
        assert_eq!(net.borrow().send_errors.media, 1);
        assert_eq!(net.borrow().recv_errors, 1);
        assert!(net.borrow().check_conservation().is_ok());
    }
}
