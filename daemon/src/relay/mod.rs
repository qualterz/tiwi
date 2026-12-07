pub mod metrics;
#[doc(hidden)]
pub mod net;
#[doc(hidden)]
pub mod pacer;
pub(crate) mod pool;
pub(crate) mod sdp;
#[doc(hidden)]
pub mod shard;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(feature = "dst")]
pub use self::pacer::PacerStats;
pub use self::pacer::ShardPacer;
pub(crate) use self::pool::{ShardPool, bind_shard_sockets, compute_shard_count};
pub use self::shard::{
    ViewerSession, build_viewer_session, close_viewer, compute_shard_deadline, drain_shard_udp,
    fanout_rtp_shard, sync_shard_stats, tick_and_reap_viewers,
};

pub(crate) const METRICS_INTERVAL: Duration = Duration::from_secs(1);
pub(crate) const STDOUT_ROLLUP_TICKS: usize = 5;
pub(crate) const RTX_CACHE_PACKETS: usize = 2048;
pub(crate) const RTX_CACHE_AGE: Duration = Duration::from_secs(3);
pub(crate) const RTX_RATIO_CAP: f32 = 0.30;
pub(crate) const MAX_UDP_BATCH: usize = 64;

#[doc(hidden)]
pub trait UdpTransport {
    fn send_to(&self, buf: &[u8], addr: SocketAddr) -> std::io::Result<usize>;
    fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)>;
}

impl UdpTransport for std::net::UdpSocket {
    #[inline]
    fn send_to(&self, buf: &[u8], addr: SocketAddr) -> std::io::Result<usize> {
        std::net::UdpSocket::send_to(self, buf, addr)
    }

    #[inline]
    fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        std::net::UdpSocket::recv_from(self, buf)
    }
}

#[doc(hidden)]
pub struct SharedRtp {
    pub(crate) is_video: bool,
    pub(crate) is_keyframe_start: bool,
    pub timestamp: u32,
    pub(crate) wall_time: Instant,
    pub(crate) marker: bool,
    pub payload: Arc<[u8]>,
}
