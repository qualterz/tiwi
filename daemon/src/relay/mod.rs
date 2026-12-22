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
    SHARD_DEADLINE_FLOOR, ViewerSession, build_viewer_session, clear_shard_viewers, close_viewer,
    compute_shard_deadline, drain_shard_udp, fanout_rtp_shard, insert_viewer_session,
    sync_shard_stats, tick_and_reap_viewers,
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
pub fn is_rtp_keyframe_start(codec: Option<str0m::format::Codec>, payload: &[u8]) -> bool {
    use str0m::format::Codec;
    let Some(&b0) = payload.first() else {
        return false;
    };
    match codec {
        Some(Codec::H264) => match b0 & 0x1F {
            5 | 7 => true,
            24 => {
                // STAP-A: sequence of [u16 len, nal...]
                let mut pos = 1;
                while pos + 2 < payload.len() {
                    let len = u16::from_be_bytes([payload[pos], payload[pos + 1]]) as usize;
                    pos += 2;
                    if len == 0 || pos + len > payload.len() {
                        break;
                    }
                    if matches!(payload[pos] & 0x1F, 5 | 7) {
                        return true;
                    }
                    pos += len;
                }
                false
            }
            28 => payload.len() >= 2 && (payload[1] & 0x80) != 0 && (payload[1] & 0x1F) == 5,
            _ => false,
        },
        Some(Codec::H265) => {
            if payload.len() < 2 {
                return false;
            }
            match (b0 >> 1) & 0x3F {
                16..=21 | 32 | 33 => true,
                48 => {
                    // Aggregation Packet (AP): sequence of [u16 len, nal...]
                    let mut pos = 2;
                    while pos + 2 < payload.len() {
                        let len = u16::from_be_bytes([payload[pos], payload[pos + 1]]) as usize;
                        pos += 2;
                        if len < 2 || pos + len > payload.len() {
                            break;
                        }
                        if matches!((payload[pos] >> 1) & 0x3F, 16..=21 | 32 | 33) {
                            return true;
                        }
                        pos += len;
                    }
                    false
                }
                49 => {
                    payload.len() >= 3
                        && (payload[2] & 0x80) != 0
                        && matches!(payload[2] & 0x3F, 16..=21)
                }
                _ => false,
            }
        }
        Some(Codec::Av1) => (b0 & 0x88) == 0x08,
        Some(Codec::Vp8) => {
            // S=1 (0x10) and PID=0 (0x07 == 0)
            if (b0 & 0x17) != 0x10 {
                return false;
            }
            let mut pos = 1;
            if (b0 & 0x80) != 0 {
                let Some(&ext) = payload.get(pos) else {
                    return false;
                };
                pos += 1;
                if (ext & 0x80) != 0 {
                    let Some(&pic) = payload.get(pos) else {
                        return false;
                    };
                    pos += if (pic & 0x80) != 0 { 2 } else { 1 };
                }
                if (ext & 0x40) != 0 {
                    pos += 1;
                }
                if (ext & 0x30) != 0 {
                    pos += 1;
                }
            }
            payload.get(pos).is_some_and(|&p| (p & 0x01) == 0)
        }
        Some(Codec::Vp9) => (b0 & 0x48) == 0x08,
        _ => true,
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

#[cfg(test)]
mod tests {
    use str0m::format::Codec;

    use super::is_rtp_keyframe_start;

    #[test]
    fn rtp_keyframe_start_detection_across_codecs() {
        assert!(is_rtp_keyframe_start(Some(Codec::H264), &[0x67, 0x64]));
        assert!(is_rtp_keyframe_start(Some(Codec::H264), &[0x65, 0x88]));
        assert!(!is_rtp_keyframe_start(Some(Codec::H264), &[0x41, 0x9A]));
        assert!(is_rtp_keyframe_start(
            Some(Codec::H264),
            &[24, 0, 2, 0x67, 0x64, 0, 2, 0x68, 0xEE]
        ));
        assert!(is_rtp_keyframe_start(
            Some(Codec::H264),
            &[0x7C, 0x80 | 5, 0xAA]
        ));
        assert!(!is_rtp_keyframe_start(Some(Codec::H264), &[0x7C, 5, 0xAA]));
        assert!(!is_rtp_keyframe_start(
            Some(Codec::H264),
            &[0x7C, 0x80 | 1, 0xAA]
        ));

        assert!(is_rtp_keyframe_start(Some(Codec::H265), &[32 << 1, 0x01]));
        assert!(is_rtp_keyframe_start(Some(Codec::H265), &[33 << 1, 0x01]));
        assert!(is_rtp_keyframe_start(Some(Codec::H265), &[19 << 1, 0x01]));
        assert!(!is_rtp_keyframe_start(Some(Codec::H265), &[1 << 1, 0x01]));
        assert!(is_rtp_keyframe_start(
            Some(Codec::H265),
            &[49 << 1, 0x01, 0x80 | 19]
        ));
        assert!(!is_rtp_keyframe_start(
            Some(Codec::H265),
            &[49 << 1, 0x01, 19]
        ));

        assert!(is_rtp_keyframe_start(Some(Codec::Av1), &[0x18, 0x08]));
        assert!(!is_rtp_keyframe_start(Some(Codec::Av1), &[0x10, 0x08]));
        assert!(!is_rtp_keyframe_start(Some(Codec::Av1), &[0x98, 0x08]));

        assert!(is_rtp_keyframe_start(Some(Codec::Vp8), &[0x10, 0x00]));
        assert!(!is_rtp_keyframe_start(Some(Codec::Vp8), &[0x10, 0x01]));
        assert!(is_rtp_keyframe_start(
            Some(Codec::Vp8),
            &[0x90, 0x80, 0x80, 0x01, 0x00]
        ));

        assert!(is_rtp_keyframe_start(Some(Codec::Vp9), &[0x08]));
        assert!(!is_rtp_keyframe_start(Some(Codec::Vp9), &[0x48]));

        assert!(is_rtp_keyframe_start(None, &[0x00]));
    }
}
