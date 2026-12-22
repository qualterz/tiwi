//! Packet drop accounting and taxonomy: per-reason breakdowns, drop directions and
//! reasons, traffic classification, and the RTP media classifier.

use std::ops::AddAssign;

/// Detailed packet drop reasons summed inside [`Drops`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DropBreakdown {
    /// Exceeded configured link MTU.
    pub mtu: u64,
    /// Dropped by tail-drop or RED AQM queue.
    pub queue: u64,
    /// Dropped by an exhausted token-bucket policer.
    pub policer: u64,
    /// Dropped by the Bernoulli or Gilbert loss model.
    pub loss: u64,
    /// Dropped during a link or socket blackout.
    pub blackout: u64,
    /// Dropped because the target viewer socket buffer was full.
    pub recv_buf: u64,
    /// Dropped because the host receive socket buffer was full.
    pub host_recv_buf: u64,
    /// Dropped because no viewer owns the destination address (e.g. post-NAT rebind/departure).
    pub unroutable_nat: u64,
    /// Dropped mid-flight because the destination viewer was removed before delivery.
    pub viewer_gone: u64,
}

impl DropBreakdown {
    /// Sums all drop reasons in this breakdown.
    pub fn total(self) -> u64 {
        self.mtu
            + self.queue
            + self.policer
            + self.loss
            + self.blackout
            + self.recv_buf
            + self.host_recv_buf
            + self.unroutable_nat
            + self.viewer_gone
    }
}

impl AddAssign for DropBreakdown {
    fn add_assign(&mut self, rhs: Self) {
        self.mtu += rhs.mtu;
        self.queue += rhs.queue;
        self.policer += rhs.policer;
        self.loss += rhs.loss;
        self.blackout += rhs.blackout;
        self.recv_buf += rhs.recv_buf;
        self.host_recv_buf += rhs.host_recv_buf;
        self.unroutable_nat += rhs.unroutable_nat;
        self.viewer_gone += rhs.viewer_gone;
    }
}

/// Drop counters split strictly between RTP `media` and STUN/DTLS/RTCP `ctrl` traffic.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Drops {
    /// Drops affecting RTP media datagrams.
    pub media: DropBreakdown,
    /// Drops affecting control datagrams (STUN, DTLS, RTCP).
    pub ctrl: DropBreakdown,
}

impl Drops {
    /// Returns mutable access to the breakdown matching `is_media`.
    pub fn bucket_mut(&mut self, is_media: bool) -> &mut DropBreakdown {
        if is_media {
            &mut self.media
        } else {
            &mut self.ctrl
        }
    }

    /// Total drops summed across media and control channels.
    pub fn total(self) -> u64 {
        self.media.total() + self.ctrl.total()
    }

    /// Combines media and control drops reason-by-reason.
    #[cfg(test)]
    pub fn combined(self) -> DropBreakdown {
        let mut out = self.media;
        out += self.ctrl;
        out
    }
}

impl AddAssign for Drops {
    fn add_assign(&mut self, rhs: Self) {
        self.media += rhs.media;
        self.ctrl += rhs.ctrl;
    }
}

/// Direction of the link a packet drop occurred on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropDirection {
    /// Host-to-viewer host uplink direction.
    HostUplink,
    /// Viewer-to-host host downlink direction.
    HostDownlink,
    /// Viewer-to-host uplink direction of one viewer link.
    ViewerUplink,
    /// Host-to-viewer downlink direction of one viewer link.
    ViewerDownlink,
}

impl DropDirection {
    /// Returns the stable snake-case identifier used in logs and trace rows.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HostUplink => "host_uplink",
            Self::HostDownlink => "host_downlink",
            Self::ViewerUplink => "viewer_uplink",
            Self::ViewerDownlink => "viewer_downlink",
        }
    }
}

/// Reason a packet was dropped inside the network medium.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    /// Dropped during a link or socket blackout.
    Blackout,
    /// Exceeded the configured link MTU.
    Mtu,
    /// Dropped by a tail-drop or RED AQM queue.
    Queue,
    /// Dropped by an exhausted token-bucket policer.
    Policer,
    /// Dropped by the Bernoulli or Gilbert loss model.
    Loss,
    /// Dropped because the viewer receive socket buffer was full.
    RecvBuf,
    /// Dropped because the host receive socket buffer was full.
    HostRecvBuf,
    /// Dropped because no viewer owned the destination address.
    UnroutableNat,
    /// Dropped mid-flight because the destination viewer was removed.
    ViewerGone,
}

impl DropReason {
    /// Returns the stable snake-case identifier used in logs and trace rows.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Blackout => "blackout",
            Self::Mtu => "mtu",
            Self::Queue => "queue",
            Self::Policer => "policer",
            Self::Loss => "loss",
            Self::RecvBuf => "recv_buf",
            Self::HostRecvBuf => "host_recv_buf",
            Self::UnroutableNat => "unroutable_nat",
            Self::ViewerGone => "viewer_gone",
        }
    }
}

/// RTP media or control traffic class of a dropped packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrafficClass {
    /// RTP media datagram.
    Media,
    /// STUN, DTLS, or RTCP control datagram.
    Ctrl,
}

impl TrafficClass {
    /// Returns the stable snake-case identifier used in logs and trace rows.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Media => "media",
            Self::Ctrl => "ctrl",
        }
    }
}

/// Classifies a UDP payload as RTP media per RFC 7983 and RFC 5761.
///
/// Separates media-plane RNG draws from control-plane churn (STUN `0..=63`, DTLS
/// `20..=63`, RTCP `128..=191` with payload type `192..=207`).
pub fn is_rtp_media(data: &[u8]) -> bool {
    data.len() >= 2 && (128..=191).contains(&data[0]) && !(192..=207).contains(&data[1])
}

#[cfg(test)]
mod tests {
    use super::{Drops, is_rtp_media};

    #[test]
    fn drops_split_and_combine_cleanly() {
        let mut a = Drops::default();
        a.bucket_mut(true).loss = 4;
        a.bucket_mut(false).queue = 2;
        assert_eq!(a.total(), 6);
        assert_eq!(a.combined().loss, 4);
        assert_eq!(a.combined().queue, 2);
    }

    #[test]
    fn rfc7983_rtp_media_classification_excludes_control() {
        assert!(!is_rtp_media(&[]));
        assert!(!is_rtp_media(&[0x00, 0x01])); // STUN
        assert!(!is_rtp_media(&[22, 0xFE])); // DTLS
        assert!(!is_rtp_media(&[0x80, 200])); // RTCP SR
        assert!(is_rtp_media(&[0x80, 96])); // RTP dynamic PT 96
        assert!(is_rtp_media(&[0x80, 224])); // RTP PT 96 + marker bit
    }
}
