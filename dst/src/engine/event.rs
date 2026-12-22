//! Discrete simulation events: the typed kind catalog and its log/trace renderers.

use super::entities::net::{DropDirection, DropReason, Loss, RateLimit, TrafficClass};
use super::entities::viewer::{MediaState, ViewerStall};
use super::time::SimTime;

/// One simulation event: its timestamp and typed kind, as returned by
/// [`Engine::step_events`](crate::engine::Engine::step_events).
pub type SimEvent = (SimTime, EventKind);

/// Typed payload of one discrete simulation event, paired with its timestamp in [`SimEvent`].
#[derive(Debug, Clone)]
pub enum EventKind {
    /// Viewer `id` joined the session.
    ViewerJoin {
        /// Viewer identifier.
        id: String,
        /// Whether the viewer's WebRTC handshake is expected to complete.
        expect_connect: bool,
        /// Viewer downlink shaper rate.
        down_rate: RateLimit,
        /// Viewer downlink base delay in milliseconds.
        down_delay_ms: f64,
    },
    /// Viewer `id` departed cleanly; `survived` reports whether viewer and relay sessions
    /// were both connected and alive at departure (`false` for an already-departed viewer).
    ViewerLeave {
        /// Viewer identifier.
        id: String,
        /// Whether viewer and relay sessions were both connected and alive at departure.
        survived: bool,
    },
    /// Viewer `id` entered or left a client-side stall mode.
    ViewerStall {
        /// Viewer identifier.
        id: String,
        /// The stall mode now applied.
        stall: ViewerStall,
    },
    /// Viewer `id` switched audio/video subscription.
    ViewerMedia {
        /// Viewer identifier.
        id: String,
        /// The new media subscription state.
        media: MediaState,
    },
    /// Viewer `id` rebinds its NAT source port.
    NatRebind {
        /// Viewer identifier.
        id: String,
        /// The new source port.
        port: u16,
    },
    /// Viewer `id`'s join offer was rejected by relay admission.
    OfferRejected {
        /// Viewer identifier.
        id: String,
        /// Rejection reason from admission control.
        reason: String,
    },
    /// Host uplink link configuration replaced.
    HostUplink {
        /// Shaper, AQM, or policer rate limit.
        rate: RateLimit,
        /// Packet loss model.
        loss: Loss,
        /// Base propagation delay in milliseconds.
        base_delay_ms: f64,
        /// Optional MTU limit in bytes.
        mtu: Option<usize>,
    },
    /// Host downlink link configuration replaced.
    HostDownlink {
        /// Packet loss model.
        loss: Loss,
        /// Base propagation delay in milliseconds.
        base_delay_ms: f64,
    },
    /// Host uplink rate limit updated.
    HostUplinkRate {
        /// The new rate limit.
        rate: RateLimit,
    },
    /// Host uplink loss model updated.
    HostUplinkLoss {
        /// The new loss model.
        loss: Loss,
    },
    /// Host bidirectional blackout toggled.
    HostBlackout {
        /// Whether blackout is now enabled.
        blackout: bool,
    },
    /// Host UDP `WouldBlock` probability updated.
    HostWouldBlock {
        /// Probability (`0.0..=1.0`) that host sends return `WouldBlock`.
        prob: f64,
    },
    /// One packet dropped inside the simulated network medium.
    NetDrop {
        /// Direction of the link the drop occurred on.
        direction: DropDirection,
        /// Reason the packet was dropped.
        reason: DropReason,
        /// RTP media or control traffic class of the dropped packet.
        class: TrafficClass,
    },
    /// Media encoder target bitrate adjusted.
    EncoderBitrate {
        /// New target bitrate in kbps.
        kbps: u32,
    },
    /// Encoder stall observed while producing a frame.
    EncoderStall {
        /// Stall duration in milliseconds.
        stall_ms: u64,
    },
    /// Relay requested and the source sent a keyframe (PLI).
    PliSent,
    /// Relay congestion mode changed.
    RelayCongested {
        /// Whether the relay is now congested.
        congested: bool,
    },

    // -----------------------------------------------------------------------
    // Viewer telemetry facts: precise per-frame/per-sample records emitted into
    // the caller-consumed telemetry stream (not logged, not traced).
    // -----------------------------------------------------------------------
    /// Viewer `id`'s WebRTC handshake completed.
    Connected {
        /// Viewer identifier.
        id: String,
    },
    /// Relay offered video frame `frame_idx` to viewer `id`.
    FrameExpected {
        /// Viewer identifier.
        id: String,
        /// Offered frame index.
        frame_idx: u64,
        /// Whether the relay is still awaiting a keyframe for this viewer.
        awaiting_kf: bool,
        /// Whether the frame counts as actively expected (video active and not frozen).
        active: bool,
    },
    /// Viewer `id` reassembled video frame `frame_idx` from RTP.
    FrameCompleted {
        /// Viewer identifier.
        id: String,
        /// Completed frame index.
        frame_idx: u64,
    },
    /// Viewer `id` rejected reassembled frame `frame_idx` via H.264 NAL/marker validation.
    FrameBitstreamInvalid {
        /// Viewer identifier.
        id: String,
        /// Invalid frame index.
        frame_idx: u64,
    },
    /// Viewer `id` decoded video frame `frame_idx`.
    FrameDecoded {
        /// Viewer identifier.
        id: String,
        /// Decoded frame index.
        frame_idx: u64,
        /// Precise timestamp the frame was emitted by the source.
        emitted_at: SimTime,
        /// Whether the frame decoded cleanly in the contiguous forward order.
        contiguous: bool,
        /// Whether the frame was late or duplicate behind the decoder high-water mark.
        late_or_duplicate: bool,
    },
    /// Viewer `id` dropped `count` frames past the jitter-buffer recovery budget.
    FrameDroppedLate {
        /// Viewer identifier.
        id: String,
        /// Number of frames dropped late.
        count: u64,
    },
    /// Viewer `id` evicted `count` incomplete frames under capacity pressure.
    FrameDroppedIncomplete {
        /// Viewer identifier.
        id: String,
        /// Number of incomplete frames evicted.
        count: u64,
    },
    /// Viewer `id` entered a freeze episode starting at `started_at`.
    FreezeEpisode {
        /// Viewer identifier.
        id: String,
        /// Precise timestamp the freeze gap began.
        started_at: SimTime,
    },
    /// Viewer `id` reported one PeerStats RTT sample.
    RttSample {
        /// Viewer identifier.
        id: String,
        /// Round-trip time in microseconds.
        rtt_us: u64,
    },
    /// Relay expected `pkts` audio RTP packets for viewer `id`.
    AudioExpected {
        /// Viewer identifier.
        id: String,
        /// Number of expected audio packets.
        pkts: u64,
    },
    /// Viewer `id` received one audio RTP packet.
    AudioRx {
        /// Viewer identifier.
        id: String,
    },
    /// Viewer `id` requested a keyframe PLI.
    PliRequested {
        /// Viewer identifier.
        id: String,
    },
}

impl EventKind {
    /// Returns the stable snake-case kind identifier used in logs and trace rows.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ViewerJoin { .. } => "viewer_join",
            Self::ViewerLeave { .. } => "viewer_leave",
            Self::ViewerStall { .. } => "viewer_stall",
            Self::ViewerMedia { .. } => "viewer_media",
            Self::NatRebind { .. } => "nat_rebind",
            Self::OfferRejected { .. } => "offer_rejected",
            Self::HostUplink { .. } => "host_uplink",
            Self::HostDownlink { .. } => "host_downlink",
            Self::HostUplinkRate { .. } => "host_uplink_rate",
            Self::HostUplinkLoss { .. } => "host_uplink_loss",
            Self::HostBlackout { .. } => "host_blackout",
            Self::HostWouldBlock { .. } => "host_wouldblock",
            Self::NetDrop { .. } => "net_drop",
            Self::EncoderBitrate { .. } => "encoder_bitrate",
            Self::EncoderStall { .. } => "encoder_stall",
            Self::PliSent => "pli_sent",
            Self::RelayCongested { .. } => "relay_congested",
            Self::Connected { .. } => "connected",
            Self::FrameExpected { .. } => "frame_expected",
            Self::FrameCompleted { .. } => "frame_completed",
            Self::FrameBitstreamInvalid { .. } => "frame_bitstream_invalid",
            Self::FrameDecoded { .. } => "frame_decoded",
            Self::FrameDroppedLate { .. } => "frame_dropped_late",
            Self::FrameDroppedIncomplete { .. } => "frame_dropped_incomplete",
            Self::FreezeEpisode { .. } => "freeze_episode",
            Self::RttSample { .. } => "rtt_sample",
            Self::AudioExpected { .. } => "audio_expected",
            Self::AudioRx { .. } => "audio_rx",
            Self::PliRequested { .. } => "pli_requested",
        }
    }

    /// Returns the entity identifier the event targets, if any (viewer-scoped events only).
    pub fn target(&self) -> Option<&str> {
        match self {
            Self::ViewerJoin { id, .. }
            | Self::ViewerLeave { id, .. }
            | Self::ViewerStall { id, .. }
            | Self::ViewerMedia { id, .. }
            | Self::NatRebind { id, .. }
            | Self::OfferRejected { id, .. }
            | Self::Connected { id, .. }
            | Self::FrameExpected { id, .. }
            | Self::FrameCompleted { id, .. }
            | Self::FrameBitstreamInvalid { id, .. }
            | Self::FrameDecoded { id, .. }
            | Self::FrameDroppedLate { id, .. }
            | Self::FrameDroppedIncomplete { id, .. }
            | Self::FreezeEpisode { id, .. }
            | Self::RttSample { id, .. }
            | Self::AudioExpected { id, .. }
            | Self::AudioRx { id, .. }
            | Self::PliRequested { id, .. } => Some(id),
            Self::HostUplink { .. }
            | Self::HostDownlink { .. }
            | Self::HostUplinkRate { .. }
            | Self::HostUplinkLoss { .. }
            | Self::HostBlackout { .. }
            | Self::HostWouldBlock { .. }
            | Self::NetDrop { .. }
            | Self::EncoderBitrate { .. }
            | Self::EncoderStall { .. }
            | Self::PliSent
            | Self::RelayCongested { .. } => None,
        }
    }

    /// Renders the event detail string stamped onto logs and trace rows.
    pub fn detail(&self) -> String {
        match self {
            Self::ViewerJoin {
                expect_connect,
                down_rate,
                down_delay_ms,
                ..
            } => format!(
                "expect_connect={expect_connect} down_rate={down_rate:?} down_delay_ms={down_delay_ms:.1}"
            ),
            Self::ViewerLeave { .. } => "scheduled".to_owned(),
            Self::ViewerStall { stall, .. } => stall.as_str().to_owned(),
            Self::ViewerMedia { media, .. } => media.label().to_owned(),
            Self::NatRebind { port, .. } => format!("port={port}"),
            Self::OfferRejected { reason, .. } => reason.clone(),
            Self::HostUplink {
                rate,
                loss,
                base_delay_ms,
                mtu,
            } => format!("rate={rate:?} loss={loss:?} base_ms={base_delay_ms:.1} mtu={mtu:?}"),
            Self::HostDownlink {
                loss,
                base_delay_ms,
            } => format!("loss={loss:?} base_ms={base_delay_ms:.1}"),
            Self::HostUplinkRate { rate } => format!("{rate:?}"),
            Self::HostUplinkLoss { loss } => format!("{loss:?}"),
            Self::HostBlackout { blackout } => blackout.to_string(),
            Self::HostWouldBlock { prob } => format!("{prob:.2}"),
            Self::NetDrop {
                direction,
                reason,
                class,
            } => format!(
                "dir={} reason={} class={}",
                direction.as_str(),
                reason.as_str(),
                class.as_str()
            ),
            Self::EncoderBitrate { kbps } => format!("{kbps}kbps"),
            Self::EncoderStall { stall_ms } => format!("dur_ms={stall_ms}"),
            Self::PliSent => "relay".to_owned(),
            Self::RelayCongested { congested } => congested.to_string(),
            Self::Connected { .. } => "handshake".to_owned(),
            Self::FrameExpected {
                frame_idx,
                awaiting_kf,
                active,
                ..
            } => format!("frame={frame_idx} awaiting_kf={awaiting_kf} active={active}"),
            Self::FrameCompleted { frame_idx, .. }
            | Self::FrameBitstreamInvalid { frame_idx, .. } => format!("frame={frame_idx}"),
            Self::FrameDecoded {
                frame_idx,
                contiguous,
                late_or_duplicate,
                ..
            } => format!(
                "frame={frame_idx} contiguous={contiguous} late_or_duplicate={late_or_duplicate}"
            ),
            Self::FrameDroppedLate { count, .. } | Self::FrameDroppedIncomplete { count, .. } => {
                format!("count={count}")
            }
            Self::FreezeEpisode { .. } => "freeze".to_owned(),
            Self::RttSample { rtt_us, .. } => format!("rtt_us={rtt_us}"),
            Self::AudioExpected { pkts, .. } => format!("pkts={pkts}"),
            Self::AudioRx { .. } => "rx".to_owned(),
            Self::PliRequested { .. } => "pli".to_owned(),
        }
    }
}
