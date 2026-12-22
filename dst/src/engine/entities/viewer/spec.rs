//! Declarative viewer configuration, track subscription state, and stall modes.

use crate::engine::entities::net::Link;

/// Media track subscription flags for a viewer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaState {
    /// Whether video forwarding is active.
    pub video: bool,
    /// Whether audio forwarding is active.
    pub audio: bool,
}

impl MediaState {
    /// Both video and audio enabled.
    pub const PLAYING: Self = Self {
        video: true,
        audio: true,
    };
    /// Audio enabled, video paused.
    pub const AUDIO_ONLY: Self = Self {
        video: false,
        audio: true,
    };
    /// Video enabled, audio muted.
    pub const VIDEO_ONLY: Self = Self {
        video: true,
        audio: false,
    };
    /// Both tracks paused.
    pub const PAUSED: Self = Self {
        video: false,
        audio: false,
    };
    /// All four track-state combinations in deterministic test order.
    pub const ALL: [Self; 4] = [
        Self::PLAYING,
        Self::AUDIO_ONLY,
        Self::VIDEO_ONLY,
        Self::PAUSED,
    ];

    /// Compact `v=/a=` label used in events and logs.
    pub fn label(self) -> &'static str {
        match (self.video, self.audio) {
            (true, true) => "v=1,a=1",
            (false, true) => "v=0,a=1",
            (true, false) => "v=1,a=0",
            (false, false) => "v=0,a=0",
        }
    }
}

/// Simulated client-side network/process stall state on a viewer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewerStall {
    /// Normal bidirectional operation.
    None,
    /// Outbound/timer processing continues, inbound datagrams are ignored.
    ReadOnly,
    /// Event loop completely stalled (`str0m` receives neither packets nor timeouts).
    Frozen,
}

impl ViewerStall {
    /// Snake-case label used in telemetry and event records.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ReadOnly => "read_only",
            Self::Frozen => "frozen",
        }
    }
}

/// Declarative specification for one simulated viewer joining the session.
#[derive(Debug, Clone)]
pub struct ViewerSpec {
    /// Unique viewer identifier.
    pub id: String,
    /// Whether this viewer is expected to finish ICE/DTLS (`false` for blackholed probes).
    pub expect_connect: bool,
    /// Initial track subscription state advertised via player data channel.
    pub initial_media: MediaState,
    /// Per-viewer downlink impairment config (`core -> viewer`).
    pub downlink: Link,
    /// Per-viewer uplink impairment config (`viewer -> core`).
    pub uplink: Link,
    /// Bypass relay admission caps (`max_peers` / `max_uplink_mbps`).
    pub bypass_admission: bool,
}

impl ViewerSpec {
    /// Creates a healthy viewer with default unimpaired links and admission checks enabled.
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            expect_connect: true,
            initial_media: MediaState::PLAYING,
            downlink: Link::new(),
            uplink: Link::new(),
            bypass_admission: false,
        }
    }

    /// Sets whether the viewer is expected to complete its handshake.
    pub fn expect_connect(mut self, expect_connect: bool) -> Self {
        self.expect_connect = expect_connect;
        self
    }

    /// Sets the initial audio/video track subscription state.
    pub fn initial_media(mut self, media: MediaState) -> Self {
        self.initial_media = media;
        self
    }

    /// Sets the viewer's downlink link config.
    pub fn downlink(mut self, downlink: Link) -> Self {
        self.downlink = downlink;
        self
    }

    /// Sets the viewer's uplink link config.
    pub fn uplink(mut self, uplink: Link) -> Self {
        self.uplink = uplink;
        self
    }

    /// Controls whether this viewer bypasses relay admission limits (`max_peers` / `max_uplink_mbps`).
    pub fn bypass_admission(mut self, bypass: bool) -> Self {
        self.bypass_admission = bypass;
        self
    }
}
