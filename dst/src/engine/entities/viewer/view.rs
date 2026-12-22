use tiwi_daemon::relay::ViewerSession;

use crate::engine::entities::host::Relay;

use super::{Viewer, ViewerStall};

/// Zero-allocation read-only handle pairing one live viewer with its relay session state.
#[derive(Clone, Copy)]
pub struct ViewerView<'a> {
    viewer: &'a Viewer,
    session: Option<&'a ViewerSession>,
    relay: &'a Relay,
}

impl<'a> ViewerView<'a> {
    pub(crate) fn new(
        viewer: &'a Viewer,
        session: Option<&'a ViewerSession>,
        relay: &'a Relay,
    ) -> Self {
        Self {
            viewer,
            session,
            relay,
        }
    }

    /// Returns the viewer identifier.
    pub fn id(&self) -> &'a str {
        &self.viewer.id
    }

    /// Returns whether this viewer is expected to complete ICE/DTLS.
    pub fn expect_connect(&self) -> bool {
        self.viewer.expect_connect
    }

    /// Returns whether the viewer-side WebRTC handshake completed.
    pub fn connected(&self) -> bool {
        self.viewer.is_connected()
    }

    /// Returns whether the relay-side session is currently connected.
    pub fn relay_connected(&self) -> bool {
        self.session.is_some_and(|st| st.connected)
    }

    /// Returns whether both viewer and relay sessions remain connected and alive.
    pub fn survived(&self) -> bool {
        self.relay.viewer_survived(self.viewer)
    }

    /// Returns whether video forwarding is active on the relay session.
    pub fn video_active(&self) -> bool {
        self.session.is_some_and(|st| st.video_active)
    }

    /// Returns the viewer's current simulated stall mode.
    pub fn stall(&self) -> ViewerStall {
        self.viewer.stall
    }

    /// Returns the latest relay-measured RTT in microseconds.
    pub fn rtt_us(&self) -> Option<u64> {
        self.session
            .and_then(|st| st.last_rtt)
            .map(|d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
    }

    /// Returns the minimum relay-measured RTT in microseconds.
    pub fn min_rtt_us(&self) -> Option<u64> {
        self.session
            .and_then(|st| st.min_rtt)
            .map(|d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
    }

    /// Returns the latest relay-reported packet loss ratio (`0.0..=1.0`).
    pub fn loss(&self) -> Option<f32> {
        self.session.and_then(|st| st.last_loss)
    }

    /// Returns the number of completed video frames currently buffered in the decoder jitter buffer.
    pub fn jitter_buf_len(&self) -> u32 {
        u32::try_from(self.viewer.decoder().jitter_buf_len()).unwrap_or(u32::MAX)
    }
}
