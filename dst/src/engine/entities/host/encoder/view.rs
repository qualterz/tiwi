use super::{EncoderProfile, EncoderState, EncoderStats};

/// Borrowed read-only handle over the live [`EncoderState`].
#[derive(Clone, Copy)]
pub struct EncoderView<'a> {
    encoder: &'a EncoderState,
}

impl<'a> EncoderView<'a> {
    /// Creates a read view over `encoder`.
    pub(crate) fn new(encoder: &'a EncoderState) -> Self {
        Self { encoder }
    }
}

impl EncoderView<'_> {
    /// Returns the active target video bitrate in kbps.
    pub fn bitrate_kbps(&self) -> u32 {
        self.encoder.bitrate_kbps
    }

    /// Returns the frozen encoder profile with construction-time clamping applied.
    pub fn profile(&self) -> EncoderProfile {
        self.encoder.cfg.clone()
    }

    /// Returns whether an encoder stall is currently active.
    pub fn is_stalled(&self) -> bool {
        self.encoder.is_stalled()
    }

    /// Returns the cumulative encoder frame, stall, and PLI counters.
    pub fn stats(&self) -> EncoderStats {
        self.encoder.stats
    }
}
