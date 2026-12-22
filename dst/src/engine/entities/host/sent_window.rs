//! Sliding window mapping recent RTP timestamps to host frame metadata.

use crate::engine::time::SimTime;

const SENT_WINDOW_CAP: usize = 512;

/// Metadata stored when the host packetizes one video frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SentFrameMeta {
    /// RTP packets the frame was split into.
    pub pkts: usize,
    /// Monotonic source frame index (`pts.max(0)`).
    pub frame_idx: u64,
    /// Whether the source emitted the frame as a keyframe.
    pub is_keyframe: bool,
    /// Virtual capture time of the frame (end-to-end latency origin).
    pub emitted_at: SimTime,
}

impl SentFrameMeta {
    const EMPTY: Self = Self {
        pkts: 0,
        frame_idx: 0,
        is_keyframe: false,
        emitted_at: SimTime::ZERO,
    };
}

/// Bounded circular window mapping recent 32-bit RTP timestamps to [`SentFrameMeta`].
///
/// Retains only the newest 512 video frames so 32-bit RTP timestamp wrap-around at
/// ~13h 15m (90 kHz) never collides with historical frames.
#[derive(Debug, Clone)]
pub struct SentFrameWindow {
    entries: Vec<(u32, SentFrameMeta, bool)>,
    head: usize,
    len: usize,
}

impl SentFrameWindow {
    /// Creates a pre-allocated 512-entry sliding frame window.
    pub fn new() -> Self {
        Self {
            entries: vec![(0, SentFrameMeta::EMPTY, false); SENT_WINDOW_CAP],
            head: 0,
            len: 0,
        }
    }

    /// Inserts or overwrites the metadata for the frame starting with `rtp_ts`.
    pub fn push(&mut self, rtp_ts: u32, meta: SentFrameMeta) {
        self.entries[self.head] = (rtp_ts, meta, true);
        self.head = (self.head + 1) % SENT_WINDOW_CAP;
        self.len = (self.len + 1).min(SENT_WINDOW_CAP);
    }

    /// Returns the newest recorded metadata matching `rtp_ts`, scanning from most recent.
    pub fn get(&self, rtp_ts: u32) -> Option<SentFrameMeta> {
        for offset in 0..self.len {
            let idx = (self.head + SENT_WINDOW_CAP - 1 - offset) % SENT_WINDOW_CAP;
            let (ts, meta, occupied) = self.entries[idx];
            if occupied && ts == rtp_ts {
                return Some(meta);
            }
        }
        None
    }
}

impl Default for SentFrameWindow {
    fn default() -> Self {
        Self::new()
    }
}
