use std::collections::BTreeMap;
use std::time::Duration;

use crate::engine::time::SimTime;

const JITTER_BUFFER_MIN_WAIT: Duration = Duration::from_millis(200);
const JITTER_BUFFER_MAX_WAIT: Duration = Duration::from_millis(600);

#[derive(Debug, Clone, Copy)]
pub(super) struct ReadyFrame {
    pub(super) is_keyframe: bool,
    pub(super) completed_at: SimTime,
    pub(super) emitted_at: SimTime,
}

pub(super) enum PopAction {
    Decode { frame_idx: u64, frame: ReadyFrame },
    PacketLossStall,
    Wait,
}

#[derive(Debug)]
pub(super) struct JitterBuffer {
    frames: BTreeMap<u64, ReadyFrame>,
}

impl JitterBuffer {
    pub(super) fn new() -> Self {
        Self {
            frames: BTreeMap::new(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.frames.len()
    }

    pub(super) fn clear(&mut self) {
        self.frames.clear();
    }

    pub(super) fn insert(&mut self, frame_idx: u64, frame: ReadyFrame) {
        self.frames.insert(frame_idx, frame);
    }

    pub(super) fn next_wakeup(&self, last_rtt_ms: Option<u64>) -> Option<SimTime> {
        let wait = wait_budget(last_rtt_ms);
        self.frames.values().next().map(|f| f.completed_at + wait)
    }

    /// Pops the next frame to decode, returning the action plus the count of frames
    /// dropped late in this pop for the caller to emit. `max_wait` is the caller's
    /// precomputed jitter budget so the flush loop does not recompute it per pop.
    pub(super) fn pop_next(
        &mut self,
        now: SimTime,
        max_wait: Duration,
        last_decoded: Option<u64>,
        seeking_keyframe: bool,
    ) -> (PopAction, u64) {
        if let Some(prev) = last_decoded {
            // Stale keys form the sorted map's front run, so drain them with pop_first
            // instead of walking every key with retain; nothing stale is the common case.
            while self
                .frames
                .iter()
                .next()
                .is_some_and(|(&idx, _)| idx <= prev)
            {
                self.frames.pop_first();
            }

            if let Some(frame) = self.frames.remove(&(prev + 1)) {
                return (
                    PopAction::Decode {
                        frame_idx: prev + 1,
                        frame,
                    },
                    0,
                );
            }
            if !seeking_keyframe {
                let expired = self
                    .frames
                    .values()
                    .next()
                    .is_some_and(|f| now.elapsed_since(f.completed_at) >= max_wait);
                if !expired {
                    return (PopAction::Wait, 0);
                }
                if let Some(result) = self.pop_keyframe() {
                    return result;
                }
                let dropped = self.frames.len() as u64;
                self.frames.clear();
                return (PopAction::PacketLossStall, dropped);
            }
        }
        if let Some(result) = self.pop_keyframe() {
            return result;
        }
        let before = self.frames.len();
        self.frames
            .retain(|_, f| now.elapsed_since(f.completed_at) <= max_wait);
        let dropped = (before - self.frames.len()) as u64;
        (PopAction::Wait, dropped)
    }

    fn pop_keyframe(&mut self) -> Option<(PopAction, u64)> {
        let kf_idx = self
            .frames
            .iter()
            .find(|(_, f)| f.is_keyframe)
            .map(|(&idx, _)| idx)?;
        // Keys before the keyframe are the front run; drain them without a full retain walk.
        let mut dropped = 0u64;
        while self
            .frames
            .iter()
            .next()
            .is_some_and(|(&idx, _)| idx < kf_idx)
        {
            self.frames.pop_first();
            dropped += 1;
        }
        let frame = self.frames.remove(&kf_idx).expect("keyframe present");
        Some((
            PopAction::Decode {
                frame_idx: kf_idx,
                frame,
            },
            dropped,
        ))
    }
}

pub(super) fn wait_budget(last_rtt_ms: Option<u64>) -> Duration {
    let Some(rtt_ms) = last_rtt_ms else {
        return JITTER_BUFFER_MIN_WAIT;
    };
    let budget_ms = (rtt_ms as f64 * 1.5 + 80.0).round() as u64;
    Duration::from_millis(budget_ms).clamp(JITTER_BUFFER_MIN_WAIT, JITTER_BUFFER_MAX_WAIT)
}
