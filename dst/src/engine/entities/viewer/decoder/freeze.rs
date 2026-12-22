use std::time::Duration;

use crate::engine::event::{EventKind, SimEvent};
use crate::engine::time::SimTime;

const FREEZE_DETECT_MS: u64 = 500;
const FREEZE_DETECT: Duration = Duration::from_millis(FREEZE_DETECT_MS);
const PLI_REREQUEST_COOLDOWN: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub(super) struct FreezeTracker {
    video_resumed_at: Option<SimTime>,
    last_decoded_frame_at: Option<SimTime>,
    last_pli_sent_at: Option<SimTime>,
}

impl FreezeTracker {
    pub(super) fn new() -> Self {
        Self {
            video_resumed_at: None,
            last_decoded_frame_at: None,
            last_pli_sent_at: None,
        }
    }

    pub(super) fn on_video_resumed(&mut self, now: SimTime) {
        self.last_decoded_frame_at = None;
        self.video_resumed_at = Some(now);
    }

    pub(super) fn on_video_paused(
        &mut self,
        now: SimTime,
        id: &str,
        telemetry: &mut Vec<SimEvent>,
    ) {
        if let Some(prev_at) = self.last_decoded_frame_at {
            self.check_freeze_gap(prev_at, now, id, telemetry);
        }
        self.last_decoded_frame_at = None;
        self.video_resumed_at = None;
    }

    pub(super) fn on_frame_decoded(
        &mut self,
        now: SimTime,
        id: &str,
        telemetry: &mut Vec<SimEvent>,
    ) {
        if let Some(prev_at) = self.last_decoded_frame_at {
            self.check_freeze_gap(prev_at, now, id, telemetry);
        } else if let Some(resumed_at) = self.video_resumed_at {
            self.check_freeze_gap(resumed_at, now, id, telemetry);
        }
        self.last_decoded_frame_at = Some(now);
        self.video_resumed_at = None;
    }

    pub(super) fn next_pli_wakeup(&self, connected_at: Option<SimTime>) -> Option<SimTime> {
        connected_at?;
        let base = self.freeze_reference(connected_at)?;
        let freeze_at = base + FREEZE_DETECT;
        Some(
            self.last_pli_sent_at
                .map_or(freeze_at, |t| (t + PLI_REREQUEST_COOLDOWN).max(freeze_at)),
        )
    }

    pub(super) fn try_request_pli(
        &mut self,
        now: SimTime,
        connected_at: Option<SimTime>,
        needs_keyframe: bool,
    ) -> bool {
        let frozen = self
            .freeze_reference(connected_at)
            .is_some_and(|last| now.elapsed_since(last) >= FREEZE_DETECT);
        let cooled_down = self
            .last_pli_sent_at
            .is_none_or(|t| now.elapsed_since(t) >= PLI_REREQUEST_COOLDOWN);
        if (frozen || needs_keyframe) && cooled_down {
            self.last_pli_sent_at = Some(now);
            true
        } else {
            false
        }
    }

    pub(super) fn finalize(
        &mut self,
        end: SimTime,
        connected_at: Option<SimTime>,
        id: &str,
        telemetry: &mut Vec<SimEvent>,
    ) {
        let Some(start) = self.freeze_reference(connected_at) else {
            return;
        };
        self.check_freeze_gap(start, end, id, telemetry);
    }

    fn freeze_reference(&self, connected_at: Option<SimTime>) -> Option<SimTime> {
        self.last_decoded_frame_at
            .or(self.video_resumed_at)
            .or(connected_at)
    }

    fn check_freeze_gap(
        &self,
        started_at: SimTime,
        ended_at: SimTime,
        id: &str,
        telemetry: &mut Vec<SimEvent>,
    ) {
        let gap_us = ended_at.elapsed_micros(started_at);
        let gap_ms = gap_us / 1_000;
        if gap_ms >= FREEZE_DETECT_MS {
            telemetry.push((
                ended_at,
                EventKind::FreezeEpisode {
                    id: id.to_owned(),
                    started_at,
                },
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::event::EventKind;
    use crate::engine::time::SimTime;

    use super::{FREEZE_DETECT_MS, FreezeTracker};

    #[test]
    fn finalize_emits_freeze_only_when_gap_meets_threshold() {
        let mut tracker = FreezeTracker::new();
        let mut telemetry = Vec::new();
        let connected = Some(SimTime::ZERO);

        tracker.on_frame_decoded(SimTime::from_millis(100), "v0", &mut telemetry);
        tracker.finalize(SimTime::from_millis(110), connected, "v0", &mut telemetry);
        assert!(telemetry.is_empty());

        tracker.finalize(
            SimTime::from_millis(100 + FREEZE_DETECT_MS),
            connected,
            "v0",
            &mut telemetry,
        );
        assert_eq!(telemetry.len(), 1);
        assert!(matches!(
            &telemetry[0],
            (
                at,
                EventKind::FreezeEpisode { id, started_at }
            ) if *at == SimTime::from_millis(100 + FREEZE_DETECT_MS)
                && id == "v0"
                && *started_at == SimTime::from_millis(100)
        ));
    }
}
