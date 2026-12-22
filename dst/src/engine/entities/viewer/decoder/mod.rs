//! Zero-allocation video RTP reassembler, H.264 bitstream validator, and jitter buffer.

mod freeze;
mod jitter;
mod reassembler;

use str0m::media::KeyframeRequestKind;
use str0m::rtp::RtpPacket;
use tiwi_daemon::direct::packetize::VideoCodec;

use crate::engine::entities::host::SentFrameWindow;
use crate::engine::event::{EventKind, SimEvent};
use crate::engine::time::SimTime;

use super::spec::ViewerStall;
use freeze::FreezeTracker;
use jitter::{JitterBuffer, PopAction, ReadyFrame, wait_budget};
use reassembler::RxReassembler;

/// Stateful RTP reassembler, H.264 bitstream validator, jitter buffer, and freeze tracker.
///
/// The decoder owns no aggregate telemetry: it emits precise per-frame/per-sample facts
/// into its [`telemetry`](Self::telemetry) buffer for the caller to aggregate.
#[derive(Debug)]
pub struct Decoder {
    id: String,
    joined_at: SimTime,
    connected_at: Option<SimTime>,
    last_rtt_ms: Option<u64>,
    reassembler: RxReassembler,
    jitter: JitterBuffer,
    video_active: bool,
    just_resumed_video: bool,
    last_decoded_frame_idx: Option<u64>,
    decoded_high_water: Option<u64>,
    needs_keyframe: bool,
    audio_max_seq: Option<u16>,
    audio_seen_bits: u64,
    freeze: FreezeTracker,
    telemetry: Vec<SimEvent>,
}

impl Decoder {
    /// Creates a new H.264 decoder for viewer `id` starting at `joined_at`.
    #[cfg(test)]
    pub fn new(id: String, joined_at: SimTime, video_active: bool) -> Self {
        Self::new_with_codec(id, joined_at, video_active, VideoCodec::H264)
    }

    /// Creates a new decoder configured for `codec`.
    pub fn new_with_codec(
        id: String,
        joined_at: SimTime,
        video_active: bool,
        codec: VideoCodec,
    ) -> Self {
        Self {
            id,
            joined_at,
            connected_at: None,
            last_rtt_ms: None,
            reassembler: RxReassembler::new(codec),
            jitter: JitterBuffer::new(),
            video_active,
            just_resumed_video: false,
            last_decoded_frame_idx: None,
            decoded_high_water: None,
            needs_keyframe: false,
            audio_max_seq: None,
            audio_seen_bits: 0,
            freeze: FreezeTracker::new(),
            telemetry: Vec::new(),
        }
    }

    /// Returns the timestamp the viewer spec joined (dead-handshake reaper anchor).
    pub(crate) fn joined_at(&self) -> SimTime {
        self.joined_at
    }

    /// Returns the timestamp the WebRTC handshake completed, if ever.
    pub(crate) fn connected_at(&self) -> Option<SimTime> {
        self.connected_at
    }

    /// Returns the number of completed video frames currently queued in the jitter buffer.
    pub fn jitter_buf_len(&self) -> usize {
        self.jitter.len()
    }

    /// Appends the accumulated telemetry facts into `out`, leaving the internal buffer empty.
    pub(crate) fn drain_telemetry_into(&mut self, out: &mut Vec<SimEvent>) {
        out.append(&mut self.telemetry);
    }

    /// Marks the time at which the viewer's WebRTC handshake completed.
    pub fn on_connected(&mut self, now: SimTime) {
        if self.connected_at.is_none() {
            self.connected_at = Some(now);
            self.telemetry.push((
                now,
                EventKind::Connected {
                    id: self.id.clone(),
                },
            ));
        }
    }

    /// Records one received `PeerStats` RTT sample; `rtt_us` is the precise round-trip time.
    pub fn on_rtt_sample(&mut self, now: SimTime, rtt_us: u64) {
        self.last_rtt_ms = Some(rtt_us / 1_000);
        self.telemetry.push((
            now,
            EventKind::RttSample {
                id: self.id.clone(),
                rtt_us,
            },
        ));
    }

    /// Records one offered video frame when the host offers it to this viewer.
    pub fn on_expected_video(
        &mut self,
        now: SimTime,
        frame_idx: u64,
        awaiting_keyframe: bool,
        frozen: bool,
    ) {
        let active = self.video_active && !frozen;
        self.telemetry.push((
            now,
            EventKind::FrameExpected {
                id: self.id.clone(),
                frame_idx,
                awaiting_kf: awaiting_keyframe,
                active,
            },
        ));
    }

    /// Accounts expected audio RTP packets when relay audio forwarding is active.
    pub fn on_expected_audio(&mut self, now: SimTime, pkts: u64) {
        self.telemetry.push((
            now,
            EventKind::AudioExpected {
                id: self.id.clone(),
                pkts,
            },
        ));
    }

    /// Records one received audio RTP packet, rejecting empty payloads and deduplicating `seq`.
    pub fn on_audio_rx(&mut self, now: SimTime, seq: u16, payload_len: usize) {
        if payload_len == 0 {
            self.telemetry.push((
                now,
                EventKind::FrameBitstreamInvalid {
                    id: self.id.clone(),
                    frame_idx: u64::from(seq),
                },
            ));
            return;
        }
        if !self.mark_audio_seq_seen(seq) {
            return;
        }
        self.telemetry.push((
            now,
            EventKind::AudioRx {
                id: self.id.clone(),
            },
        ));
    }

    fn mark_audio_seq_seen(&mut self, seq: u16) -> bool {
        let Some(max_seq) = self.audio_max_seq else {
            self.audio_max_seq = Some(seq);
            self.audio_seen_bits = 1;
            return true;
        };
        let forward = seq.wrapping_sub(max_seq);
        if forward == 0 {
            return false;
        }
        if forward < 0x8000 {
            self.audio_seen_bits = if forward >= 64 {
                1
            } else {
                (self.audio_seen_bits << forward) | 1
            };
            self.audio_max_seq = Some(seq);
            return true;
        }
        let behind = max_seq.wrapping_sub(seq);
        if behind >= 64 {
            return false;
        }
        let mask = 1u64 << behind;
        if (self.audio_seen_bits & mask) != 0 {
            return false;
        }
        self.audio_seen_bits |= mask;
        true
    }

    /// Updates video pause/resume state without accruing false freeze time across pauses.
    pub fn set_video_active(&mut self, active: bool, now: SimTime) {
        if self.video_active == active {
            return;
        }
        self.video_active = active;
        if active {
            self.needs_keyframe = false;
            self.just_resumed_video = true;
            self.freeze.on_video_resumed(now);
        } else {
            self.freeze
                .on_video_paused(now, &self.id, &mut self.telemetry);
            self.just_resumed_video = false;
            self.jitter.clear();
        }
    }

    /// Reassembles an incoming video RTP packet and flushes newly completed frames.
    pub fn on_video_rtp(&mut self, now: SimTime, pkt: &RtpPacket, sent_frames: &SentFrameWindow) {
        self.on_video_rtp_fields(
            now,
            pkt.header.timestamp,
            pkt.header.sequence_number,
            pkt.header.marker,
            &pkt.payload,
            sent_frames,
        );
    }

    /// Reassembles one video RTP packet from decomposed header/payload fields.
    pub fn on_video_rtp_fields(
        &mut self,
        now: SimTime,
        timestamp: u32,
        sequence_number: u16,
        marker: bool,
        payload: &[u8],
        sent_frames: &SentFrameWindow,
    ) {
        let (completed_meta, dropped_incomplete) = self.reassembler.record_packet(
            timestamp,
            sequence_number,
            marker,
            payload,
            sent_frames,
        );
        if dropped_incomplete > 0 {
            self.telemetry.push((
                now,
                EventKind::FrameDroppedIncomplete {
                    id: self.id.clone(),
                    count: dropped_incomplete,
                },
            ));
        }

        let Some((meta, valid_h264)) = completed_meta else {
            return;
        };
        self.telemetry.push((
            now,
            EventKind::FrameCompleted {
                id: self.id.clone(),
                frame_idx: meta.frame_idx,
            },
        ));
        if !valid_h264 {
            self.telemetry.push((
                now,
                EventKind::FrameBitstreamInvalid {
                    id: self.id.clone(),
                    frame_idx: meta.frame_idx,
                },
            ));
            return;
        }
        if self
            .last_decoded_frame_idx
            .is_none_or(|prev| meta.frame_idx > prev)
        {
            self.jitter.insert(
                meta.frame_idx,
                ReadyFrame {
                    is_keyframe: meta.is_keyframe,
                    completed_at: now,
                    emitted_at: meta.emitted_at,
                },
            );
            self.flush_jitter_buffer(now);
        }
    }

    /// Drains ready frames in order and requests a PLI if freeze threshold or budget elapsed.
    pub fn step_timers(
        &mut self,
        now: SimTime,
        stall: ViewerStall,
        connected: bool,
        alive: bool,
    ) -> Option<KeyframeRequestKind> {
        self.flush_jitter_buffer(now);
        if connected
            && alive
            && stall == ViewerStall::None
            && self.video_active
            && self
                .freeze
                .try_request_pli(now, self.connected_at, self.needs_keyframe)
        {
            self.telemetry.push((
                now,
                EventKind::PliRequested {
                    id: self.id.clone(),
                },
            ));
            Some(KeyframeRequestKind::Pli)
        } else {
            None
        }
    }

    /// Returns the earliest wakeup deadline needed by the jitter buffer or PLI detector.
    pub fn next_wakeup(&self) -> Option<SimTime> {
        let mut earliest = self.jitter.next_wakeup(self.last_rtt_ms);

        if self.video_active
            && let Some(pli_at) = self.freeze.next_pli_wakeup(self.connected_at)
        {
            earliest = Some(earliest.map_or(pli_at, |cur| cur.min(pli_at)));
        }
        earliest
    }

    /// Closes out any unclosed freeze gap when the viewer departs.
    pub fn finalize_freeze(&mut self, end: SimTime) {
        self.flush_jitter_buffer(end);
        if !self.video_active {
            return;
        }
        self.freeze
            .finalize(end, self.connected_at, &self.id, &mut self.telemetry);
    }

    fn flush_jitter_buffer(&mut self, now: SimTime) {
        let max_wait = wait_budget(self.last_rtt_ms);
        loop {
            let seeking_kf = self.needs_keyframe || self.just_resumed_video;
            let (action, dropped) =
                self.jitter
                    .pop_next(now, max_wait, self.last_decoded_frame_idx, seeking_kf);
            if dropped > 0 {
                self.telemetry.push((
                    now,
                    EventKind::FrameDroppedLate {
                        id: self.id.clone(),
                        count: dropped,
                    },
                ));
            }
            match action {
                PopAction::Decode { frame_idx, frame } => self.decode_frame(now, frame_idx, frame),
                PopAction::PacketLossStall => {
                    self.needs_keyframe = true;
                    break;
                }
                PopAction::Wait => break,
            }
        }
    }

    fn decode_frame(&mut self, now: SimTime, frame_idx: u64, frame: ReadyFrame) {
        let (contiguous, late_or_duplicate) =
            if self.decoded_high_water.is_none_or(|prev| frame_idx > prev) {
                let contiguous = self
                    .decoded_high_water
                    .is_none_or(|prev| frame_idx == prev + 1 || self.just_resumed_video);
                self.decoded_high_water = Some(frame_idx);
                (contiguous, false)
            } else {
                (false, true)
            };

        self.freeze
            .on_frame_decoded(now, &self.id, &mut self.telemetry);

        self.last_decoded_frame_idx = Some(frame_idx);
        self.just_resumed_video = false;
        self.needs_keyframe = false;

        self.telemetry.push((
            now,
            EventKind::FrameDecoded {
                id: self.id.clone(),
                frame_idx,
                emitted_at: frame.emitted_at,
                contiguous,
                late_or_duplicate,
            },
        ));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tiwi_daemon::direct::packetize::{EncodedFrame, FramePacketizer};

    use crate::engine::entities::host::SentFrameMeta;
    use crate::engine::entities::host::SentFrameWindow;
    use crate::engine::entities::host::encoder::{EncoderProfile, EncoderState};
    use crate::engine::event::{EventKind, SimEvent};
    use crate::engine::time::SimTime;
    use crate::random::Seed;

    use super::Decoder;

    /// Collects a decoder's telemetry facts through the drain-into API.
    fn drain_telemetry(decoder: &mut Decoder) -> Vec<SimEvent> {
        let mut out = Vec::new();
        decoder.drain_telemetry_into(&mut out);
        out
    }

    struct TestPipeline {
        src: EncoderState,
        packetizer: FramePacketizer,
        decoder: Decoder,
        sent: SentFrameWindow,
        seq: u16,
        pkts: Vec<tiwi_daemon::relay::SharedRtp>,
    }

    impl TestPipeline {
        fn new(encoder: EncoderProfile, seed: Seed, start_seq: u16) -> Self {
            let src = EncoderState::new(encoder, SimTime::ZERO, seed);
            let packetizer = FramePacketizer::new(&src.video_config());
            let mut decoder = Decoder::new("test".to_owned(), SimTime::ZERO, true);
            decoder.on_connected(SimTime::ZERO);
            Self {
                src,
                packetizer,
                decoder,
                sent: SentFrameWindow::new(),
                seq: start_seq,
                pkts: Vec::new(),
            }
        }

        fn feed_frame(&mut self, frame: &EncodedFrame, cap_at: SimTime, rx_at: SimTime) {
            self.packetizer
                .packetize(frame, cap_at.to_instant(), &mut self.pkts);
            let frame_idx = frame.pts.max(0) as u64;
            self.decoder
                .on_expected_video(rx_at, frame_idx, false, false);
            let first_ts = self.pkts.first().expect("pkts").timestamp;
            let n_pkts = self.pkts.len();
            self.sent.push(
                first_ts,
                SentFrameMeta {
                    pkts: n_pkts,
                    frame_idx,
                    is_keyframe: frame.is_keyframe,
                    emitted_at: cap_at,
                },
            );
            for (i, sp) in self.pkts.iter().enumerate() {
                self.decoder.on_video_rtp_fields(
                    rx_at,
                    sp.timestamp,
                    self.seq,
                    i + 1 == n_pkts,
                    &sp.payload,
                    &self.sent,
                );
                self.seq = self.seq.wrapping_add(1);
            }
        }

        fn poll_and_deliver(&mut self, now: SimTime, rx_delay_us: u64) {
            let packetizer = &mut self.packetizer;
            let decoder = &mut self.decoder;
            let sent = &mut self.sent;
            let seq = &mut self.seq;
            let pkts = &mut self.pkts;
            self.src.poll_each(now, |frame, cap_at| {
                if !frame.is_video {
                    return;
                }
                packetizer.packetize(frame, cap_at.to_instant(), pkts);
                let frame_idx = frame.pts.max(0) as u64;
                decoder.on_expected_video(now, frame_idx, false, false);
                let first_ts = pkts.first().expect("pkts").timestamp;
                let n_pkts = pkts.len();
                sent.push(
                    first_ts,
                    SentFrameMeta {
                        pkts: n_pkts,
                        frame_idx,
                        is_keyframe: frame.is_keyframe,
                        emitted_at: cap_at,
                    },
                );
                let rx_at = now.saturating_add_micros(rx_delay_us);
                for (i, sp) in pkts.iter().enumerate() {
                    decoder.on_video_rtp_fields(
                        rx_at,
                        sp.timestamp,
                        *seq,
                        i + 1 == n_pkts,
                        &sp.payload,
                        sent,
                    );
                    *seq = seq.wrapping_add(1);
                }
            });
        }
    }

    #[test]
    fn source_to_packetizer_to_decoder_validates_h264_and_decodes() {
        let mut pipe = TestPipeline::new(EncoderProfile::cbr(4_000, 30), Seed(1), 1);

        for step in 0..10u64 {
            pipe.poll_and_deliver(SimTime::from_millis(step * 34), 10_000);
        }

        let emitted = drain_telemetry(&mut pipe.decoder);
        let mut decoded = 0;
        let mut contiguous_decoded = 0;
        let mut invalid = 0;
        for (_, kind) in &emitted {
            match kind {
                EventKind::FrameDecoded { contiguous, .. } => {
                    decoded += 1;
                    contiguous_decoded += u64::from(*contiguous);
                }
                EventKind::FrameBitstreamInvalid { .. } => invalid += 1,
                _ => {}
            }
        }
        assert!(decoded >= 9);
        assert_eq!(invalid, 0);
        assert_eq!(contiguous_decoded, decoded);
    }

    #[test]
    fn rtp_timestamp_wrap_at_u32_max_decodes_cleanly() {
        let mut pipe = TestPipeline::new(EncoderProfile::cbr(2_000, 30), Seed(2), 100);
        let wrap_pts_list = [1_431_654i64, 1_431_655, 1_431_656];

        for (i, pts) in wrap_pts_list.into_iter().enumerate() {
            let cap_at = SimTime::from_millis(i as u64 * 34);
            let mut video_frame = None;
            pipe.src.poll_each(cap_at, |frame, _| {
                if frame.is_video {
                    let mut wrapped = frame.clone();
                    wrapped.pts = pts;
                    wrapped.timebase_num = 1;
                    wrapped.timebase_den = 30;
                    video_frame = Some(wrapped);
                }
            });
            if let Some(wrapped) = video_frame {
                pipe.feed_frame(&wrapped, cap_at, cap_at.saturating_add_micros(10_000));
            }
        }

        let emitted = drain_telemetry(&mut pipe.decoder);
        let decoded = emitted
            .iter()
            .filter(|(_, kind)| matches!(kind, EventKind::FrameDecoded { .. }))
            .count();
        let invalid = emitted
            .iter()
            .filter(|(_, kind)| matches!(kind, EventKind::FrameBitstreamInvalid { .. }))
            .count();
        assert_eq!(decoded, 3);
        assert_eq!(invalid, 0);
    }

    #[test]
    fn corrupted_h264_and_missing_marker_increment_bitstream_invalid() {
        let mut decoder = Decoder::new("t".to_owned(), SimTime::ZERO, true);
        let mut sent = SentFrameWindow::new();
        decoder.on_connected(SimTime::ZERO);

        sent.push(
            9000,
            SentFrameMeta {
                pkts: 1,
                frame_idx: 0,
                is_keyframe: true,
                emitted_at: SimTime::ZERO,
            },
        );
        // Keyframe without SPS/PPS/IDR or marker.
        decoder.on_video_rtp_fields(
            SimTime::from_millis(10),
            9000,
            1,
            false,
            &[0x41, 0x00],
            &sent,
        );

        let emitted = drain_telemetry(&mut decoder);
        let invalid = emitted
            .iter()
            .filter(|(_, kind)| {
                matches!(kind, EventKind::FrameBitstreamInvalid { frame_idx: 0, .. })
            })
            .count();
        assert_eq!(
            invalid, 1,
            "expected frame_bitstream_invalid fact for frame 0"
        );
        assert!(
            emitted
                .iter()
                .all(|(_, kind)| !matches!(kind, EventKind::FrameDecoded { .. })),
            "expected no decoded frames from invalid bitstream"
        );
    }

    #[test]
    fn pause_resume_does_not_accrue_fake_freeze_or_corrupt_active_denominator() {
        let mut pipe = TestPipeline::new(
            EncoderProfile::cbr(1_500, 30).pli_cooldown(Duration::from_millis(200)),
            Seed(9),
            1,
        );
        let mut step_ms = 0u64;

        // Play for 200 ms.
        for _ in 0..6 {
            pipe.poll_and_deliver(SimTime::from_millis(step_ms), 5_000);
            step_ms += 34;
        }
        let played = drain_telemetry(&mut pipe.decoder);
        assert!(
            played
                .iter()
                .any(|(_, kind)| matches!(kind, EventKind::FrameDecoded { .. })),
            "expected frames decoded during playback"
        );

        // Pause for 2 full seconds: offered frames must stay inactive and no freeze accrues.
        pipe.decoder
            .set_video_active(false, SimTime::from_millis(step_ms));
        for _ in 0..60 {
            let now = SimTime::from_millis(step_ms);
            let decoder = &mut pipe.decoder;
            pipe.src.poll_each(now, |f, _| {
                if f.is_video {
                    decoder.on_expected_video(now, f.pts as u64, false, false);
                }
            });
            step_ms += 34;
        }
        let paused = drain_telemetry(&mut pipe.decoder);
        assert!(
            paused
                .iter()
                .all(|(_, kind)| !matches!(kind, EventKind::FrameExpected { active: true, .. })),
            "expected no active expected frames while paused"
        );
        assert!(
            paused
                .iter()
                .all(|(_, kind)| !matches!(kind, EventKind::FreezeEpisode { .. })),
            "expected no freeze episode accrued during pause"
        );

        // Resume with keyframe request.
        pipe.decoder
            .set_video_active(true, SimTime::from_millis(step_ms));
        pipe.src.request_pli(SimTime::from_millis(step_ms));
        pipe.poll_and_deliver(SimTime::from_millis(step_ms), 5_000);

        let resumed = drain_telemetry(&mut pipe.decoder);
        assert!(
            resumed
                .iter()
                .all(|(_, kind)| !matches!(kind, EventKind::FreezeEpisode { .. })),
            "expected no freeze episode after resume"
        );
    }

    #[test]
    fn unstripped_aud_nal_is_flagged_as_bitstream_invalid() {
        let mut decoder = Decoder::new("aud".to_owned(), SimTime::ZERO, true);
        let mut sent = SentFrameWindow::new();
        decoder.on_connected(SimTime::ZERO);

        sent.push(
            9000,
            SentFrameMeta {
                pkts: 1,
                frame_idx: 0,
                is_keyframe: false,
                emitted_at: SimTime::ZERO,
            },
        );
        decoder.on_video_rtp_fields(
            SimTime::from_millis(10),
            9000,
            1,
            true,
            &[0x09, 0xF0],
            &sent,
        );

        let emitted = drain_telemetry(&mut decoder);
        assert!(
            emitted
                .iter()
                .any(|(_, kind)| matches!(kind, EventKind::FrameBitstreamInvalid { .. })),
            "expected unstripped AUD NAL to be rejected"
        );
    }
}
