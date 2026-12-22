use std::collections::VecDeque;

use tiwi_daemon::direct::packetize::VideoCodec;

use crate::engine::entities::host::SentFrameMeta;
use crate::engine::entities::host::SentFrameWindow;

const RX_SLOTS: usize = 256;
// Cover 50 Mbps keyframes up to 1.3x VBR (~6,900 RTP packets at ~1,180 B) plus back margin.
const SEQ_WORDS: usize = 128;
const SEQ_WINDOW_BITS: usize = SEQ_WORDS * 64;
const SEQ_BACK_MARGIN: u16 = 128;

#[derive(Debug)]
pub(super) struct RxReassembler {
    codec: VideoCodec,
    slots: Vec<RxFrameSlot>,
    free_slots: Vec<usize>,
    rx_order: VecDeque<usize>,
}

impl RxReassembler {
    pub(super) fn new(codec: VideoCodec) -> Self {
        Self {
            codec,
            slots: vec![RxFrameSlot::EMPTY; RX_SLOTS],
            free_slots: (0..RX_SLOTS).rev().collect(),
            rx_order: VecDeque::with_capacity(RX_SLOTS),
        }
    }

    pub(super) fn record_packet(
        &mut self,
        rtp_ts: u32,
        seq: u16,
        marker: bool,
        payload: &[u8],
        sent_frames: &SentFrameWindow,
    ) -> (Option<(SentFrameMeta, bool)>, u64) {
        let (slot_idx, dropped_incomplete) = self.find_or_alloc_slot(rtp_ts, seq);
        let slot = &mut self.slots[slot_idx];
        slot.record_packet(self.codec, seq, marker, payload);
        if slot.completed {
            return (None, dropped_incomplete);
        }
        let completed = sent_frames.get(rtp_ts).and_then(|meta| {
            if slot.unique_pkts >= meta.pkts {
                slot.completed = true;
                Some((
                    meta,
                    slot.is_valid_frame(self.codec, meta.pkts, meta.is_keyframe),
                ))
            } else if slot.nal_malformed
                && meta.pkts > SEQ_WINDOW_BITS - usize::from(SEQ_BACK_MARGIN)
            {
                // Frame exceeds the sequence bitmap so unique_pkts can never reach meta.pkts;
                // report invalid immediately instead of stalling until slot eviction.
                slot.completed = true;
                Some((meta, false))
            } else {
                None
            }
        });
        (completed, dropped_incomplete)
    }

    fn find_or_alloc_slot(&mut self, rtp_ts: u32, seq: u16) -> (usize, u64) {
        for &idx in self.rx_order.iter().rev() {
            if self.slots[idx].occupied && self.slots[idx].rtp_ts == rtp_ts {
                return (idx, 0);
            }
        }
        let mut dropped_incomplete = 0;
        let idx = if let Some(free) = self.free_slots.pop() {
            free
        } else {
            let evicted = self
                .rx_order
                .pop_front()
                .expect("rx_order non-empty at cap");
            if !self.slots[evicted].completed {
                dropped_incomplete = 1;
            }
            evicted
        };
        self.slots[idx].reset(rtp_ts, seq);
        self.rx_order.push_back(idx);
        (idx, dropped_incomplete)
    }
}

#[derive(Debug, Clone)]
struct RxFrameSlot {
    occupied: bool,
    completed: bool,
    rtp_ts: u32,
    base_seq: u16,
    min_offset: usize,
    max_offset: usize,
    marker_offset: Option<usize>,
    seqs: [u64; SEQ_WORDS],
    unique_pkts: usize,
    saw_vps: bool,
    saw_sps: bool,
    saw_pps: bool,
    saw_idr: bool,
    saw_av1_kf: bool,
    fua_starts: u16,
    fua_ends: u16,
    fua_first_start: Option<usize>,
    fua_last_end: Option<usize>,
    nal_malformed: bool,
}

impl RxFrameSlot {
    const EMPTY: Self = Self {
        occupied: false,
        completed: false,
        rtp_ts: 0,
        base_seq: 0,
        min_offset: usize::MAX,
        max_offset: 0,
        marker_offset: None,
        seqs: [0; SEQ_WORDS],
        unique_pkts: 0,
        saw_vps: false,
        saw_sps: false,
        saw_pps: false,
        saw_idr: false,
        saw_av1_kf: false,
        fua_starts: 0,
        fua_ends: 0,
        fua_first_start: None,
        fua_last_end: None,
        nal_malformed: false,
    };

    fn reset(&mut self, rtp_ts: u32, first_seq: u16) {
        self.occupied = true;
        self.completed = false;
        self.rtp_ts = rtp_ts;
        self.base_seq = first_seq.wrapping_sub(SEQ_BACK_MARGIN);
        self.min_offset = usize::MAX;
        self.max_offset = 0;
        self.marker_offset = None;
        self.seqs.fill(0);
        self.unique_pkts = 0;
        self.saw_vps = false;
        self.saw_sps = false;
        self.saw_pps = false;
        self.saw_idr = false;
        self.saw_av1_kf = false;
        self.fua_starts = 0;
        self.fua_ends = 0;
        self.fua_first_start = None;
        self.fua_last_end = None;
        self.nal_malformed = false;
    }

    fn record_packet(&mut self, codec: VideoCodec, seq: u16, marker: bool, payload: &[u8]) {
        let offset = seq.wrapping_sub(self.base_seq) as usize;
        if offset >= SEQ_WINDOW_BITS {
            self.nal_malformed = true;
            return;
        }
        let word = offset >> 6;
        let bit = 1u64 << (offset & 63);
        if (self.seqs[word] & bit) != 0 {
            return;
        }
        self.seqs[word] |= bit;
        self.unique_pkts += 1;
        self.min_offset = self.min_offset.min(offset);
        self.max_offset = self.max_offset.max(offset);
        if marker {
            if self.marker_offset.is_some() {
                self.nal_malformed = true;
            } else {
                self.marker_offset = Some(offset);
            }
        }
        match codec {
            VideoCodec::H264 => self.inspect_h264_nal(offset, payload),
            VideoCodec::H265 => self.inspect_h265_nal(offset, payload),
            VideoCodec::Av1 => self.inspect_av1_obu(payload),
        }
    }

    fn inspect_h264_nal(&mut self, offset: usize, payload: &[u8]) {
        if payload.is_empty() {
            self.nal_malformed = true;
            return;
        }
        let nal_type = payload[0] & 0x1F;
        match nal_type {
            0 | 9 | 29..=31 => self.nal_malformed = true,
            5 => self.saw_idr = true,
            7 => self.saw_sps = true,
            8 => self.saw_pps = true,
            24 => self.validate_stap_a(payload),
            28 => {
                if payload.len() < 2 {
                    self.nal_malformed = true;
                    return;
                }
                let fu = payload[1];
                let start = (fu & 0x80) != 0;
                let end = (fu & 0x40) != 0;
                let inner_type = fu & 0x1F;
                if (start && end) || inner_type == 0 {
                    self.nal_malformed = true;
                    return;
                }
                self.record_fu_bounds(offset, start, end);
                if inner_type == 5 {
                    self.saw_idr = true;
                }
            }
            _ => {}
        }
    }

    fn validate_stap_a(&mut self, payload: &[u8]) {
        let mut pos = 1;
        let mut count = 0usize;
        while pos + 2 <= payload.len() {
            let len = u16::from_be_bytes([payload[pos], payload[pos + 1]]) as usize;
            pos += 2;
            if len == 0 || pos + len > payload.len() {
                self.nal_malformed = true;
                return;
            }
            match payload[pos] & 0x1F {
                5 => self.saw_idr = true,
                7 => self.saw_sps = true,
                8 => self.saw_pps = true,
                0 | 9 => self.nal_malformed = true,
                _ => {}
            }
            pos += len;
            count += 1;
        }
        if count == 0 || pos != payload.len() {
            self.nal_malformed = true;
        }
    }

    fn inspect_h265_nal(&mut self, offset: usize, payload: &[u8]) {
        if payload.len() < 2 {
            self.nal_malformed = true;
            return;
        }
        let nal_type = (payload[0] >> 1) & 0x3F;
        match nal_type {
            16..=21 => self.saw_idr = true,
            32 => self.saw_vps = true,
            33 => self.saw_sps = true,
            34 => self.saw_pps = true,
            35 | 50..=63 => self.nal_malformed = true,
            49 => {
                if payload.len() < 3 {
                    self.nal_malformed = true;
                    return;
                }
                let fu = payload[2];
                let start = (fu & 0x80) != 0;
                let end = (fu & 0x40) != 0;
                let inner_type = fu & 0x3F;
                if start && end {
                    self.nal_malformed = true;
                    return;
                }
                self.record_fu_bounds(offset, start, end);
                if (16..=21).contains(&inner_type) {
                    self.saw_idr = true;
                }
            }
            _ => {}
        }
    }

    fn inspect_av1_obu(&mut self, payload: &[u8]) {
        if payload.len() < 2 {
            self.nal_malformed = true;
            return;
        }
        let agg = payload[0];
        let z = (agg & 0x80) != 0;
        let n = (agg & 0x08) != 0;
        if !z && n {
            self.saw_av1_kf = true;
        }
    }

    fn record_fu_bounds(&mut self, offset: usize, start: bool, end: bool) {
        if start {
            self.fua_starts += 1;
            self.fua_first_start = Some(self.fua_first_start.map_or(offset, |m| m.min(offset)));
        }
        if end {
            self.fua_ends += 1;
            self.fua_last_end = Some(self.fua_last_end.map_or(offset, |m| m.max(offset)));
        }
    }

    fn is_valid_frame(&self, codec: VideoCodec, expected_pkts: usize, is_keyframe: bool) -> bool {
        if self.nal_malformed
            || self.unique_pkts != expected_pkts
            || self.max_offset.saturating_sub(self.min_offset) + 1 != expected_pkts
            || self.marker_offset != Some(self.max_offset)
            || self.fua_starts != self.fua_ends
        {
            return false;
        }
        if let (Some(s), Some(e)) = (self.fua_first_start, self.fua_last_end)
            && s >= e
        {
            return false;
        }
        if !is_keyframe {
            return true;
        }
        match codec {
            VideoCodec::H264 => self.saw_sps && self.saw_pps && self.saw_idr,
            VideoCodec::H265 => self.saw_vps && self.saw_sps && self.saw_pps && self.saw_idr,
            VideoCodec::Av1 => self.saw_av1_kf,
        }
    }
}

#[cfg(test)]
mod tests {
    use tiwi_daemon::direct::packetize::VideoCodec;

    use crate::engine::entities::host::{SentFrameMeta, SentFrameWindow};
    use crate::engine::time::SimTime;

    use super::{RxReassembler, SEQ_BACK_MARGIN, SEQ_WINDOW_BITS};

    fn feed_h264_keyframe(
        rx: &mut RxReassembler,
        sent: &mut SentFrameWindow,
        rtp_ts: u32,
        pkts: usize,
    ) -> Option<(SentFrameMeta, bool)> {
        sent.push(
            rtp_ts,
            SentFrameMeta {
                pkts,
                frame_idx: 1,
                is_keyframe: true,
                emitted_at: SimTime::ZERO,
            },
        );
        let sps = [0x67, 0x42, 0x00, 0x1e];
        let pps = [0x68, 0xce, 0x06, 0xe2];
        let idr = [0x65, 0x88, 0x84];
        for i in 0..pkts {
            let payload: &[u8] = match i {
                0 => &sps,
                1 => &pps,
                _ => &idr,
            };
            let marker = i + 1 == pkts;
            let (done, _) = rx.record_packet(rtp_ts, i as u16, marker, payload, sent);
            if done.is_some() {
                return done;
            }
        }
        None
    }

    #[test]
    fn reassembles_large_keyframe_beyond_old_1920_pkt_cap() {
        let mut rx = RxReassembler::new(VideoCodec::H264);
        let mut sent = SentFrameWindow::new();
        let pkts = 2_500;
        let (meta, valid) =
            feed_h264_keyframe(&mut rx, &mut sent, 90_000, pkts).expect("frame completes");
        assert_eq!(meta.pkts, pkts);
        assert!(valid);
    }

    #[test]
    fn reports_invalid_immediately_when_frame_exceeds_seq_window() {
        let mut rx = RxReassembler::new(VideoCodec::H264);
        let mut sent = SentFrameWindow::new();
        let pkts = SEQ_WINDOW_BITS - usize::from(SEQ_BACK_MARGIN) + 1;
        let (meta, valid) =
            feed_h264_keyframe(&mut rx, &mut sent, 90_000, pkts).expect("overflow fails loudly");
        assert_eq!(meta.pkts, pkts);
        assert!(!valid);
    }
}
