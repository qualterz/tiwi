//! Simulated WebRTC viewer peers and decoder validation.

pub mod decoder;
pub mod spec;
mod view;

pub use spec::{MediaState, ViewerSpec, ViewerStall};
pub use view::ViewerView;

use std::cell::RefCell;
use std::net::SocketAddr;
use std::time::Duration;

use str0m::change::{SdpAnswer, SdpPendingOffer};
use str0m::channel::ChannelId;
use str0m::media::{Direction, MediaKind, Mid, Pt};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, Input, Output, Rtc, RtcConfig};
use tiwi_daemon::direct::packetize::VideoCodec;

use crate::engine::crypto::viewer_cert;
use crate::engine::entities::host::SentFrameWindow;
use crate::engine::entities::net::{Net, ViewerId};
use crate::engine::event::SimEvent;
use crate::engine::time::SimTime;

use decoder::Decoder;

/// One simulated WebRTC viewer owning a real `str0m::Rtc` session and [`Decoder`].
pub struct Viewer {
    /// Logical viewer identifier (`"v0"`, `"healthy"`, `"recovery"`, etc.).
    pub id: String,
    /// Whether DTLS/ICE handshake is expected to complete.
    pub expect_connect: bool,
    /// Generational network handle in [`Net`].
    pub net_id: ViewerId,
    /// Client-side stall mode applied by the scenario.
    pub stall: ViewerStall,
    local_addr: SocketAddr,
    rtc: Rtc,
    next_timeout: SimTime,
    player_channel: ChannelId,
    player_channel_open: bool,
    pending_media: Option<MediaState>,
    video_mid: Option<Mid>,
    audio_mid: Option<Mid>,
    audio_pts: Vec<Pt>,
    decoder: Decoder,
}

impl Viewer {
    /// Creates a new viewer `str0m::Rtc` session with its SDP offer for `video_codec`.
    pub fn new(
        now: SimTime,
        id: String,
        expect_connect: bool,
        initial_media: MediaState,
        video_codec: VideoCodec,
        net_id: ViewerId,
        local_addr: SocketAddr,
    ) -> (Self, String, SdpPendingOffer) {
        let now_inst = now.to_instant();
        let mut rtc_cfg = RtcConfig::new()
            .set_rtp_mode(true)
            .set_stats_interval(Some(Duration::from_secs(1)))
            .set_dtls_cert(viewer_cert())
            // Determinism: str0m picks the soonest incoming-stream pause check with
            // `Streams::paused_at()`, a `find_map` over a process-randomly-seeded HashMap, so
            // which stream's `PauseCheck` timer wins depends on iteration order and forks the
            // wake schedule across runs. Pause detection is inert in DST (`StreamPaused` is
            // unhandled), so push the check far beyond any simulated window.
            .set_pause_threshold(Duration::from_secs(3600))
            .clear_codecs()
            .enable_opus(true, false);
        rtc_cfg = match video_codec {
            VideoCodec::H264 => rtc_cfg.enable_h264(true),
            VideoCodec::H265 => rtc_cfg.enable_h265(true),
            VideoCodec::Av1 => rtc_cfg.enable_av1(true),
        };
        let mut rtc = rtc_cfg.build(now_inst);
        rtc.add_local_candidate(
            Candidate::host(local_addr, "udp").expect("valid host candidate address"),
        );

        let mut change = rtc.sdp_api();
        let video_mid = change.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
        let audio_mid = change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
        let player_channel = change.add_channel("player".to_string());
        let (offer, pending) = change.apply().expect("valid viewer SDP offer");

        let decoder_id = id.clone();
        let viewer = Self {
            id,
            expect_connect,
            net_id,
            stall: ViewerStall::None,
            local_addr,
            rtc,
            next_timeout: now,
            player_channel,
            player_channel_open: false,
            pending_media: None,
            video_mid: Some(video_mid),
            audio_mid: Some(audio_mid),
            audio_pts: Vec::new(),
            decoder: Decoder::new_with_codec(decoder_id, now, initial_media.video, video_codec),
        };
        (viewer, offer.to_sdp_string(), pending)
    }

    /// Returns an immutable reference to the viewer's [`Decoder`].
    pub fn decoder(&self) -> &Decoder {
        &self.decoder
    }

    /// Returns a mutable reference to the viewer's [`Decoder`].
    pub fn decoder_mut(&mut self) -> &mut Decoder {
        &mut self.decoder
    }

    /// Appends the viewer's accumulated telemetry facts into `out`.
    pub(crate) fn drain_telemetry_into(&mut self, out: &mut Vec<SimEvent>) {
        self.decoder.drain_telemetry_into(out)
    }

    /// Returns whether the viewer's WebRTC handshake completed.
    pub fn is_connected(&self) -> bool {
        self.decoder.connected_at().is_some()
    }

    /// Returns whether the underlying `str0m::Rtc` session is still alive.
    pub fn is_alive(&self) -> bool {
        self.rtc.is_alive()
    }

    /// Completes the SDP offer/answer exchange with `answer_sdp`.
    pub fn accept_answer(
        &mut self,
        pending: SdpPendingOffer,
        answer_sdp: &str,
    ) -> Result<(), String> {
        let answer = SdpAnswer::from_sdp_string(answer_sdp).map_err(|e| e.to_string())?;
        self.rtc
            .sdp_api()
            .accept_answer(pending, answer)
            .map_err(|e| e.to_string())?;
        if let Some(mid) = self.audio_mid
            && let Some(med) = self.rtc.media(mid)
        {
            self.audio_pts = med.remote_pts().to_vec();
        }
        Ok(())
    }

    /// Feeds one inbound UDP datagram from `src` into `str0m`.
    pub fn handle_receive(&mut self, now: SimTime, src: SocketAddr, data: &[u8]) {
        if let Ok(recv) = Receive::new(Protocol::Udp, src, self.local_addr, data) {
            let _ = self
                .rtc
                .handle_input(Input::Receive(now.to_instant(), recv));
        }
    }

    /// Advances `str0m` timers, flushes the jitter buffer, and fires PLIs when needed.
    pub fn handle_timeout(&mut self, now: SimTime) {
        if now >= self.next_timeout && self.rtc.is_alive() {
            let _ = self.rtc.handle_input(Input::Timeout(now.to_instant()));
        }
        if let Some(kind) =
            self.decoder
                .step_timers(now, self.stall, self.is_connected(), self.rtc.is_alive())
            && let Some(mid) = self.video_mid
            && let Some(rx) = self.rtc.direct_api().stream_rx_by_mid(mid, None)
        {
            rx.request_keyframe(kind);
        }
    }

    /// Pumps all pending `str0m` outputs into `net` and the local [`Decoder`].
    pub fn drain(&mut self, now: SimTime, sent_frames: &SentFrameWindow, net: &RefCell<Net>) {
        loop {
            match self.rtc.poll_output() {
                Ok(Output::Timeout(inst)) => {
                    self.next_timeout = SimTime::from_instant(inst);
                    break;
                }
                Ok(Output::Transmit(tx)) => {
                    net.borrow_mut().send_from_viewer(self.net_id, &tx.contents);
                }
                Ok(Output::Event(ev)) => self.handle_event(now, ev, sent_frames),
                Err(_) => break,
            }
        }
    }

    /// Initiates clean shutdown of the viewer's `str0m::Rtc` session.
    pub fn close(&mut self) {
        let _ = self.rtc.close();
    }

    /// Finalizes any trailing freeze gap when the viewer departs.
    pub fn finalize_freeze(&mut self, end: SimTime) {
        self.decoder.finalize_freeze(end);
    }

    /// Switches media subscription state and notifies the relay over `"player"` DC.
    pub fn set_media(&mut self, now: SimTime, media: MediaState) {
        self.decoder.set_video_active(media.video, now);
        if self.player_channel_open {
            self.send_media(media);
        } else {
            self.pending_media = Some(media);
        }
    }

    /// Earliest virtual timestamp requiring timeout, jitter-buffer, or PLI attention.
    pub fn next_wakeup(&self) -> SimTime {
        self.decoder
            .next_wakeup()
            .map_or(self.next_timeout, |t| self.next_timeout.min(t))
    }

    fn handle_event(&mut self, now: SimTime, event: Event, sent_frames: &SentFrameWindow) {
        match event {
            Event::Connected => self.decoder.on_connected(now),
            Event::ChannelOpen(cid, _) if cid == self.player_channel => {
                self.player_channel_open = true;
                if let Some(media) = self.pending_media.take() {
                    self.send_media(media);
                }
            }
            Event::MediaAdded(m) => {
                if m.kind == MediaKind::Video {
                    self.video_mid = Some(m.mid);
                } else if m.kind == MediaKind::Audio
                    && let Some(med) = self.rtc.media(m.mid)
                {
                    self.audio_pts = med.remote_pts().to_vec();
                }
            }
            Event::PeerStats(stats) => {
                let rtt = stats.rtt.or_else(|| {
                    stats
                        .selected_candidate_pair
                        .and_then(|p| p.current_round_trip_time)
                });
                if let Some(dur) = rtt {
                    let us = u64::try_from(dur.as_micros()).unwrap_or(u64::MAX);
                    self.decoder.on_rtt_sample(now, us);
                }
            }
            Event::RtpPacket(pkt) => {
                if self.audio_pts.contains(&pkt.header.payload_type) {
                    self.decoder
                        .on_audio_rx(now, pkt.header.sequence_number, pkt.payload.len());
                } else {
                    self.decoder.on_video_rtp(now, &pkt, sent_frames);
                }
            }
            _ => {}
        }
    }

    fn send_media(&mut self, media: MediaState) {
        if let Some(mut ch) = self.rtc.channel(self.player_channel) {
            let msg = format!(r#"{{"video":{},"audio":{}}}"#, media.video, media.audio);
            let _ = ch.write(false, msg.as_bytes());
        }
    }
}
