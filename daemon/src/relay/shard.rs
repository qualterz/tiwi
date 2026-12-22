use std::collections::{BTreeMap, HashMap};
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self as std_mpsc, RecvTimeoutError, TryRecvError};
use std::time::{Duration, Instant};

use str0m::change::SdpOffer;
use str0m::channel::ChannelId;
use str0m::config::DtlsCert;
use str0m::format::{Codec, FormatParams};
use str0m::media::{Frequency, MediaKind, Mid, Pt};
use str0m::net::{Protocol, Receive};
use str0m::rtp::{RtpWrite, SeqNo};
use str0m::{Event, IceConnectionState, Input, Output, Rtc, RtcConfig};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, trace, warn};

use super::metrics::{ShardCounters, is_viewer_congested};
use super::net::{BoundCandidates, from_socket_addr, refresh_srflx_on_idle, to_socket_addr};
use super::pacer::ShardPacer;
use super::sdp::{answer_has_active_video, negotiated_param, register_offer_av1_formats};
use super::{
    MAX_UDP_BATCH, RTX_CACHE_AGE, RTX_CACHE_PACKETS, RTX_RATIO_CAP, SharedRtp, UdpTransport,
};
use crate::chat::{CHAT_CHANNEL_LABEL, ChatEvent};

const PLAYER_CHANNEL_LABEL: &str = "player";
const VIEWER_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(20);
const STUN_REFRESH_AGE: Duration = Duration::from_secs(20);
const MAX_SHARD_BATCH: usize = 64;
const SHARD_UDP_POLL_CAP: Duration = Duration::from_millis(2);
/// Unacknowledged video RTP packet gap at which we stop blasting P-frames so a viewer's
/// RFC 3711 SRTP rollover counter (ROC) cannot desync past the 32,768 half-window during
/// a blackout or prolonged downlink stall.
const VIDEO_ROC_GUARD_GAP: u64 = 20_000;
/// Upper gap bound below 32,768 where full-keyframe probes stop and single-packet probes take over.
const VIDEO_ROC_KEYFRAME_PROBE_CAP: u64 = 28_000;
/// Hard ceiling strictly below 32,768 (`2^15`) so SRTP ROC inference stays unambiguous.
const VIDEO_ROC_HARD_CAP: u64 = 32_000;
/// Minimum spacing between full-keyframe probes while ROC-guarded.
const VIDEO_ROC_PROBE_INTERVAL: Duration = Duration::from_secs(2);
/// Fallback spacing for a single-packet probe when no keyframe arrives (e.g. long GOP).
const VIDEO_ROC_FALLBACK_PROBE_INTERVAL: Duration = Duration::from_secs(3);

/// Idle wake floor for shard deadlines: keeps the shard polling at least every 50 ms even
/// when no session or pacer deadline is pending.
#[doc(hidden)]
pub const SHARD_DEADLINE_FLOOR: Duration = Duration::from_millis(50);

#[doc(hidden)]
pub struct ViewerSession {
    pub(crate) id: String,
    pub rtc: Rtc,
    pub(crate) next_timeout: Instant,
    pub(crate) created_at: Instant,
    pub connected: bool,
    pub remote_addr: Option<SocketAddr>,
    pub(crate) video_mid: Option<Mid>,
    pub(crate) audio_mid: Option<Mid>,
    pub(crate) video_pt: Option<Pt>,
    pub(crate) audio_pt: Option<Pt>,
    pub(crate) video_seq: u64,
    pub(crate) video_acked_seq: u64,
    pub(crate) audio_seq: u64,
    roc_probe_ts: Option<u32>,
    roc_probe_last_at: Option<Instant>,
    pub(crate) rtx_configured: bool,
    pub last_rtt: Option<Duration>,
    pub min_rtt: Option<Duration>,
    pub last_loss: Option<f32>,
    pub(crate) rtx_enabled: bool,
    /// Symmetric NAT rebind latch: `(original_str0m_dest, current_nat_source)` once connected.
    latched_addr: Option<(SocketAddr, SocketAddr)>,
    pub video_active: bool,
    pub audio_active: bool,
    pub awaiting_keyframe: bool,
    pub sync_audio_with_keyframe: bool,
    pub(crate) pending_resume_notify: bool,
    pub(crate) chat_channel: Option<ChannelId>,
    pub(crate) player_channel: Option<ChannelId>,
    pub(crate) player_stats_sent: bool,
    pub(crate) chat_tx: Option<mpsc::Sender<ChatEvent>>,
    /// Hole-punching diagnostics: `a=candidate` lines in the viewer's offer.
    pub(crate) offered_candidates: usize,
    /// Hole-punching diagnostics: UDP datagrams dispatched to this viewer.
    pub(crate) rx_packets: u32,
    /// Hole-punching diagnostics: last ICE connection state reported by str0m.
    pub(crate) ice_state: IceConnectionState,
}

impl ViewerSession {
    #[doc(hidden)]
    pub fn forwards_audio(&self) -> bool {
        self.audio_active
            && !(self.sync_audio_with_keyframe
                && self.awaiting_keyframe
                && self.video_mid.is_some())
    }
}

pub(crate) enum ShardMsg {
    Rtp(Arc<SharedRtp>),
    AddViewer {
        viewer_id: String,
        sdp: String,
        video: bool,
        audio: bool,
        video_spec: Option<(Codec, FormatParams)>,
        reply: oneshot::Sender<Result<String, String>>,
    },
    SetCongested(bool),
    StreamStarted(Option<Instant>),
    ViewerCount(usize),
    ChatBroadcast(Arc<str>),
    ChatSend {
        viewer_id: String,
        payload: Arc<str>,
    },
    ClearViewers,
    Shutdown,
}

// ============================================================================
// Dedicated OS-thread egress shard with its own UDP socket (zero Tokio overhead)
// ============================================================================

pub(crate) struct EgressShard {
    pub(crate) shard_id: usize,
    pub(crate) socket: std::net::UdpSocket,
    pub(crate) bound: BoundCandidates,
    pub(crate) counters: Arc<ShardCounters>,
    pub(crate) pli_tx: mpsc::Sender<()>,
    pub(crate) dtls_cert: Option<DtlsCert>,
    pub(crate) chat_tx: mpsc::Sender<ChatEvent>,
    pub(crate) viewers: BTreeMap<String, ViewerSession>,
    pub(crate) addr_to_viewer: HashMap<SocketAddr, String>,
    pub(crate) pacer: ShardPacer,
    pub(crate) udp_buf: Vec<u8>,
    pub(crate) congested: bool,
    pub(crate) stream_started_at: Option<Instant>,
    pub(crate) total_viewers: usize,
}

impl EgressShard {
    pub(crate) fn run(mut self, rx: std_mpsc::Receiver<ShardMsg>) {
        loop {
            let first = if self.viewers.is_empty() {
                // 0% CPU when idle: block until a viewer or control message arrives.
                match rx.recv() {
                    Ok(msg) => Some(msg),
                    Err(_) => break,
                }
            } else {
                let now = Instant::now();
                let deadline = compute_shard_deadline(now, &self.viewers, &self.pacer);
                let wait = deadline
                    .saturating_duration_since(now)
                    .min(SHARD_UDP_POLL_CAP);

                match rx.recv_timeout(wait) {
                    Ok(msg) => Some(msg),
                    Err(RecvTimeoutError::Timeout) => None,
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            };

            if let Some(msg) = first {
                if !self.handle_msg(msg) {
                    break;
                }
                for _ in 1..MAX_SHARD_BATCH {
                    match rx.try_recv() {
                        Ok(m) => {
                            if !self.handle_msg(m) {
                                return;
                            }
                        }
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => return,
                    }
                }
            }

            if self.viewers.is_empty() {
                continue;
            }

            // Drain incoming viewer STUN/DTLS/RTCP/NACK packets directly on this shard's socket.
            drain_shard_udp(
                Instant::now(),
                &self.socket,
                &mut self.udp_buf,
                &self.bound,
                &mut self.viewers,
                &mut self.addr_to_viewer,
                &mut self.pacer,
                &self.counters,
                &self.pli_tx,
            );

            // Drive due viewer timeouts and reap closed/timed-out sessions on every pass so
            // continuous RTP traffic can never starve timeouts or leak closed sessions.
            tick_and_reap_viewers(
                Instant::now(),
                &mut self.viewers,
                &mut self.addr_to_viewer,
                &mut self.pacer,
                &self.socket,
                self.bound.is_dual_stack,
                &self.counters,
                &self.pli_tx,
            );

            // Push initial viewer count + stream uptime once a viewer's player channel opens.
            let now = Instant::now();
            let mut initial_payload: Option<String> = None;
            for v in self.viewers.values_mut() {
                if v.player_channel.is_some()
                    && !v.player_stats_sent
                    && v.connected
                    && v.rtc.is_alive()
                {
                    let payload = initial_payload.get_or_insert_with(|| {
                        format_player_stats(self.total_viewers.max(1), self.stream_started_at, now)
                    });
                    send_viewer_channel(
                        now,
                        v,
                        v.player_channel,
                        payload,
                        &mut self.pacer,
                        &self.socket,
                        self.bound.is_dual_stack,
                        &self.counters,
                    );
                    v.player_stats_sent = true;
                }
            }
        }
    }

    fn handle_msg(&mut self, msg: ShardMsg) -> bool {
        match msg {
            ShardMsg::Rtp(pkt) => {
                fanout_rtp_shard(
                    Instant::now(),
                    &pkt,
                    &mut self.viewers,
                    &mut self.pacer,
                    self.congested,
                    &self.socket,
                    self.bound.is_dual_stack,
                    &self.counters,
                    &self.pli_tx,
                );
                true
            }
            ShardMsg::AddViewer {
                viewer_id,
                sdp,
                video,
                audio,
                video_spec,
                reply,
            } => {
                // An idle shard sees no traffic, so its NAT pinhole may have expired (or startup STUN
                // may have failed); re-probe STUN before advertising the cached srflx candidate.
                if self.viewers.is_empty()
                    && self.bound.stun_target.is_some()
                    && self
                        .bound
                        .last_stun_refresh
                        .is_none_or(|t| t.elapsed() >= STUN_REFRESH_AGE)
                {
                    refresh_srflx_on_idle(
                        &self.socket,
                        &mut self.bound,
                        Duration::from_millis(800),
                    );
                }
                let res = build_viewer_session(
                    Instant::now(),
                    viewer_id.clone(),
                    sdp,
                    video_spec,
                    &self.bound,
                    self.dtls_cert.as_ref(),
                    &mut self.pacer,
                    &self.socket,
                    &self.counters,
                );
                match res {
                    Ok((mut viewer, answer_sdp)) => {
                        viewer.video_active = video;
                        viewer.audio_active = audio;
                        viewer.awaiting_keyframe = video;
                        viewer.sync_audio_with_keyframe = video && audio;
                        viewer.chat_tx = Some(self.chat_tx.clone());
                        insert_viewer_session(
                            viewer_id.clone(),
                            viewer,
                            &mut self.viewers,
                            &mut self.addr_to_viewer,
                            &mut self.pacer,
                            &self.socket,
                            self.bound.is_dual_stack,
                            &self.counters,
                        );
                        debug!(
                            viewer = %viewer_id,
                            shard = self.shard_id,
                            shard_viewers = self.viewers.len(),
                            "Viewer offer accepted"
                        );
                        let _ = reply.send(Ok(answer_sdp));
                    }
                    Err(e) => {
                        self.counters.viewers.fetch_sub(1, Ordering::Relaxed);
                        let _ = reply.send(Err(e));
                    }
                }
                true
            }
            ShardMsg::SetCongested(new_congested) => {
                self.congested = new_congested;
                self.pacer.set_congested(new_congested);
                true
            }
            ShardMsg::StreamStarted(started_at) => {
                self.stream_started_at = started_at;
                if started_at.is_none() {
                    self.total_viewers = 0;
                }
                true
            }
            ShardMsg::ViewerCount(count) => {
                self.total_viewers = count;
                let now = Instant::now();
                let payload = format_player_stats(count, self.stream_started_at, now);
                for v in self.viewers.values_mut() {
                    if v.player_channel.is_some() {
                        send_viewer_channel(
                            now,
                            v,
                            v.player_channel,
                            &payload,
                            &mut self.pacer,
                            &self.socket,
                            self.bound.is_dual_stack,
                            &self.counters,
                        );
                        v.player_stats_sent = true;
                    }
                }
                true
            }
            ShardMsg::ChatBroadcast(payload) => {
                let now = Instant::now();
                for v in self.viewers.values_mut() {
                    send_viewer_channel(
                        now,
                        v,
                        v.chat_channel,
                        &payload,
                        &mut self.pacer,
                        &self.socket,
                        self.bound.is_dual_stack,
                        &self.counters,
                    );
                }
                true
            }
            ShardMsg::ChatSend { viewer_id, payload } => {
                if let Some(v) = self.viewers.get_mut(&viewer_id) {
                    send_viewer_channel(
                        Instant::now(),
                        v,
                        v.chat_channel,
                        &payload,
                        &mut self.pacer,
                        &self.socket,
                        self.bound.is_dual_stack,
                        &self.counters,
                    );
                }
                true
            }
            ShardMsg::ClearViewers => {
                clear_shard_viewers(
                    &mut self.viewers,
                    &mut self.addr_to_viewer,
                    &mut self.pacer,
                    &self.socket,
                    self.bound.is_dual_stack,
                    &self.counters,
                );
                self.congested = false;
                true
            }
            ShardMsg::Shutdown => {
                for (_, mut v) in std::mem::take(&mut self.viewers) {
                    close_viewer(&mut v, &self.socket, self.bound.is_dual_stack);
                }
                self.addr_to_viewer.clear();
                self.counters.reset();
                false
            }
        }
    }
}

#[inline]
pub(crate) fn local_dest_for(source: SocketAddr, bound: &BoundCandidates) -> SocketAddr {
    if source.is_ipv6() {
        bound.v6_host_addr.unwrap_or(bound.host_addr)
    } else if source.ip().is_loopback() {
        bound.loopback_addr
    } else {
        bound.host_addr
    }
}

/// Drives due viewer timeouts and reaps closed/timed-out sessions on every pass so
/// continuous RTP traffic can never starve timeouts or leak closed sessions.
///
/// Returns the earliest deadline among the sessions surviving the pass (None when no
/// session survives), so callers that already walked the sessions can reuse it instead
/// of rescanning. The pacer and idle-floor terms of [`compute_shard_deadline`] are not
/// included: read those after any congestion update, since they depend on it.
#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn tick_and_reap_viewers<S: UdpTransport>(
    now: Instant,
    viewers: &mut BTreeMap<String, ViewerSession>,
    addr_to_viewer: &mut HashMap<SocketAddr, String>,
    pacer: &mut ShardPacer,
    socket: &S,
    is_dual_stack: bool,
    counters: &ShardCounters,
    pli_tx: &mpsc::Sender<()>,
) -> Option<Instant> {
    let mut dead_viewers: Vec<(String, bool)> = Vec::new();
    let mut want_pli = false;
    let mut stats_dirty = false;
    let mut session_deadline: Option<Instant> = None;

    pacer.flush(now, socket, is_dual_stack, counters);

    for (id, v) in viewers.iter_mut() {
        if v.rtc.is_alive() && now >= v.next_timeout {
            if let Err(e) = v.rtc.handle_input(Input::Timeout(now)) {
                debug!(viewer = %id, err = %e, "Viewer timeout error");
            }
            let (pli, dirty) = drain_viewer(now, v, pacer, socket, is_dual_stack, counters);
            want_pli |= pli;
            stats_dirty |= dirty;
        }

        if !v.rtc.is_alive() {
            dead_viewers.push((id.clone(), v.connected));
        } else if !v.connected && now.duration_since(v.created_at) >= VIEWER_HANDSHAKE_TIMEOUT {
            dead_viewers.push((id.clone(), false));
        } else {
            // Survivors contribute to the deadline: their next timeout, plus the handshake
            // grace deadline while unconnected, matching compute_shard_deadline's terms.
            let mut due = v.next_timeout;
            if !v.connected {
                due = due.min(v.created_at + VIEWER_HANDSHAKE_TIMEOUT);
            }
            session_deadline = Some(session_deadline.map_or(due, |cur: Instant| cur.min(due)));
        }
    }

    if !dead_viewers.is_empty() {
        let removed = dead_viewers.len();
        for (id, was_connected) in dead_viewers {
            if let Some(mut v) = viewers.remove(&id) {
                if !was_connected {
                    let hint = if v.rx_packets == 0 {
                        "no UDP from viewer reached this shard: path blocked, or viewer sent no checks"
                    } else {
                        "UDP received but ICE/DTLS never completed"
                    };
                    warn!(
                        viewer = %id,
                        offered_candidates = v.offered_candidates,
                        rx_packets = v.rx_packets,
                        remote = ?v.remote_addr,
                        ice = ?v.ice_state,
                        age_ms = now.duration_since(v.created_at).as_millis() as u64,
                        hint,
                        "Viewer handshake failed"
                    );
                }
                if let Some(addr) = v.remote_addr {
                    remove_addr_mapping(addr_to_viewer, addr, &id);
                    pacer.drop_dest(addr);
                }
                if let Some((orig, latched)) = v.latched_addr {
                    pacer.drop_dest(orig);
                    pacer.drop_dest(latched);
                }
                if v.rtc.is_alive() {
                    close_viewer(&mut v, socket, is_dual_stack);
                }
                if let Some(tx) = &v.chat_tx {
                    let _ = tx.try_send(ChatEvent::Closed {
                        viewer_id: id.clone(),
                    });
                }
            }
            if was_connected {
                info!(viewer = %id, "Viewer disconnected");
            }
        }
        counters.viewers.fetch_sub(removed, Ordering::Relaxed);
        sync_shard_stats(viewers, pacer, counters);
    } else if stats_dirty {
        sync_shard_stats(viewers, pacer, counters);
    }

    if want_pli {
        let _ = pli_tx.try_send(());
    }

    session_deadline
}

fn remove_addr_mapping(
    addr_to_viewer: &mut HashMap<SocketAddr, String>,
    addr: SocketAddr,
    viewer_id: &str,
) {
    if addr_to_viewer
        .get(&addr)
        .is_some_and(|mapped| mapped == viewer_id)
    {
        addr_to_viewer.remove(&addr);
    }
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn drain_shard_udp<S: UdpTransport>(
    now: Instant,
    socket: &S,
    udp_buf: &mut [u8],
    bound: &BoundCandidates,
    viewers: &mut BTreeMap<String, ViewerSession>,
    addr_to_viewer: &mut HashMap<SocketAddr, String>,
    pacer: &mut ShardPacer,
    counters: &ShardCounters,
    pli_tx: &mpsc::Sender<()>,
) {
    let mut want_pli = false;
    let mut stats_dirty = false;

    for _ in 0..MAX_UDP_BATCH {
        let (n, raw_source) = match socket.recv_from(udp_buf) {
            Ok(pair) => pair,
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(e) => {
                counters.record_udp_drop();
                trace!(err = %e, "Shard UDP recv_from error");
                break;
            }
        };

        let source = from_socket_addr(raw_source);
        let dest = local_dest_for(source, bound);
        let receive = match Receive::new(Protocol::Udp, source, dest, &udp_buf[..n]) {
            Ok(r) => r,
            Err(e) => {
                debug!(
                    %source,
                    %dest,
                    len = n,
                    first_bytes = ?&udp_buf[..n.min(24)],
                    err = %e,
                    "UDP packet rejected by str0m parser"
                );
                continue;
            }
        };
        let input = Input::Receive(now, receive);

        // Fast O(1) dispatch for known viewer SocketAddrs (including symmetric translation for
        // NAT-rebound viewers whose str0m ICE pair still references the original remote address).
        if let Some(vid) = addr_to_viewer.get(&source)
            && let Some(v) = viewers.get_mut(vid)
        {
            if v.rtc.accepts(&input) {
                v.rx_packets = v.rx_packets.saturating_add(1);
                if let Err(e) = v.rtc.handle_input(input) {
                    debug!(viewer = %vid, err = %e, "Viewer handle_input error");
                }
                let (pli, dirty) =
                    drain_viewer(now, v, pacer, socket, bound.is_dual_stack, counters);
                want_pli |= pli;
                stats_dirty |= dirty;
                continue;
            }
            if let Some((orig, latched)) = v.latched_addr
                && latched == source
                && let Ok(r) = Receive::new(Protocol::Udp, orig, dest, &udp_buf[..n])
            {
                let latched_input = Input::Receive(now, r);
                if v.rtc.accepts(&latched_input) {
                    if let Err(e) = v.rtc.handle_input(latched_input) {
                        debug!(viewer = %vid, err = %e, "Viewer handle_input error");
                    }
                    let (pli, dirty) =
                        drain_viewer(now, v, pacer, socket, bound.is_dual_stack, counters);
                    want_pli |= pli;
                    stats_dirty |= dirty;
                    continue;
                }
            }
        }

        // Initial STUN/ICE binding or NAT rebind: scan this shard's viewers and cache the mapping.
        let target_id = viewers
            .iter()
            .find(|(_, v)| v.rtc.accepts(&input))
            .map(|(id, _)| id.clone());
        if target_id.is_none() {
            debug!(
                %source,
                %dest,
                len = n,
                stun = n > 0 && udp_buf[0] < 2,
                "UDP packet matched no viewer"
            );
        }
        if let Some(vid) = target_id
            && let Some(v) = viewers.get_mut(&vid)
        {
            if v.rx_packets == 0 {
                debug!(viewer = %vid, %source, %dest, len = n, "First UDP packet from viewer");
            }
            v.rx_packets = v.rx_packets.saturating_add(1);
            if let Some(old) = v.remote_addr.replace(source) {
                remove_addr_mapping(addr_to_viewer, old, &vid);
                if v.connected && old != source {
                    let orig = v.latched_addr.map(|(o, _)| o).unwrap_or(old);
                    v.latched_addr = Some((orig, source));
                    pacer.drop_dest(old);
                    want_pli = true;
                    debug!(viewer = %vid, old = %old, new = %source, "Viewer NAT rebind latched");
                }
            }
            addr_to_viewer.insert(source, vid.clone());
            if let Err(e) = v.rtc.handle_input(input) {
                debug!(viewer = %vid, err = %e, "Viewer handle_input error");
            }
            let (pli, dirty) = drain_viewer(now, v, pacer, socket, bound.is_dual_stack, counters);
            want_pli |= pli;
            stats_dirty |= dirty;
        }
    }

    if stats_dirty {
        sync_shard_stats(viewers, pacer, counters);
    }
    if want_pli {
        let _ = pli_tx.try_send(());
    }
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn build_viewer_session<S: UdpTransport>(
    now: Instant,
    viewer_id: String,
    sdp: String,
    video_spec: Option<(Codec, FormatParams)>,
    bound: &BoundCandidates,
    dtls_cert: Option<&DtlsCert>,
    pacer: &mut ShardPacer,
    socket: &S,
    counters: &ShardCounters,
) -> Result<(ViewerSession, String), String> {
    let offer = SdpOffer::from_sdp_string(&sdp).map_err(|e| format!("Invalid viewer SDP: {e}"))?;

    // Counted from the raw SDP so candidates str0m cannot parse (e.g. mDNS `.local`) still show up.
    let offered_candidates = sdp
        .lines()
        .filter(|l| l.starts_with("a=candidate:"))
        .count();
    for line in sdp.lines().filter(|l| {
        l.starts_with("a=candidate:")
            || l.starts_with("a=ice-ufrag:")
            || l.starts_with("a=end-of-candidates")
    }) {
        debug!(viewer = %viewer_id, "Offer {}", line.trim());
    }

    let mut rtc_cfg = RtcConfig::new()
        .set_rtp_mode(true)
        .set_stats_interval(Some(Duration::from_secs(1)));

    // Determinism (DST only): str0m picks the soonest incoming-stream pause check with
    // `Streams::paused_at()`, a `find_map` over a process-randomly-seeded HashMap, so which
    // stream's `PauseCheck` timer wins depends on iteration order and forks the wake schedule
    // across runs. The relay does not act on `StreamPaused`, so push the check far beyond any
    // simulated window. Production keeps the 1.5 s default.
    if cfg!(feature = "dst") {
        rtc_cfg = rtc_cfg.set_pause_threshold(Duration::from_secs(3600));
    }

    if let Some(cert) = dtls_cert {
        rtc_cfg = rtc_cfg.set_dtls_cert(cert.clone());
    }

    if let Some((codec, format)) = video_spec {
        rtc_cfg = rtc_cfg.clear_codecs().enable_opus(true, false);
        rtc_cfg = match codec {
            Codec::Av1 => {
                rtc_cfg = rtc_cfg.enable_av1(true);
                register_offer_av1_formats(rtc_cfg.codec_config(), &sdp);
                rtc_cfg
            }
            Codec::H264 => {
                if format != FormatParams::default() {
                    rtc_cfg.codec_config().add_config(
                        Pt::new_with_value(108),
                        Some(Pt::new_with_value(109)),
                        Codec::H264,
                        Frequency::NINETY_KHZ,
                        None,
                        format,
                    );
                    rtc_cfg
                } else {
                    rtc_cfg.enable_h264(true)
                }
            }
            Codec::H265 => rtc_cfg.enable_h265(true),
            Codec::Vp8 => rtc_cfg.enable_vp8(true),
            Codec::Vp9 => rtc_cfg.enable_vp9(true),
            _ => {
                rtc_cfg = rtc_cfg
                    .enable_av1(true)
                    .enable_h264(true)
                    .enable_h265(true)
                    .enable_vp8(true)
                    .enable_vp9(true);
                register_offer_av1_formats(rtc_cfg.codec_config(), &sdp);
                rtc_cfg
            }
        };
    } else {
        register_offer_av1_formats(rtc_cfg.codec_config(), &sdp);
    }

    let mut rtc = rtc_cfg.build(now);
    for c in &bound.candidates {
        rtc.add_local_candidate(c.clone());
    }

    let answer = rtc
        .sdp_api()
        .accept_offer(offer)
        .map_err(|e| format!("Failed to accept viewer offer: {e}"))?;
    let answer_sdp = answer.to_sdp_string();
    for line in answer_sdp.lines().filter(|l| l.starts_with("a=candidate:")) {
        debug!(viewer = %viewer_id, "Answer {}", line.trim());
    }

    if let Some((codec, _)) = video_spec
        && !answer_has_active_video(&answer_sdp)
    {
        warn!(
            viewer = %viewer_id,
            codec = %codec,
            "Viewer does not support stream video codec"
        );
        return Err(format!("Unsupported video codec ({codec})"));
    }

    let mut viewer = ViewerSession {
        id: viewer_id,
        rtc,
        next_timeout: now,
        created_at: now,
        connected: false,
        remote_addr: None,
        video_mid: None,
        audio_mid: None,
        video_pt: None,
        audio_pt: None,
        video_seq: 1,
        video_acked_seq: 0,
        audio_seq: 1,
        roc_probe_ts: None,
        roc_probe_last_at: None,
        rtx_configured: false,
        last_rtt: None,
        min_rtt: None,
        last_loss: None,
        rtx_enabled: bound.rtx_enabled,
        latched_addr: None,
        video_active: true,
        audio_active: true,
        awaiting_keyframe: true,
        sync_audio_with_keyframe: false,
        pending_resume_notify: false,
        chat_channel: None,
        player_channel: None,
        player_stats_sent: false,
        chat_tx: None,
        offered_candidates,
        rx_packets: 0,
        ice_state: IceConnectionState::New,
    };

    let _ = viewer.rtc.handle_input(Input::Timeout(now));
    let _ = drain_viewer(
        now,
        &mut viewer,
        pacer,
        socket,
        bound.is_dual_stack,
        counters,
    );

    Ok((viewer, answer_sdp))
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn fanout_rtp_shard<S: UdpTransport>(
    now: Instant,
    pkt: &SharedRtp,
    viewers: &mut BTreeMap<String, ViewerSession>,
    pacer: &mut ShardPacer,
    congested: bool,
    socket: &S,
    is_dual_stack: bool,
    counters: &ShardCounters,
    pli_tx: &mpsc::Sender<()>,
) {
    pacer.set_congested(congested);
    let nackable = pkt.is_video;
    let mut want_pli = false;
    let mut stats_dirty = false;

    for v in viewers.values_mut() {
        if !v.connected || !v.rtc.is_alive() {
            continue;
        }
        let mut is_roc_probe = false;
        if pkt.is_video {
            if !v.video_active {
                continue;
            }
            let unacked = v.video_seq.saturating_sub(v.video_acked_seq);
            if let Some(probe_ts) = v.roc_probe_ts {
                if pkt.timestamp == probe_ts && unacked < VIDEO_ROC_HARD_CAP {
                    is_roc_probe = true;
                } else {
                    v.roc_probe_ts = None;
                }
            }
            if !is_roc_probe {
                if unacked >= VIDEO_ROC_GUARD_GAP {
                    v.awaiting_keyframe = true;
                    let since_probe = v
                        .roc_probe_last_at
                        .map(|t| now.saturating_duration_since(t));
                    let send_kf_probe = pkt.is_keyframe_start
                        && unacked < VIDEO_ROC_KEYFRAME_PROBE_CAP
                        && since_probe.is_some_and(|d| d >= VIDEO_ROC_PROBE_INTERVAL);
                    let send_single_probe = unacked < VIDEO_ROC_HARD_CAP
                        && since_probe.is_some_and(|d| d >= VIDEO_ROC_FALLBACK_PROBE_INTERVAL);
                    if send_kf_probe {
                        v.roc_probe_ts = Some(pkt.timestamp);
                        v.roc_probe_last_at = Some(now);
                        is_roc_probe = true;
                    } else if send_single_probe {
                        v.roc_probe_last_at = Some(now);
                        is_roc_probe = true;
                    } else {
                        if v.roc_probe_last_at.is_none() {
                            v.roc_probe_last_at = Some(now);
                        }
                        continue;
                    }
                } else if v.awaiting_keyframe && v.video_mid.is_some() {
                    if !pkt.is_keyframe_start {
                        continue;
                    }
                    v.awaiting_keyframe = false;
                    v.sync_audio_with_keyframe = false;
                }
            }
        } else if !v.forwards_audio() {
            continue;
        }
        let (mid_opt, pt_opt, seq_counter) = if pkt.is_video {
            (v.video_mid, v.video_pt, &mut v.video_seq)
        } else {
            (v.audio_mid, v.audio_pt, &mut v.audio_seq)
        };
        let (Some(mid), Some(pt)) = (mid_opt, pt_opt) else {
            continue;
        };

        let seq: SeqNo = (*seq_counter).into();
        *seq_counter += 1;

        if let Some(stream_tx) = v.rtc.direct_api().stream_tx_by_mid(mid, None) {
            if pkt.is_video && v.rtx_enabled && !v.rtx_configured {
                stream_tx.set_rtx_cache(RTX_CACHE_PACKETS, RTX_CACHE_AGE, Some(RTX_RATIO_CAP));
                v.rtx_configured = true;
            }

            // Zero-copy Arc<[u8]> clone across all viewers in this shard.
            let write = RtpWrite::new(
                pt,
                seq,
                pkt.timestamp,
                pkt.wall_time,
                Arc::clone(&pkt.payload),
            )
            .marker(pkt.marker)
            .nackable(nackable);

            stream_tx.write_rtp(write);
            if is_roc_probe && pkt.marker {
                v.roc_probe_ts = None;
            }
            if pkt.is_video && pkt.marker && v.pending_resume_notify && !v.awaiting_keyframe {
                v.pending_resume_notify = false;
                if let Some(cid) = v.player_channel
                    && let Some(mut ch) = v.rtc.channel(cid)
                {
                    let _ = ch.write(false, br#"{"resumed":true}"#);
                }
            }
            // Timestamp the queued RTP packet inside str0m's SendQueue so drain_viewer emits it
            // immediately, preserving per-packet viewer interleaving through ShardPacer.
            let _ = v.rtc.handle_input(Input::Timeout(now));
        }

        // Single-mutation invariant: drain immediately after write_rtp.
        let (pli, dirty) = drain_viewer(now, v, pacer, socket, is_dual_stack, counters);
        want_pli |= pli;
        stats_dirty |= dirty;
    }

    if stats_dirty {
        sync_shard_stats(viewers, pacer, counters);
    }
    if want_pli {
        let _ = pli_tx.try_send(());
    }
}

/// Drains a viewer's `Rtc` output queue.
/// Returns `(want_pli, stats_or_conn_changed)`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn drain_viewer<S: UdpTransport>(
    now: Instant,
    v: &mut ViewerSession,
    pacer: &mut ShardPacer,
    socket: &S,
    is_dual_stack: bool,
    counters: &ShardCounters,
) -> (bool, bool) {
    let mut want_pli = false;
    let mut dirty = false;

    loop {
        match v.rtc.poll_output() {
            Ok(Output::Timeout(t)) => {
                v.next_timeout = t;
                break;
            }
            Ok(Output::Transmit(t)) => {
                let dest = v
                    .latched_addr
                    .map_or(t.destination, |(_, new_addr)| new_addr);
                pacer.send_or_enqueue(now, dest, &t.contents, socket, is_dual_stack, counters);
            }
            Ok(Output::Event(ev)) => match ev {
                Event::Connected => {
                    v.connected = true;
                    info!(
                        viewer = %v.id,
                        remote = ?v.remote_addr,
                        ice_ms = now.duration_since(v.created_at).as_millis() as u64,
                        offered_candidates = v.offered_candidates,
                        "Viewer connected"
                    );
                    if v.video_active {
                        want_pli = true;
                        counters.force_pli.store(true, Ordering::Relaxed);
                    }
                    dirty = true;
                }
                Event::IceConnectionStateChange(state) => {
                    v.ice_state = state;
                    debug!(viewer = %v.id, ?state, rx_packets = v.rx_packets, "Viewer ICE state");
                    if state == IceConnectionState::Disconnected {
                        let _ = v.rtc.close();
                        dirty = true;
                    }
                }
                Event::Closed => {
                    dirty = true;
                }
                Event::MediaAdded(m) => {
                    if let Some(p) = negotiated_param(&v.rtc, m.mid) {
                        match m.kind {
                            MediaKind::Video => {
                                v.video_mid = Some(m.mid);
                                v.video_pt = Some(p.pt());
                            }
                            MediaKind::Audio => {
                                v.audio_mid = Some(m.mid);
                                v.audio_pt = Some(p.pt());
                            }
                        }
                    }
                }
                Event::KeyframeRequest(_) => {
                    if v.video_active {
                        want_pli = true;
                    }
                }
                Event::PeerStats(stats) => {
                    v.last_rtt = stats.rtt.or_else(|| {
                        stats
                            .selected_candidate_pair
                            .and_then(|p| p.current_round_trip_time)
                    });
                    v.last_loss = stats.egress_loss_fraction;
                    if let Some(r) = v.last_rtt {
                        v.min_rtt = Some(v.min_rtt.map_or(r, |m| m.min(r)));
                    }
                    dirty = true;
                }
                Event::MediaEgressStats(stats) => {
                    if v.video_mid == Some(stats.mid)
                        && let Some(remote) = stats.remote
                    {
                        let acked = *remote.maximum_sequence_number;
                        if acked < v.video_seq {
                            let was_guarded = v.video_seq.saturating_sub(v.video_acked_seq)
                                >= VIDEO_ROC_GUARD_GAP;
                            v.video_acked_seq = v.video_acked_seq.max(acked);
                            let now_guarded = v.video_seq.saturating_sub(v.video_acked_seq)
                                >= VIDEO_ROC_GUARD_GAP;
                            if was_guarded && !now_guarded {
                                v.roc_probe_ts = None;
                                v.roc_probe_last_at = None;
                                if v.video_active {
                                    want_pli = true;
                                }
                            }
                        }
                    }
                }
                Event::ChannelOpen(cid, label) => {
                    if label == CHAT_CHANNEL_LABEL {
                        v.chat_channel = Some(cid);
                        if let Some(tx) = &v.chat_tx {
                            let _ = tx.try_send(ChatEvent::Open {
                                viewer_id: v.id.clone(),
                            });
                        }
                    } else if label == PLAYER_CHANNEL_LABEL {
                        v.player_channel = Some(cid);
                        v.player_stats_sent = false;
                    }
                }
                Event::ChannelData(data) => {
                    if v.player_channel == Some(data.id) && !data.binary {
                        if let Some((video, audio)) = parse_player_control(&data.data)
                            && (v.video_active != video || v.audio_active != audio)
                        {
                            let video_resumed = !v.video_active && video;
                            let audio_resumed = !v.audio_active && audio;
                            v.video_active = video;
                            v.audio_active = audio;
                            dirty = true;
                            if video_resumed {
                                if v.video_mid.is_some() {
                                    v.awaiting_keyframe = true;
                                    v.pending_resume_notify = true;
                                    v.sync_audio_with_keyframe = audio_resumed;
                                    want_pli = true;
                                    counters.force_pli.store(true, Ordering::Relaxed);
                                } else if let Some(cid) = v.player_channel
                                    && let Some(mut ch) = v.rtc.channel(cid)
                                {
                                    let _ = ch.write(false, br#"{"resumed":true}"#);
                                }
                            } else if !video {
                                v.awaiting_keyframe = false;
                                v.pending_resume_notify = false;
                                v.sync_audio_with_keyframe = false;
                                v.roc_probe_ts = None;
                                v.roc_probe_last_at = None;
                            }
                            debug!(viewer = %v.id, video, audio, "Viewer media state updated");
                        }
                    } else if v.chat_channel == Some(data.id)
                        && !data.binary
                        && let Some(tx) = &v.chat_tx
                    {
                        let _ = tx.try_send(ChatEvent::Message {
                            viewer_id: v.id.clone(),
                            data: data.data,
                        });
                    }
                }
                Event::ChannelClose(cid) => {
                    if v.chat_channel == Some(cid) {
                        v.chat_channel = None;
                    } else if v.player_channel == Some(cid) {
                        v.player_channel = None;
                        v.player_stats_sent = false;
                    }
                }
                _ => {}
            },
            Err(e) => {
                debug!(viewer = %v.id, err = %e, "Viewer poll_output error");
                break;
            }
        }
    }

    (want_pli, dirty)
}

fn format_player_stats(viewers: usize, started_at: Option<Instant>, now: Instant) -> String {
    match started_at {
        Some(t) => format!(
            r#"{{"viewers":{},"uptimeMs":{}}}"#,
            viewers,
            now.saturating_duration_since(t).as_millis()
        ),
        None => format!(r#"{{"viewers":{}}}"#, viewers),
    }
}

#[allow(clippy::too_many_arguments)]
fn send_viewer_channel<S: UdpTransport>(
    now: Instant,
    v: &mut ViewerSession,
    channel: Option<ChannelId>,
    payload: &str,
    pacer: &mut ShardPacer,
    socket: &S,
    is_dual_stack: bool,
    counters: &ShardCounters,
) {
    let Some(cid) = channel else {
        return;
    };
    if !v.connected || !v.rtc.is_alive() {
        return;
    }
    if let Some(mut ch) = v.rtc.channel(cid) {
        let _ = ch.write(false, payload.as_bytes());
    }
    let _ = v.rtc.handle_input(Input::Timeout(now));
    let _ = drain_viewer(now, v, pacer, socket, is_dual_stack, counters);
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn insert_viewer_session<S: UdpTransport>(
    viewer_id: String,
    viewer: ViewerSession,
    viewers: &mut BTreeMap<String, ViewerSession>,
    addr_to_viewer: &mut HashMap<SocketAddr, String>,
    pacer: &mut ShardPacer,
    socket: &S,
    is_dual_stack: bool,
    counters: &ShardCounters,
) -> bool {
    let Some(mut old) = viewers.insert(viewer_id, viewer) else {
        return false;
    };
    if let Some(addr) = old.remote_addr {
        remove_addr_mapping(addr_to_viewer, addr, &old.id);
        pacer.drop_dest(addr);
    }
    if let Some((orig, latched)) = old.latched_addr {
        pacer.drop_dest(orig);
        pacer.drop_dest(latched);
    }
    close_viewer(&mut old, socket, is_dual_stack);
    if let Some(tx) = &old.chat_tx {
        let _ = tx.try_send(ChatEvent::Closed {
            viewer_id: old.id.clone(),
        });
    }
    // Undo extra pre-increment when replacing an existing viewer_id.
    counters.viewers.fetch_sub(1, Ordering::Relaxed);
    sync_shard_stats(viewers, pacer, counters);
    true
}

#[doc(hidden)]
pub fn clear_shard_viewers<S: UdpTransport>(
    viewers: &mut BTreeMap<String, ViewerSession>,
    addr_to_viewer: &mut HashMap<SocketAddr, String>,
    pacer: &mut ShardPacer,
    socket: &S,
    is_dual_stack: bool,
    counters: &ShardCounters,
) {
    let removed = viewers.len();
    for (_, mut v) in std::mem::take(viewers) {
        close_viewer(&mut v, socket, is_dual_stack);
        if let Some(tx) = &v.chat_tx {
            let _ = tx.try_send(ChatEvent::Closed {
                viewer_id: v.id.clone(),
            });
        }
    }
    addr_to_viewer.clear();
    pacer.set_viewer_count(0);
    if removed > 0 {
        counters.viewers.fetch_sub(removed, Ordering::Relaxed);
    }
    counters.connected_viewers.store(0, Ordering::Relaxed);
    counters.set_peer_stats(None, None, None, 0);
}

#[doc(hidden)]
pub fn close_viewer<S: UdpTransport>(v: &mut ViewerSession, socket: &S, is_dual_stack: bool) {
    let _ = v.rtc.close();
    while let Ok(output) = v.rtc.poll_output() {
        match output {
            Output::Timeout(_) => break,
            Output::Transmit(t) => {
                let _ = socket.send_to(&t.contents, to_socket_addr(t.destination, is_dual_stack));
            }
            Output::Event(_) => {}
        }
    }
}

#[doc(hidden)]
pub fn compute_shard_deadline(
    now: Instant,
    viewers: &BTreeMap<String, ViewerSession>,
    pacer: &ShardPacer,
) -> Instant {
    let mut earliest = now + SHARD_DEADLINE_FLOOR;
    if let Some(pacer_due) = pacer.next_deadline(now) {
        earliest = earliest.min(pacer_due);
    }
    for v in viewers.values() {
        earliest = earliest.min(v.next_timeout);
        if !v.connected {
            earliest = earliest.min(v.created_at + VIEWER_HANDSHAKE_TIMEOUT);
        }
    }
    earliest
}

#[doc(hidden)]
pub fn sync_shard_stats(
    viewers: &BTreeMap<String, ViewerSession>,
    pacer: &mut ShardPacer,
    counters: &ShardCounters,
) {
    let connected = viewers
        .values()
        .filter(|v| v.connected && v.rtc.is_alive())
        .count();
    let live = || {
        viewers
            .values()
            .filter(|v| v.connected && v.rtc.is_alive() && (v.video_active || v.audio_active))
    };
    let active_media = live().count();
    let active_video = live().filter(|v| v.video_active).count();
    let ingest_bps = counters.ingest_bps.load(Ordering::Relaxed);
    let max_rtt = live().filter_map(|v| v.last_rtt).max();
    let max_rtt_delta = live()
        .filter_map(|v| Some(v.last_rtt?.saturating_sub(v.min_rtt?)))
        .max();
    let max_loss = live().filter_map(|v| v.last_loss).reduce(f32::max);
    let congested = live()
        .filter(|v| is_viewer_congested(v.last_rtt, v.min_rtt, v.last_loss))
        .count();
    pacer.set_viewer_count(active_media);
    pacer.seed_ingest_bps(ingest_bps);
    pacer.set_video_viewer_count(active_video, ingest_bps);
    counters
        .connected_viewers
        .store(connected, Ordering::Relaxed);
    counters.set_peer_stats(max_rtt, max_rtt_delta, max_loss, congested);
}

fn parse_player_control(data: &[u8]) -> Option<(bool, bool)> {
    #[derive(serde::Deserialize)]
    struct PlayerControl {
        video: bool,
        audio: bool,
    }
    serde_json::from_slice::<PlayerControl>(data)
        .ok()
        .map(|m| (m.video, m.audio))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::direct::packetize::{DirectVideoConfig, EncodedFrame, FramePacketizer, VideoCodec};
    use str0m::Candidate;

    fn test_bound_and_socket() -> (std::net::UdpSocket, BoundCandidates) {
        let sock = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        sock.set_nonblocking(true).unwrap();
        let addr = sock.local_addr().unwrap();
        let bound = BoundCandidates {
            local_port: addr.port(),
            loopback_addr: addr,
            host_addr: addr,
            v6_host_addr: None,
            is_dual_stack: false,
            stun_target: None,
            last_stun_refresh: None,
            rtx_enabled: true,
            candidates: vec![Candidate::host(addr, "udp").unwrap()],
        };
        (sock, bound)
    }

    fn sample_firefox_offer(video_sdp: &str) -> String {
        format!(
            "v=0\r\n\
             o=mozilla...THIS_IS_SDPARTA-99.0 12345 0 IN IP4 0.0.0.0\r\n\
             s=-\r\n\
             t=0 0\r\n\
             a=fingerprint:sha-256 00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF\r\n\
             a=group:BUNDLE 0 1\r\n\
             a=ice-options:trickle\r\n\
             a=msid-semantic:WMS *\r\n\
             {video_sdp}\
             m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n\
             c=IN IP4 0.0.0.0\r\n\
             a=recvonly\r\n\
             a=ice-ufrag:testufrag\r\n\
             a=ice-pwd:testpassword123456789012\r\n\
             a=mid:1\r\n\
             a=rtcp-mux\r\n\
             a=setup:actpass\r\n\
             a=rtpmap:111 opus/48000/2\r\n"
        )
    }

    #[test]
    fn av1_non_default_level_idx_negotiates_video() {
        let (sock, bound) = test_bound_and_socket();
        let counters = ShardCounters::new();
        let offer = sample_firefox_offer(
            "m=video 9 UDP/TLS/RTP/SAVPF 41 42\r\n\
             c=IN IP4 0.0.0.0\r\n\
             a=recvonly\r\n\
             a=ice-ufrag:testufrag\r\n\
             a=ice-pwd:testpassword123456789012\r\n\
             a=mid:0\r\n\
             a=rtcp-mux\r\n\
             a=setup:actpass\r\n\
             a=rtpmap:41 AV1/90000\r\n\
             a=fmtp:41 level-idx=31;profile=0;tier=0\r\n\
             a=rtpmap:42 rtx/90000\r\n\
             a=fmtp:42 apt=41\r\n",
        );

        let (viewer, answer) = build_viewer_session(
            Instant::now(),
            "v-av1".to_string(),
            offer,
            Some((Codec::Av1, FormatParams::default())),
            &bound,
            None,
            &mut ShardPacer::new(Instant::now()),
            &sock,
            &counters,
        )
        .expect("AV1 with level-idx=31 should negotiate");

        assert!(
            negotiated_param(&viewer.rtc, Mid::from("0"))
                .is_some_and(|p| p.spec().codec == Codec::Av1)
        );
        assert!(answer.contains("a=candidate:"));
        assert!(answer_has_active_video(&answer));
    }

    #[test]
    fn h264_fmtp_profile_and_packetization_mode_are_forwarded() {
        let (sock, bound) = test_bound_and_socket();
        let counters = ShardCounters::new();
        let high_pm1 = FormatParams {
            level_asymmetry_allowed: Some(true),
            packetization_mode: Some(1),
            profile_level_id: Some(0x64001f),
            ..Default::default()
        };

        // Viewer offers Baseline (96) first and High pm=1 (102) second; must pick High pm=1.
        let dual_offer = sample_firefox_offer(
            "m=video 9 UDP/TLS/RTP/SAVPF 96 102\r\n\
             c=IN IP4 0.0.0.0\r\n\
             a=recvonly\r\n\
             a=ice-ufrag:testufrag\r\n\
             a=ice-pwd:testpassword123456789012\r\n\
             a=mid:0\r\n\
             a=rtcp-mux\r\n\
             a=setup:actpass\r\n\
             a=rtpmap:96 H264/90000\r\n\
             a=fmtp:96 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42001f\r\n\
             a=rtpmap:102 H264/90000\r\n\
             a=fmtp:102 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=64001f\r\n",
        );

        let (viewer, answer) = build_viewer_session(
            Instant::now(),
            "v-h264-high".to_string(),
            dual_offer,
            Some((Codec::H264, high_pm1)),
            &bound,
            None,
            &mut ShardPacer::new(Instant::now()),
            &sock,
            &counters,
        )
        .expect("viewer offering matching H264 High pm=1 should negotiate");

        let negotiated = negotiated_param(&viewer.rtc, Mid::from("0")).expect("negotiated H264");
        assert_eq!(negotiated.spec().codec, Codec::H264);
        assert_eq!(negotiated.spec().format.profile_level_id, Some(0x64001f));
        assert_eq!(negotiated.spec().format.packetization_mode, Some(1));
        assert!(answer.contains("profile-level-id=64001f"));
        assert!(!answer.contains("profile-level-id=42001f"));

        // Viewer offering only Baseline (42001f) must be rejected when ingest is High (64001f).
        let baseline_only = sample_firefox_offer(
            "m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
             c=IN IP4 0.0.0.0\r\n\
             a=recvonly\r\n\
             a=ice-ufrag:testufrag\r\n\
             a=ice-pwd:testpassword123456789012\r\n\
             a=mid:0\r\n\
             a=rtcp-mux\r\n\
             a=setup:actpass\r\n\
             a=rtpmap:96 H264/90000\r\n\
             a=fmtp:96 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42001f\r\n",
        );

        let err = build_viewer_session(
            Instant::now(),
            "v-h264-mismatch".to_string(),
            baseline_only,
            Some((Codec::H264, high_pm1)),
            &bound,
            None,
            &mut ShardPacer::new(Instant::now()),
            &sock,
            &counters,
        )
        .err()
        .expect("viewer with mismatched H264 profile should be rejected");
        assert!(err.contains("Unsupported video codec"));
    }

    #[test]
    fn unsupported_h265_viewer_offer_is_rejected() {
        let (sock, bound) = test_bound_and_socket();
        let counters = ShardCounters::new();
        let offer = sample_firefox_offer(
            "m=video 9 UDP/TLS/RTP/SAVPF 120\r\n\
             c=IN IP4 0.0.0.0\r\n\
             a=recvonly\r\n\
             a=ice-ufrag:testufrag\r\n\
             a=ice-pwd:testpassword123456789012\r\n\
             a=mid:0\r\n\
             a=rtcp-mux\r\n\
             a=setup:actpass\r\n\
             a=rtpmap:120 VP8/90000\r\n",
        );

        let err = build_viewer_session(
            Instant::now(),
            "v-h265".to_string(),
            offer,
            Some((Codec::H265, FormatParams::default())),
            &bound,
            None,
            &mut ShardPacer::new(Instant::now()),
            &sock,
            &counters,
        )
        .err()
        .expect("viewer without H265 should be rejected");

        assert!(err.contains("Unsupported video codec"));
    }

    #[test]
    fn viewer_session_arms_ice_timers_immediately() {
        let (sock, bound) = test_bound_and_socket();
        let counters = ShardCounters::new();
        let offer = sample_firefox_offer(
            "m=video 9 UDP/TLS/RTP/SAVPF 120\r\n\
             c=IN IP4 0.0.0.0\r\n\
             a=recvonly\r\n\
             a=ice-ufrag:testufrag\r\n\
             a=ice-pwd:testpassword123456789012\r\n\
             a=mid:0\r\n\
             a=rtcp-mux\r\n\
             a=setup:actpass\r\n\
             a=rtpmap:120 VP8/90000\r\n\
             a=candidate:1 1 UDP 1685987327 198.51.100.10 50000 typ srflx raddr 0.0.0.0 rport 0\r\n",
        );

        let before = Instant::now();
        let (viewer, _) = build_viewer_session(
            Instant::now(),
            "v-ice".to_string(),
            offer,
            Some((Codec::Vp8, FormatParams::default())),
            &bound,
            None,
            &mut ShardPacer::new(Instant::now()),
            &sock,
            &counters,
        )
        .expect("viewer offer should be accepted");

        // str0m's IceAgent returns None (not_happening) until the first Input::Timeout(now).
        // Verify next_timeout is armed for active ICE pacing, not years in the future.
        assert!(
            viewer.next_timeout.saturating_duration_since(before) < Duration::from_secs(5),
            "ICE timer was not armed: next_timeout = {:?}",
            viewer.next_timeout.saturating_duration_since(before)
        );
    }

    #[test]
    fn closed_viewer_is_skipped_on_fanout_and_reaped_immediately() {
        let (sock, bound) = test_bound_and_socket();
        let counters = ShardCounters::new();
        let offer = sample_firefox_offer(
            "m=video 9 UDP/TLS/RTP/SAVPF 120\r\n\
             c=IN IP4 0.0.0.0\r\n\
             a=recvonly\r\n\
             a=ice-ufrag:testufrag\r\n\
             a=ice-pwd:testpassword123456789012\r\n\
             a=mid:0\r\n\
             a=rtcp-mux\r\n\
             a=setup:actpass\r\n\
             a=rtpmap:120 VP8/90000\r\n",
        );

        let mut pacer = ShardPacer::new(Instant::now());
        let (mut viewer, _) = build_viewer_session(
            Instant::now(),
            "v-dead".to_string(),
            offer,
            Some((Codec::Vp8, FormatParams::default())),
            &bound,
            None,
            &mut pacer,
            &sock,
            &counters,
        )
        .expect("viewer offer should be accepted");

        let shared_addr: SocketAddr = "198.51.100.42:54321".parse().unwrap();
        viewer.connected = true;
        viewer.remote_addr = Some(shared_addr);
        viewer.rtc.disconnect();
        assert!(!viewer.rtc.is_alive());

        counters.viewers.store(1, Ordering::Relaxed);
        counters.connected_viewers.store(1, Ordering::Relaxed);

        let mut viewers = BTreeMap::new();
        viewers.insert("v-dead".to_string(), viewer);
        let mut addr_to_viewer = HashMap::new();
        // Simulate a newer viewer already owning the same SocketAddr.
        addr_to_viewer.insert(shared_addr, "v-newer".to_string());

        let (pli_tx, _pli_rx) = mpsc::channel(4);
        let pkt = SharedRtp {
            is_video: true,
            is_keyframe_start: true,
            timestamp: 90_000,
            wall_time: Instant::now(),
            marker: true,
            payload: Arc::from([1u8, 2, 3, 4]),
        };

        fanout_rtp_shard(
            Instant::now(),
            &pkt,
            &mut viewers,
            &mut pacer,
            false,
            &sock,
            false,
            &counters,
            &pli_tx,
        );
        let (out_bytes, out_pkts, ..) = counters.take_interval();
        assert_eq!(out_bytes, 0, "closed viewer must not receive RTP fanout");
        assert_eq!(out_pkts, 0);

        tick_and_reap_viewers(
            Instant::now(),
            &mut viewers,
            &mut addr_to_viewer,
            &mut pacer,
            &sock,
            false,
            &counters,
            &pli_tx,
        );

        assert!(
            viewers.is_empty(),
            "closed viewer must be reaped immediately"
        );
        assert_eq!(counters.viewers.load(Ordering::Relaxed), 0);
        assert_eq!(counters.connected_viewers.load(Ordering::Relaxed), 0);
        assert_eq!(
            addr_to_viewer.get(&shared_addr).map(String::as_str),
            Some("v-newer"),
            "reaping old viewer must not clobber newer viewer's addr mapping"
        );
    }

    #[test]
    fn egress_burst_policer_profile() {
        use std::sync::atomic::AtomicBool;
        use str0m::media::Direction;

        // 1. Bind sender (Tiwi shard) and receiver (simulated browser) UDP sockets on loopback.
        let (sender_sock, bound) = test_bound_and_socket();
        let recv_sock = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        recv_sock.set_nonblocking(true).unwrap();
        let recv_addr = recv_sock.local_addr().unwrap();

        // 2. Create a real str0m browser-like receiver that generates an H.264 recvonly SDP offer.
        let mut client = RtcConfig::new().set_rtp_mode(true).build(Instant::now());
        client.add_local_candidate(Candidate::host(recv_addr, "udp").unwrap());
        let mut change = client.sdp_api();
        change.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
        change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
        let (offer, pending) = change.apply().unwrap();

        let counters = ShardCounters::new();
        let mut pacer = ShardPacer::new(Instant::now());
        let (viewer, answer_sdp) = build_viewer_session(
            Instant::now(),
            "v-burst".to_string(),
            offer.to_sdp_string(),
            Some((Codec::H264, FormatParams::default())),
            &bound,
            None,
            &mut pacer,
            &sender_sock,
            &counters,
        )
        .expect("viewer session should build");

        let answer = str0m::change::SdpAnswer::from_sdp_string(&answer_sdp).unwrap();
        client.sdp_api().accept_answer(pending, answer).unwrap();

        let mut viewers = BTreeMap::new();
        viewers.insert("v-burst".to_string(), viewer);
        let mut addr_to_viewer = HashMap::new();
        let (pli_tx, _pli_rx) = mpsc::channel(16);
        let mut s_buf = [0u8; 2048];
        let mut c_buf = [0u8; 2048];

        // 3. Drive ICE + DTLS handshake to completion.
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let now = Instant::now();
            while let Ok(out) = client.poll_output() {
                match out {
                    Output::Timeout(_) => break,
                    Output::Transmit(t) => {
                        let _ = recv_sock.send_to(&t.contents, t.destination);
                    }
                    Output::Event(_) => {}
                }
            }
            let _ = client.handle_input(Input::Timeout(now));
            while let Ok((n, src)) = recv_sock.recv_from(&mut c_buf) {
                if let Ok(r) = Receive::new(Protocol::Udp, src, recv_addr, &c_buf[..n]) {
                    let _ = client.handle_input(Input::Receive(Instant::now(), r));
                }
            }
            drain_shard_udp(
                Instant::now(),
                &sender_sock,
                &mut s_buf,
                &bound,
                &mut viewers,
                &mut addr_to_viewer,
                &mut pacer,
                &counters,
                &pli_tx,
            );
            tick_and_reap_viewers(
                Instant::now(),
                &mut viewers,
                &mut addr_to_viewer,
                &mut pacer,
                &sender_sock,
                false,
                &counters,
                &pli_tx,
            );
            if viewers.get("v-burst").is_some_and(|v| v.connected) {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(
            viewers.get("v-burst").is_some_and(|v| v.connected),
            "viewer failed to connect over loopback"
        );

        // Drain any post-handshake STUN/DTLS packets.
        while recv_sock.recv_from(&mut c_buf).is_ok() {}

        // Helper: spawn a receiver thread that timestamps every arriving UDP datagram.
        let mut measure_stream =
            |label: &str,
             keyframe_bytes: usize,
             pframe_bytes: usize,
             viewers: &mut BTreeMap<String, ViewerSession>| {
                let stop = Arc::new(AtomicBool::new(false));
                let stop_rx = Arc::clone(&stop);
                let rx_sock = recv_sock.try_clone().unwrap();
                rx_sock.set_nonblocking(false).unwrap();
                rx_sock
                    .set_read_timeout(Some(Duration::from_millis(50)))
                    .unwrap();

                let rx_handle = std::thread::spawn(move || {
                    let mut arrivals: Vec<(Instant, usize)> = Vec::with_capacity(2048);
                    let mut buf = [0u8; 2048];
                    while !stop_rx.load(Ordering::Relaxed) {
                        match rx_sock.recv_from(&mut buf) {
                            Ok((n, _)) => arrivals.push((Instant::now(), n)),
                            Err(_) => continue,
                        }
                    }
                    arrivals
                });

                // Minimal Annex-B SPS + PPS + IDR / non-IDR NALUs.
                let sps_pps: Vec<u8> = vec![
                    0, 0, 0, 1, 0x67, 0x64, 0x00, 0x28, 0xAC, 0xD9, // SPS
                    0, 0, 0, 1, 0x68, 0xEB, 0xEC, 0xB2, // PPS
                ];
                let mut packetizer = FramePacketizer::new(&DirectVideoConfig {
                    codec: VideoCodec::H264,
                    extra_data: sps_pps,
                });
                let mut rtp_out = Vec::new();

                // Send 1 second of 60fps video: frame 0 is a keyframe, frames 1..60 are P-frames.
                let frame_interval = Duration::from_micros(16_667);
                let stream_start = Instant::now();
                for frame_idx in 0..60u64 {
                    let target = stream_start + frame_interval * frame_idx as u32;
                    while Instant::now() < target {
                        let now = Instant::now();
                        tick_and_reap_viewers(
                            now,
                            viewers,
                            &mut addr_to_viewer,
                            &mut pacer,
                            &sender_sock,
                            false,
                            &counters,
                            &pli_tx,
                        );
                        let next = compute_shard_deadline(now, viewers, &pacer).min(target);
                        if let Some(wait) = next.checked_duration_since(Instant::now()) {
                            std::thread::sleep(wait.min(Duration::from_millis(1)));
                        }
                    }
                    let is_kf = frame_idx == 0;
                    let size = if is_kf { keyframe_bytes } else { pframe_bytes };
                    let mut data = vec![0xAAu8; size + 5];
                    data[0] = 0;
                    data[1] = 0;
                    data[2] = 0;
                    data[3] = 1;
                    data[4] = if is_kf { 0x65 } else { 0x41 };

                    let frame = EncodedFrame {
                        is_video: true,
                        is_keyframe: is_kf,
                        pts: frame_idx as i64,
                        timebase_num: 1,
                        timebase_den: 60,
                        data,
                    };
                    packetizer.packetize(&frame, Instant::now(), &mut rtp_out);
                    for pkt in &rtp_out {
                        fanout_rtp_shard(
                            Instant::now(),
                            pkt,
                            viewers,
                            &mut pacer,
                            false,
                            &sender_sock,
                            false,
                            &counters,
                            &pli_tx,
                        );
                    }
                    tick_and_reap_viewers(
                        Instant::now(),
                        viewers,
                        &mut addr_to_viewer,
                        &mut pacer,
                        &sender_sock,
                        false,
                        &counters,
                        &pli_tx,
                    );
                }

                // Drain any remaining paced packets after the last frame.
                let drain_until = Instant::now() + Duration::from_millis(80);
                while Instant::now() < drain_until {
                    tick_and_reap_viewers(
                        Instant::now(),
                        viewers,
                        &mut addr_to_viewer,
                        &mut pacer,
                        &sender_sock,
                        false,
                        &counters,
                        &pli_tx,
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }

                let (_, out_pkts, udp_drops, ..) = counters.take_interval();
                stop.store(true, Ordering::Relaxed);
                let arrivals = rx_handle.join().unwrap();

                // Analyze peak 1ms burst rate and token-bucket policer drop rates.
                let mut max_1ms_bytes = 0usize;
                let mut left = 0usize;
                let mut window_bytes = 0usize;
                for right in 0..arrivals.len() {
                    window_bytes += arrivals[right].1;
                    while arrivals[right].0.duration_since(arrivals[left].0)
                        > Duration::from_millis(1)
                    {
                        window_bytes -= arrivals[left].1;
                        left += 1;
                    }
                    max_1ms_bytes = max_1ms_bytes.max(window_bytes);
                }
                let peak_1ms_mbps = (max_1ms_bytes as f64 * 8.0) / 1_000.0; // bytes per 1ms -> Mbps

                // Evaluate token-bucket policers (rate_mbps, burst_kb).
                let eval_policer = |rate_mbps: f64, burst_kb: usize| -> (usize, f64) {
                    let cap = (burst_kb * 1024) as f64;
                    let rate_bps = rate_mbps * 1_000_000.0 / 8.0;
                    let mut tokens = cap;
                    let mut last_t = arrivals.first().map(|a| a.0).unwrap_or_else(Instant::now);
                    let mut dropped = 0usize;
                    for &(t, len) in &arrivals {
                        let dt = t.saturating_duration_since(last_t).as_secs_f64();
                        last_t = t;
                        tokens = (tokens + dt * rate_bps).min(cap);
                        let wire_len = (len + 28) as f64; // + IP/UDP headers
                        if tokens >= wire_len {
                            tokens -= wire_len;
                        } else {
                            dropped += 1;
                        }
                    }
                    let pct = if arrivals.is_empty() {
                        0.0
                    } else {
                        dropped as f64 * 100.0 / arrivals.len() as f64
                    };
                    (dropped, pct)
                };

                let (d300_16, _) = eval_policer(300.0, 16);
                let (d50_16, _) = eval_policer(50.0, 16);
                let (d20_16, _) = eval_policer(20.0, 16);

                assert_eq!(udp_drops, 0, "[{label}] expected zero UDP drops");
                assert!(
                    arrivals.len() >= out_pkts as usize,
                    "[{label}] expected all {out_pkts} packets to arrive, got {}",
                    arrivals.len()
                );
                assert!(
                    max_1ms_bytes <= 12 * 1024,
                    "[{label}] peak 1ms burst too high: {peak_1ms_mbps:.1}Mbps ({max_1ms_bytes}B)"
                );
                assert_eq!(
                    d300_16, 0,
                    "[{label}] paced stream must not drop on 300M/16KB policer"
                );
                assert_eq!(
                    d50_16, 0,
                    "[{label}] paced stream must not drop on 50M/16KB policer"
                );
                assert_eq!(
                    d20_16, 0,
                    "[{label}] paced stream must not drop on 20M/16KB policer"
                );
            };

        // 500 kbps @ 60fps: ~8 KB keyframe, ~950 B P-frames
        measure_stream("500kbps-60fps", 8_000, 950, &mut viewers);
        // 4000 kbps @ 60fps: ~50 KB keyframe, ~7.5 KB P-frames
        measure_stream("4000kbps-60fps", 50_000, 7_500, &mut viewers);
    }

    #[test]
    fn audio_continues_when_video_paused_and_during_keyframe_wait() {
        let (sock, bound) = test_bound_and_socket();
        let counters = ShardCounters::new();
        let offer = sample_firefox_offer(
            "m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
             c=IN IP4 0.0.0.0\r\n\
             a=recvonly\r\n\
             a=ice-ufrag:testufrag\r\n\
             a=ice-pwd:testpassword123456789012\r\n\
             a=mid:0\r\n\
             a=rtcp-mux\r\n\
             a=setup:actpass\r\n\
             a=rtpmap:96 H264/90000\r\n",
        );

        let now = Instant::now();
        let mut pacer = ShardPacer::new(now);
        let (mut viewer, _) = build_viewer_session(
            now,
            "v-bg".to_string(),
            offer,
            None,
            &bound,
            None,
            &mut pacer,
            &sock,
            &counters,
        )
        .unwrap();
        viewer.connected = true;
        viewer.video_mid = Some(Mid::from("0"));
        viewer.audio_mid = Some(Mid::from("1"));
        viewer.video_pt = Some(96.into());
        viewer.audio_pt = Some(111.into());
        viewer.video_active = false;
        viewer.audio_active = true;
        viewer.awaiting_keyframe = false;

        let mut viewers = BTreeMap::new();
        viewers.insert("v-bg".to_string(), viewer);
        let (pli_tx, _) = mpsc::channel(4);

        let send = |viewers: &mut BTreeMap<String, ViewerSession>,
                    pacer: &mut ShardPacer,
                    is_video: bool,
                    is_keyframe_start: bool| {
            let pkt = Arc::new(SharedRtp {
                is_video,
                is_keyframe_start,
                timestamp: 1000,
                wall_time: Instant::now(),
                marker: true,
                payload: Arc::from([0x80u8, 0x00, 0x00, 0x01]),
            });
            fanout_rtp_shard(
                now, &pkt, viewers, pacer, false, &sock, false, &counters, &pli_tx,
            );
        };

        // Audio forwards while video stays paused.
        send(&mut viewers, &mut pacer, true, true);
        send(&mut viewers, &mut pacer, false, false);
        let v = viewers.get("v-bg").unwrap();
        assert_eq!(v.video_seq, 1);
        assert_eq!(v.audio_seq, 2);

        // Resume video: audio continues while P-frames are skipped until keyframe start.
        let v = viewers.get_mut("v-bg").unwrap();
        v.video_active = true;
        v.awaiting_keyframe = true;

        send(&mut viewers, &mut pacer, true, false);
        send(&mut viewers, &mut pacer, false, false);
        let v = viewers.get("v-bg").unwrap();
        assert_eq!(v.video_seq, 1);
        assert_eq!(v.audio_seq, 3);
        assert!(v.awaiting_keyframe);

        send(&mut viewers, &mut pacer, true, true);
        let v = viewers.get("v-bg").unwrap();
        assert_eq!(v.video_seq, 2);
        assert!(!v.awaiting_keyframe);

        // Full pause -> unpause holds audio alongside video until keyframe start arrives.
        let v = viewers.get_mut("v-bg").unwrap();
        v.video_active = true;
        v.audio_active = true;
        v.awaiting_keyframe = true;
        v.sync_audio_with_keyframe = true;
        v.pending_resume_notify = true;

        send(&mut viewers, &mut pacer, false, false);
        send(&mut viewers, &mut pacer, true, false);
        let v = viewers.get("v-bg").unwrap();
        assert_eq!(v.video_seq, 2);
        assert_eq!(v.audio_seq, 3);
        assert!(v.awaiting_keyframe);
        assert!(v.sync_audio_with_keyframe);
        assert!(v.pending_resume_notify);

        send(&mut viewers, &mut pacer, true, true);
        send(&mut viewers, &mut pacer, false, false);
        let v = viewers.get("v-bg").unwrap();
        assert_eq!(v.video_seq, 3);
        assert_eq!(v.audio_seq, 4);
        assert!(!v.awaiting_keyframe);
        assert!(!v.sync_audio_with_keyframe);
        assert!(!v.pending_resume_notify);

        assert_eq!(
            parse_player_control(br#"{"video":false,"audio":true}"#),
            Some((false, true))
        );
        assert_eq!(parse_player_control(br#"{"paused":false}"#), None);
    }

    #[test]
    fn video_roc_guard_bounds_unacked_seq_and_resumes_after_ack() {
        let (sock, bound) = test_bound_and_socket();
        let counters = ShardCounters::new();
        let offer = sample_firefox_offer(
            "m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
             c=IN IP4 0.0.0.0\r\n\
             a=recvonly\r\n\
             a=ice-ufrag:testufrag\r\n\
             a=ice-pwd:testpassword123456789012\r\n\
             a=mid:0\r\n\
             a=rtcp-mux\r\n\
             a=setup:actpass\r\n\
             a=rtpmap:96 H264/90000\r\n",
        );

        let mut now = Instant::now();
        let mut pacer = ShardPacer::new(now);
        let (mut viewer, _) = build_viewer_session(
            now,
            "v-roc".to_string(),
            offer,
            None,
            &bound,
            None,
            &mut pacer,
            &sock,
            &counters,
        )
        .unwrap();
        viewer.connected = true;
        viewer.video_mid = Some(Mid::from("0"));
        viewer.video_pt = Some(96.into());
        viewer.video_active = true;
        viewer.awaiting_keyframe = false;
        viewer.video_acked_seq = 100_000;
        viewer.video_seq = 100_000 + VIDEO_ROC_GUARD_GAP;

        let mut viewers = BTreeMap::new();
        viewers.insert("v-roc".to_string(), viewer);
        let (pli_tx, _) = mpsc::channel(4);

        let send_video = |t: Instant,
                          ts: u32,
                          is_keyframe_start: bool,
                          marker: bool,
                          viewers: &mut BTreeMap<String, ViewerSession>,
                          pacer: &mut ShardPacer| {
            let pkt = Arc::new(SharedRtp {
                is_video: true,
                is_keyframe_start,
                timestamp: ts,
                wall_time: t,
                marker,
                payload: Arc::from([0x65u8, 0x00, 0x00, 0x01]),
            });
            fanout_rtp_shard(
                t, &pkt, viewers, pacer, false, &sock, false, &counters, &pli_tx,
            );
        };

        // Entering guard mode suppresses P-frames and anchors probe timer.
        let seq_at_guard = viewers["v-roc"].video_seq;
        send_video(now, 1000, false, true, &mut viewers, &mut pacer);
        send_video(now, 1000, true, true, &mut viewers, &mut pacer);
        assert_eq!(viewers["v-roc"].video_seq, seq_at_guard);
        assert!(viewers["v-roc"].awaiting_keyframe);

        // After probe interval, a full multi-packet keyframe probe is forwarded cleanly.
        now += VIDEO_ROC_PROBE_INTERVAL;
        send_video(now, 2000, true, false, &mut viewers, &mut pacer);
        send_video(now, 2000, false, true, &mut viewers, &mut pacer);
        assert_eq!(viewers["v-roc"].video_seq, seq_at_guard + 2);
        assert!(viewers["v-roc"].awaiting_keyframe);
        assert!(viewers["v-roc"].roc_probe_ts.is_none());

        // Subsequent P-frames stay suppressed while still unacked.
        send_video(now, 3000, false, true, &mut viewers, &mut pacer);
        assert_eq!(viewers["v-roc"].video_seq, seq_at_guard + 2);

        // Above keyframe probe cap, only a single-packet fallback probe is sent after fallback interval.
        viewers.get_mut("v-roc").unwrap().video_seq = 100_000 + VIDEO_ROC_KEYFRAME_PROBE_CAP;
        now += VIDEO_ROC_FALLBACK_PROBE_INTERVAL;
        send_video(now, 4000, true, false, &mut viewers, &mut pacer);
        send_video(now, 4000, false, true, &mut viewers, &mut pacer);
        assert_eq!(
            viewers["v-roc"].video_seq,
            100_000 + VIDEO_ROC_KEYFRAME_PROBE_CAP + 1
        );

        // At hard cap (< 32,768), no video packet is sent at all so ROC can never wrap past 2^15.
        viewers.get_mut("v-roc").unwrap().video_seq = 100_000 + VIDEO_ROC_HARD_CAP;
        now += VIDEO_ROC_FALLBACK_PROBE_INTERVAL;
        send_video(now, 5000, true, true, &mut viewers, &mut pacer);
        assert_eq!(viewers["v-roc"].video_seq, 100_000 + VIDEO_ROC_HARD_CAP);

        // Once RTCP RR acknowledges packets, normal forwarding resumes on the next keyframe.
        let v = viewers.get_mut("v-roc").unwrap();
        v.video_acked_seq = v.video_seq - 1;
        send_video(now, 6000, false, true, &mut viewers, &mut pacer);
        assert!(viewers["v-roc"].awaiting_keyframe);
        send_video(now, 7000, true, true, &mut viewers, &mut pacer);
        assert!(!viewers["v-roc"].awaiting_keyframe);
        assert_eq!(viewers["v-roc"].video_seq, 100_000 + VIDEO_ROC_HARD_CAP + 1);
    }
}
