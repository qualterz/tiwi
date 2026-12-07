pub mod metrics;
#[doc(hidden)]
pub mod net;
pub mod packetize;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self as std_mpsc, RecvTimeoutError, TryRecvError, TrySendError};
use std::time::{Duration, Instant};

use str0m::change::SdpOffer;
use str0m::channel::ChannelId;
use str0m::config::DtlsCert;
use str0m::crypto as str0m_crypto;
use str0m::format::{Codec, CodecConfig, FormatParams, PayloadParams};
#[cfg(feature = "whip")]
use str0m::media::KeyframeRequestKind;
use str0m::media::{Frequency, MediaKind, Mid, Pt};
use str0m::net::{Protocol, Receive};
#[cfg(feature = "whip")]
use str0m::rtp::Ssrc;
use str0m::rtp::{RtpWrite, SeqNo};
use str0m::{Event, IceConnectionState, Input, Output, Rtc, RtcConfig};
#[cfg(feature = "whip")]
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, error, info, trace, warn};

use self::metrics::{
    MetricsRollup, MetricsSnapshot, MetricsWriter, RelayMetrics, ShardCounters, is_viewer_congested,
};
#[cfg(feature = "whip")]
use self::net::bind_ingest_udp;
use self::net::{
    BoundCandidates, bind_shard_udp, from_socket_addr, gather_all_candidates,
    refresh_srflx_on_idle, to_socket_addr,
};
use self::packetize::{DirectVideoConfig, EncodedFrame, FramePacketizer};
use crate::RelayConfig;
use crate::chat::{CHAT_CHANNEL_LABEL, ChatEvent, ChatOut, run_chat_hub};
use crate::signal::{SignalEvent, ViewerOffer};
#[cfg(feature = "whip")]
use crate::whip::{WhipAccepted, WhipCommand, WhipError};

/// Commands accepted by the direct-frame relay ingest (`run_direct`).
#[derive(Debug)]
pub enum DirectCommand {
    Start {
        video: DirectVideoConfig,
        run_ts: String,
    },
    Frame(EncodedFrame),
    Stop {
        done: Option<oneshot::Sender<()>>,
    },
}

const PLAYER_CHANNEL_LABEL: &str = "player";
const VIEWER_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(20);
#[cfg(feature = "whip")]
const INGEST_SILENCE_TIMEOUT: Duration = Duration::from_secs(15);
#[cfg(feature = "whip")]
const PLI_COOLDOWN: Duration = Duration::from_secs(1);
#[cfg(feature = "whip")]
const PLI_CONNECT_COOLDOWN: Duration = Duration::from_millis(500);
const STUN_REFRESH_AGE: Duration = Duration::from_secs(20);
const METRICS_INTERVAL: Duration = Duration::from_secs(1);
const STDOUT_ROLLUP_TICKS: usize = 5;
pub(crate) const RTX_CACHE_PACKETS: usize = 2048;
pub(crate) const RTX_CACHE_AGE: Duration = Duration::from_secs(3);
pub(crate) const RTX_RATIO_CAP: f32 = 0.30;
const PACER_MIN_BURST_BYTES: f64 = 4.0 * 1024.0;
const PACER_MAX_BURST_BYTES: f64 = 256.0 * 1024.0;
const PACER_BURST_WINDOW_SECS: f64 = 0.0015;
const PACER_DRAIN_BURST_WINDOW_SECS: f64 = 0.006;
const PACER_MIN_RATE_BPS: f64 = 2_500_000.0 / 8.0;
const PACER_MAX_RATE_BPS: f64 = 1_200_000_000.0 / 8.0;
const PACER_RATE_MULTIPLIER: f64 = 1.15;
const PACER_RATE_WINDOW_SECS: f64 = 0.25;
const PACER_DRAIN_BOOST_DELAY_SECS: f64 = 0.12;
const PACER_CONGESTED_TIGHTEN_MAX_DELAY_SECS: f64 = 0.06;
const PACER_MIN_QUEUE: usize = 1024;
const PACER_MAX_QUEUE: usize = 32768;
const PACER_QUEUE_PER_VIEWER: usize = 1024;
const SHARD_CHANNEL_CAP: usize = 2048;
const MAX_UDP_BATCH: usize = 64;
const MAX_SHARD_BATCH: usize = 64;
const SHARD_UDP_POLL_CAP: Duration = Duration::from_millis(2);

#[cfg(feature = "whip")]
struct IngestSession {
    id: String,
    rtc: Rtc,
    next_timeout: Instant,
    video_mid: Option<Mid>,
    audio_mid: Option<Mid>,
    video_spec: Option<(Codec, FormatParams)>,
    video_pt: Option<Pt>,
    audio_pt: Option<Pt>,
    video_ssrc: Option<Ssrc>,
    connected: bool,
    last_media_at: Option<Instant>,
    last_pli_at: Option<Instant>,
    metrics_rollup: MetricsRollup,
}

#[doc(hidden)]
pub trait UdpTransport {
    fn send_to(&self, buf: &[u8], addr: SocketAddr) -> std::io::Result<usize>;
    fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)>;
}

impl UdpTransport for std::net::UdpSocket {
    #[inline]
    fn send_to(&self, buf: &[u8], addr: SocketAddr) -> std::io::Result<usize> {
        std::net::UdpSocket::send_to(self, buf, addr)
    }

    #[inline]
    fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        std::net::UdpSocket::recv_from(self, buf)
    }
}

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
    pub(crate) audio_seq: u64,
    pub(crate) rtx_configured: bool,
    pub last_rtt: Option<Duration>,
    pub min_rtt: Option<Duration>,
    pub last_loss: Option<f32>,
    pub(crate) rtx_enabled: bool,
    /// Symmetric NAT rebind latch: `(original_str0m_dest, current_nat_source)` once connected.
    latched_addr: Option<(SocketAddr, SocketAddr)>,
    pub media_paused: bool,
    pub awaiting_keyframe: bool,
    pub(crate) chat_channel: Option<ChannelId>,
    pub(crate) player_channel: Option<ChannelId>,
    pub(crate) player_stats_sent: bool,
    pub(crate) chat_tx: Option<mpsc::Sender<ChatEvent>>,
}

/// RFC 7983 / RFC 5761 packet classification: STUN (0..=3), ZRTP (16..=19), DTLS (20..=63),
/// and RTCP (128..=191 with PT 192..=207, disjoint from WebRTC RTP PTs 35..=63 and 80..=127)
/// bypass the media pacer so handshakes, keepalives, and feedback are never head-of-line
/// blocked, while all SRTP media stays strictly ordered per SSRC.
#[inline]
fn is_control_packet(payload: &[u8]) -> bool {
    let Some(&b0) = payload.first() else {
        return true;
    };
    match b0 {
        0..=63 => true,
        128..=191 => payload.get(1).is_some_and(|&pt| (192..=207).contains(&pt)),
        _ => false,
    }
}

#[cfg(feature = "dst")]
#[doc(hidden)]
pub struct PacerStats {
    pub queued_bytes: usize,
    pub queue_len: usize,
    pub priority_len: usize,
    pub rate_bps: f64,
    pub max_queue: usize,
    pub congested: bool,
}

/// Shard-level leaky-bucket UDP pacer shared across all viewers on a shard.
/// Because `fanout_rtp_shard` enqueues one packet across all viewers before moving to the next
/// packet, a single shard queue naturally interleaves viewers and bounds the aggregate burst
/// (preventing lockstep overflows of ISP token-bucket policers).
#[doc(hidden)]
pub struct ShardPacer {
    priority_queue: VecDeque<(SocketAddr, Vec<u8>)>,
    queue: VecDeque<(SocketAddr, Vec<u8>)>,
    queued_bytes: usize,
    tokens: f64,
    last_refill: Instant,
    rate_bps: f64,
    rate_initialized: bool,
    high_rate_streak: u8,
    window_start: Instant,
    window_bytes: usize,
    viewer_count: usize,
    max_queue: usize,
    congested: bool,
}

impl ShardPacer {
    pub fn new(now: Instant) -> Self {
        Self {
            priority_queue: VecDeque::new(),
            queue: VecDeque::new(),
            queued_bytes: 0,
            tokens: PACER_MIN_BURST_BYTES,
            last_refill: now,
            rate_bps: PACER_MIN_RATE_BPS,
            rate_initialized: false,
            high_rate_streak: 0,
            window_start: now,
            window_bytes: 0,
            viewer_count: 0,
            max_queue: PACER_MIN_QUEUE,
            congested: false,
        }
    }

    fn is_empty(&self) -> bool {
        self.priority_queue.is_empty() && self.queue.is_empty()
    }

    pub(crate) fn set_viewer_count(&mut self, viewers: usize) {
        self.max_queue = viewers
            .saturating_mul(PACER_QUEUE_PER_VIEWER)
            .clamp(PACER_MIN_QUEUE, PACER_MAX_QUEUE);
        if viewers == 0 {
            self.priority_queue.clear();
            self.queue.clear();
            self.queued_bytes = 0;
            self.tokens = PACER_MIN_BURST_BYTES;
            self.rate_initialized = false;
            self.high_rate_streak = 0;
            self.rate_bps = PACER_MIN_RATE_BPS;
            self.window_bytes = 0;
            self.congested = false;
        } else if (self.rate_initialized || self.rate_bps > PACER_MIN_RATE_BPS)
            && self.viewer_count > 0
            && viewers != self.viewer_count
        {
            let scale = viewers as f64 / self.viewer_count as f64;
            self.rate_bps = (self.rate_bps * scale).clamp(PACER_MIN_RATE_BPS, PACER_MAX_RATE_BPS);
        }
        self.viewer_count = viewers;
    }

    pub(crate) fn seed_ingest_bps(&mut self, ingest_bps: u64) {
        if self.viewer_count == 0 || ingest_bps == 0 || self.rate_initialized {
            return;
        }
        let target = (ingest_bps as f64 * self.viewer_count as f64 * PACER_RATE_MULTIPLIER)
            .clamp(PACER_MIN_RATE_BPS, PACER_MAX_RATE_BPS);
        if target > self.rate_bps {
            self.rate_bps = target;
            self.rate_initialized = true;
        }
    }

    pub fn drop_dest(&mut self, dest: SocketAddr) {
        let mut removed = 0usize;
        self.priority_queue.retain(|(d, data)| {
            if *d == dest {
                removed += data.len();
                false
            } else {
                true
            }
        });
        self.queue.retain(|(d, data)| {
            if *d == dest {
                removed += data.len();
                false
            } else {
                true
            }
        });
        self.queued_bytes = self.queued_bytes.saturating_sub(removed);
    }

    pub fn set_congested(&mut self, congested: bool) {
        self.congested = congested;
    }

    #[cfg(feature = "dst")]
    pub fn snapshot_stats(&self) -> PacerStats {
        PacerStats {
            queued_bytes: self.queued_bytes,
            queue_len: self.queue.len(),
            priority_len: self.priority_queue.len(),
            rate_bps: self.rate_bps,
            max_queue: self.max_queue,
            congested: self.congested,
        }
    }

    fn queue_delay_secs(&self) -> f64 {
        self.queued_bytes as f64 / self.rate_bps.max(PACER_MIN_RATE_BPS)
    }

    fn effective_rate_bps(&self) -> f64 {
        let queued = self.queue.len() + self.priority_queue.len();
        let delay = self.queue_delay_secs();
        if delay >= PACER_DRAIN_BOOST_DELAY_SECS || queued >= (self.max_queue * 3) / 4 {
            (self.rate_bps * 1.25).min(PACER_MAX_RATE_BPS)
        } else if self.congested
            && delay < PACER_CONGESTED_TIGHTEN_MAX_DELAY_SECS
            && queued < self.max_queue / 2
        {
            (self.rate_bps / PACER_RATE_MULTIPLIER * 1.08)
                .clamp(PACER_MIN_RATE_BPS, PACER_MAX_RATE_BPS)
        } else {
            self.rate_bps
        }
    }

    /// Burst bucket scales to ~1.5ms of current pacing rate (clamped to 4–256 KB) when idle
    /// so low-rate streams stay well under 16 KB ISP policers and high-rate shards under 2.5ms
    /// policers. While actively draining a queued backlog, allow up to 6ms of earned catch-up
    /// tokens so Windows `recv_timeout` timer jitter never discards pacing credit and starves
    /// high-bitrate streams.
    fn burst_bytes(&self) -> f64 {
        let window = if self.is_empty() {
            PACER_BURST_WINDOW_SECS
        } else {
            PACER_DRAIN_BURST_WINDOW_SECS
        };
        (self.effective_rate_bps() * window).clamp(PACER_MIN_BURST_BYTES, PACER_MAX_BURST_BYTES)
    }

    fn refill(&mut self, now: Instant) {
        let dt = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.last_refill = now;
        let cap = self.burst_bytes();
        self.tokens = (self.tokens + dt * self.effective_rate_bps()).min(cap);
    }

    fn record_rate(&mut self, now: Instant, bytes: usize) {
        let mut elapsed = now
            .saturating_duration_since(self.window_start)
            .as_secs_f64();
        if self.window_bytes == 0 && elapsed > 0.05 {
            self.window_start = now;
            elapsed = 0.0;
        }
        self.window_bytes += bytes;
        // Fast cold-start lift at 50ms so high-bitrate streams don't stall behind the 2.5 Mbps
        // floor on their initial keyframe. Factor 0.45 maps a 50ms window with 1x 6x-keyframe +
        // 3 P-frames (~3x avg) to ~1.35x steady rate (above stream rate, below 80%-loaded uplink).
        // After initialization, 0.35 stays below a 60fps 6x keyframe (2.67 * 0.35 = 0.93 < 1.15)
        // so steady keyframes never spike, while large bitrate step-ups still react within 50ms.
        if elapsed >= 0.05 && self.window_bytes >= 8_192 {
            let observed_bps = self.window_bytes as f64 / elapsed;
            let factor = if self.rate_initialized { 0.35 } else { 0.45 };
            let lift = (observed_bps * factor).clamp(PACER_MIN_RATE_BPS, PACER_MAX_RATE_BPS);
            if lift > self.rate_bps {
                self.rate_bps = lift;
            }
        }
        // Smooth 250ms EMA so single large keyframes (even 10-12x) are averaged instead of
        // spiking egress rate above ISP FIFO / token-bucket policer ceilings, while genuine
        // cold starts or sustained bitrate step-ups (>1.5x for 2 consecutive windows) jump
        // immediately to avoid queue buildup.
        if elapsed >= PACER_RATE_WINDOW_SECS {
            if self.window_bytes >= 8_192 {
                let observed_bps = self.window_bytes as f64 / elapsed;
                let target = (observed_bps * PACER_RATE_MULTIPLIER)
                    .clamp(PACER_MIN_RATE_BPS, PACER_MAX_RATE_BPS);
                if target > self.rate_bps * 1.5 {
                    self.high_rate_streak = self.high_rate_streak.saturating_add(1);
                } else {
                    self.high_rate_streak = 0;
                }
                if !self.rate_initialized
                    || self.high_rate_streak >= 2
                    || (target > self.rate_bps
                        && (self.queue.len() >= self.max_queue / 2
                            || self.queue_delay_secs() >= PACER_DRAIN_BOOST_DELAY_SECS))
                {
                    self.rate_bps = target;
                    self.rate_initialized = true;
                    self.high_rate_streak = 0;
                } else if target > self.rate_bps {
                    self.rate_bps = 0.35 * target + 0.65 * self.rate_bps;
                } else {
                    self.rate_bps = 0.25 * target + 0.75 * self.rate_bps;
                }
            } else {
                self.high_rate_streak = 0;
            }
            self.window_start = now;
            self.window_bytes = 0;
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn send_or_enqueue<S: UdpTransport>(
        &mut self,
        now: Instant,
        dest: SocketAddr,
        payload: &[u8],
        priority: bool,
        socket: &S,
        is_dual_stack: bool,
        counters: &ShardCounters,
    ) {
        if is_control_packet(payload) {
            if let Err(e) = socket.send_to(payload, to_socket_addr(dest, is_dual_stack)) {
                counters.record_send_error();
                trace!(err = %e, "Viewer UDP send_to error");
            }
            return;
        }

        self.record_rate(now, payload.len());
        self.refill(now);

        let cost = payload.len() as f64;
        let can_send_now = if priority {
            self.priority_queue.is_empty()
        } else {
            self.is_empty()
        };
        if can_send_now && self.tokens >= cost {
            match socket.send_to(payload, to_socket_addr(dest, is_dual_stack)) {
                Ok(_) => {
                    self.tokens -= cost;
                    counters.record_out(payload.len());
                    return;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    // Fall through to enqueue so the packet is retried on the next flush.
                }
                Err(e) => {
                    self.tokens -= cost;
                    counters.record_send_error();
                    trace!(err = %e, "Viewer UDP send_to error");
                    return;
                }
            }
        }

        let target_queue = if priority {
            &mut self.priority_queue
        } else {
            &mut self.queue
        };
        if target_queue.len() >= self.max_queue {
            counters.record_pacer_drop();
        } else {
            target_queue.push_back((dest, payload.to_vec()));
            self.queued_bytes += payload.len();
        }
        self.flush(now, socket, is_dual_stack, counters);
    }

    pub(crate) fn flush<S: UdpTransport>(
        &mut self,
        now: Instant,
        socket: &S,
        is_dual_stack: bool,
        counters: &ShardCounters,
    ) {
        if self.is_empty() {
            return;
        }
        self.refill(now);
        for q in [&mut self.priority_queue, &mut self.queue] {
            while let Some((dest, data)) = q.front() {
                let cost = data.len() as f64;
                if self.tokens < cost {
                    return;
                }
                match socket.send_to(data, to_socket_addr(*dest, is_dual_stack)) {
                    Ok(_) => {
                        let len = data.len();
                        self.tokens -= cost;
                        counters.record_out(len);
                        q.pop_front();
                        self.queued_bytes = self.queued_bytes.saturating_sub(len);
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        return;
                    }
                    Err(e) => {
                        let len = data.len();
                        self.tokens -= cost;
                        q.pop_front();
                        self.queued_bytes = self.queued_bytes.saturating_sub(len);
                        counters.record_send_error();
                        trace!(err = %e, "Viewer UDP send_to error");
                    }
                }
            }
        }
    }

    pub(crate) fn next_deadline(&self, now: Instant) -> Option<Instant> {
        let (_, data) = self.priority_queue.front().or_else(|| self.queue.front())?;
        let deficit = (data.len() as f64 - self.tokens).max(0.0);
        Some(now + Duration::from_secs_f64(deficit / self.effective_rate_bps()))
    }
}

#[doc(hidden)]
pub struct SharedRtp {
    pub(crate) is_video: bool,
    pub(crate) is_keyframe_start: bool,
    pub timestamp: u32,
    pub(crate) wall_time: Instant,
    pub(crate) marker: bool,
    pub payload: Arc<[u8]>,
}

enum ShardMsg {
    Rtp(Arc<SharedRtp>),
    AddViewer {
        viewer_id: String,
        sdp: String,
        paused: bool,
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

struct ShardHandle {
    tx: std_mpsc::SyncSender<ShardMsg>,
    counters: Arc<ShardCounters>,
    handle: Option<std::thread::JoinHandle<()>>,
}

fn compute_shard_count(max_peers: usize) -> usize {
    let mut shard_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2);
    if max_peers > 0 {
        shard_count = shard_count.min(max_peers);
    }
    shard_count.clamp(1, 32)
}

fn spawn_egress_shards(
    gathered: impl Iterator<Item = (tokio::net::UdpSocket, BoundCandidates)>,
    shard_count: usize,
    pli_tx: &mpsc::Sender<()>,
    dtls_cert: &Option<DtlsCert>,
    chat_tx: &mpsc::Sender<ChatEvent>,
) -> Option<Vec<ShardHandle>> {
    let mut shards: Vec<ShardHandle> = Vec::with_capacity(shard_count);
    for (shard_id, (shard_tokio_sock, shard_bound)) in gathered.enumerate() {
        let shard_socket = match shard_tokio_sock.into_std() {
            Ok(s) => s,
            Err(e) => {
                error!(shard = shard_id, err = %e, "Failed to convert shard UDP socket");
                return None;
            }
        };
        let (tx, rx) = std_mpsc::sync_channel::<ShardMsg>(SHARD_CHANNEL_CAP);
        let counters = Arc::new(ShardCounters::new());
        let shard_counters = Arc::clone(&counters);
        let shard_pli_tx = pli_tx.clone();
        let shard_cert = dtls_cert.clone();
        let shard_chat_tx = chat_tx.clone();
        let shard = EgressShard {
            shard_id,
            socket: shard_socket,
            bound: shard_bound,
            counters: shard_counters,
            pli_tx: shard_pli_tx,
            dtls_cert: shard_cert,
            chat_tx: shard_chat_tx,
            viewers: BTreeMap::new(),
            addr_to_viewer: HashMap::new(),
            pacer: ShardPacer::new(Instant::now()),
            udp_buf: vec![0u8; 2048],
            congested: false,
            stream_started_at: None,
            total_viewers: 0,
        };
        let handle = std::thread::Builder::new()
            .name(format!("tiwi-egress-{shard_id}"))
            .spawn(move || shard.run(rx))
            .expect("failed to spawn egress shard thread");
        shards.push(ShardHandle {
            tx,
            counters,
            handle: Some(handle),
        });
    }
    Some(shards)
}

fn spawn_chat_hub(
    chat_rx: mpsc::Receiver<ChatEvent>,
    shards: &[ShardHandle],
) -> tokio::task::JoinHandle<()> {
    let shard_txs: Vec<std_mpsc::SyncSender<ShardMsg>> =
        shards.iter().map(|s| s.tx.clone()).collect();
    tokio::spawn(run_chat_hub(chat_rx, move |out| match out {
        ChatOut::Broadcast(payload) => {
            for tx in &shard_txs {
                let _ = tx.try_send(ShardMsg::ChatBroadcast(Arc::clone(&payload)));
            }
        }
        ChatOut::Send { viewer_id, payload } => {
            for tx in &shard_txs {
                let _ = tx.try_send(ShardMsg::ChatSend {
                    viewer_id: viewer_id.clone(),
                    payload: Arc::clone(&payload),
                });
            }
        }
    }))
}

fn shutdown_shards(shards: &mut [ShardHandle], metrics_writer: &mut Option<MetricsWriter>) {
    for shard in shards.iter_mut() {
        let _ = shard.tx.send(ShardMsg::Shutdown);
    }
    for shard in shards.iter_mut() {
        if let Some(h) = shard.handle.take() {
            let _ = h.join();
        }
    }
    if let Some(writer) = metrics_writer.take() {
        writer.finish();
    }
}

#[allow(clippy::too_many_arguments)]
fn tick_metrics_interval(
    now: Instant,
    codec: String,
    shards: &[ShardHandle],
    metrics: &mut RelayMetrics,
    metrics_writer: &mut Option<MetricsWriter>,
    status_tx: &watch::Sender<Option<MetricsSnapshot>>,
    metrics_rollup: &mut MetricsRollup,
) {
    let elapsed = now.duration_since(metrics.last_tick);
    metrics.last_tick = now;

    let mut total_viewers = 0usize;
    let mut total_out_bytes = 0u64;
    let mut total_out_pkts = 0u64;
    let mut total_shard_drops = 0u64;
    let mut total_pacer_drops = 0u64;
    let mut total_send_errors = 0u64;
    let mut total_chan_drops = 0u64;
    let mut total_connected = 0usize;
    let mut total_congested = 0usize;
    let mut max_rtt: Option<Duration> = None;
    let mut max_rtt_delta: Option<Duration> = None;
    let mut max_loss: Option<f32> = None;

    for shard in shards {
        total_viewers += shard.counters.viewers.load(Ordering::Relaxed);
        let (bytes, pkts, drops, rtt, rtt_delta, loss, connected, congested) =
            shard.counters.take_interval();
        let (pacer_drops, send_errors, chan_drops) = shard.counters.take_drop_breakdown();
        total_out_bytes += bytes;
        total_out_pkts += pkts;
        total_shard_drops += drops;
        total_pacer_drops += pacer_drops;
        total_send_errors += send_errors;
        total_chan_drops += chan_drops;
        total_connected += connected;
        total_congested += congested;
        max_rtt = match (max_rtt, rtt) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        max_rtt_delta = match (max_rtt_delta, rtt_delta) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        max_loss = match (max_loss, loss) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
    }

    if let Some(congested) = metrics.update_congestion(now, total_connected, total_congested) {
        warn!(congested, "Uplink congestion state changed");
        for shard in shards {
            let _ = shard.tx.try_send(ShardMsg::SetCongested(congested));
        }
    }

    if metrics.last_broadcast_viewers != Some(total_connected) {
        metrics.last_broadcast_viewers = Some(total_connected);
        for shard in shards {
            let _ = shard.tx.try_send(ShardMsg::ViewerCount(total_connected));
        }
    }

    if total_shard_drops > 0 {
        let other_drops = total_shard_drops
            .saturating_sub(total_pacer_drops + total_send_errors + total_chan_drops);
        warn!(
            udp_drops = total_shard_drops,
            pacer_queue = total_pacer_drops,
            socket_send = total_send_errors,
            shard_chan = total_chan_drops,
            other = other_drops,
            "UDP packets dropped"
        );
    }

    let snap = metrics.take_snapshot(
        elapsed,
        codec,
        total_viewers,
        total_out_bytes,
        total_out_pkts,
        total_shard_drops,
        max_rtt,
        max_rtt_delta,
        max_loss,
    );

    let ingest_bps = ((snap.in_kbps * 1_000.0 / 8.0).max(0.0)) as u64;
    for shard in shards {
        shard
            .counters
            .ingest_bps
            .store(ingest_bps, Ordering::Relaxed);
    }

    if let Some(writer) = metrics_writer.as_mut() {
        writer.write(&snap);
    }
    status_tx.send_replace(Some(snap.clone()));

    if let Some(rollup) = metrics_rollup.push(&snap) {
        debug!(
            codec = %rollup.codec,
            viewers = rollup.viewers,
            in_kbps = format_args!("{:.0}", rollup.in_kbps),
            out_kbps = format_args!("{:.0}", rollup.out_kbps),
            in_pps = rollup.in_pps,
            out_pps = rollup.out_pps,
            rtt_ms = rollup.rtt_ms,
            rtt_delta_ms = rollup.rtt_delta_ms,
            loss_pct = format_args!("{:.1}", rollup.loss_pct),
            pli = rollup.pli,
            udp_drops = rollup.udp_drops,
            offers_rejected = rollup.offers_rejected,
            congested = rollup.congested,
            "Stream metrics"
        );
    }
}

fn fanout_shared_rtp(pkt: SharedRtp, shards: &[ShardHandle]) {
    let mut pkt = Some(pkt);
    let mut shared: Option<Arc<SharedRtp>> = None;
    for shard in shards {
        if shard.counters.connected_viewers.load(Ordering::Relaxed) == 0 {
            continue;
        }
        let pkt_arc = shared.get_or_insert_with(|| Arc::new(pkt.take().expect("shared rtp")));
        if let Err(TrySendError::Full(_)) = shard.tx.try_send(ShardMsg::Rtp(Arc::clone(pkt_arc))) {
            shard.counters.record_chan_drop();
        }
    }
}

/// Runs the relay with direct encoded frames pushed from an embedded producer (e.g. OBS plugin),
/// bypassing WHIP HTTP/DTLS ingest while reusing the exact same sharded WebRTC egress engine.
pub async fn run_direct(
    config: RelayConfig,
    status_tx: watch::Sender<Option<MetricsSnapshot>>,
    mut direct_rx: mpsc::Receiver<DirectCommand>,
    mut offer_rx: mpsc::Receiver<ViewerOffer>,
    signal_tx: mpsc::Sender<SignalEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let shard_count = compute_shard_count(config.max_peers);
    let mut shard_sockets = Vec::with_capacity(shard_count);

    for shard_id in 0..shard_count {
        let port = if config.media_port == 0 {
            0
        } else {
            match config.media_port.checked_add(shard_id as u16) {
                Some(p) => p,
                None => {
                    error!(
                        media_port = config.media_port,
                        shard = shard_id,
                        "Media port range overflow"
                    );
                    return;
                }
            }
        };
        match bind_shard_udp(port) {
            Ok(s) => shard_sockets.push(s),
            Err(e) => {
                error!(port, shard = shard_id, err = %e, "Failed to bind shard UDP socket");
                return;
            }
        }
    }

    let gathered = gather_all_candidates(shard_sockets, &config).await;
    let dtls_cert = str0m_crypto::from_feature_flags()
        .dtls_provider
        .generate_certificate();

    let (pli_tx, mut pli_rx) = mpsc::channel::<()>(64);
    let (chat_tx, chat_rx) = mpsc::channel::<ChatEvent>(256);
    let Some(mut shards) = spawn_egress_shards(
        gathered.into_iter(),
        shard_count,
        &pli_tx,
        &dtls_cert,
        &chat_tx,
    ) else {
        return;
    };
    let _chat_task = spawn_chat_hub(chat_rx, &shards);

    info!(shards = shard_count, "Direct media relay ready");

    let mut packetizer: Option<FramePacketizer> = None;
    let mut metrics_writer: Option<MetricsWriter> = None;
    let mut metrics = RelayMetrics::new(Instant::now());
    let mut metrics_rollup = MetricsRollup::new(STDOUT_ROLLUP_TICKS);
    let mut rtp_scratch: Vec<SharedRtp> = Vec::with_capacity(16);

    loop {
        let now = Instant::now();
        let next_tick = metrics.last_tick + METRICS_INTERVAL;
        let sleep_dur = next_tick
            .saturating_duration_since(now)
            .min(Duration::from_millis(250));

        tokio::select! {
            biased;

            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    debug!("Direct media relay shutting down");
                    if packetizer.take().is_some() {
                        info!("Direct stream stopped");
                        for shard in &shards {
                            let _ = shard.tx.send(ShardMsg::ClearViewers);
                        }
                        metrics.reset_ingest();
                        let _ = chat_tx.try_send(ChatEvent::Reset);
                        let _ = signal_tx.try_send(SignalEvent::StreamStop);
                    }
                    shutdown_shards(&mut shards, &mut metrics_writer);
                    break;
                }
            }

            Some(cmd) = direct_rx.recv() => {
                match cmd {
                    DirectCommand::Start { video, run_ts } => {
                        if packetizer.is_some() {
                            for shard in &shards {
                                let _ = shard.tx.send(ShardMsg::ClearViewers);
                            }
                            metrics.reset_ingest();
                            let _ = chat_tx.try_send(ChatEvent::Reset);
                        }
                        if let Some(writer) = metrics_writer.take() {
                            writer.finish();
                        }
                        metrics_writer = config.logs_dir.as_deref().and_then(|dir| {
                            match MetricsWriter::open(dir, &run_ts) {
                                Ok(w) => Some(w),
                                Err(e) => {
                                    warn!(dir = %dir.display(), err = %e, "Could not open metrics file");
                                    None
                                }
                            }
                        });
                        let p = FramePacketizer::new(&video);
                        let (codec, _) = p.video_spec();
                        info!(codec = %codec, "Direct stream started");
                        let started_at = Instant::now();
                        packetizer = Some(p);
                        metrics.last_tick = started_at;
                        metrics_rollup = MetricsRollup::new(STDOUT_ROLLUP_TICKS);
                        for shard in &shards {
                            let _ = shard.tx.send(ShardMsg::StreamStarted(Some(started_at)));
                        }
                        let _ = signal_tx.try_send(SignalEvent::StreamStart);
                    }
                    DirectCommand::Frame(frame) => {
                        if let Some(p) = packetizer.as_mut() {
                            let wall_time = Instant::now();
                            metrics.record_in(frame.data.len());
                            p.packetize(&frame, wall_time, &mut rtp_scratch);
                            for pkt in rtp_scratch.drain(..) {
                                fanout_shared_rtp(pkt, &shards);
                            }
                        }
                    }
                    DirectCommand::Stop { done } => {
                        if packetizer.take().is_some() {
                            info!("Direct stream stopped");
                            for shard in &shards {
                                shard.counters.ingest_bps.store(0, Ordering::Relaxed);
                                let _ = shard.tx.send(ShardMsg::ClearViewers);
                                let _ = shard.tx.send(ShardMsg::StreamStarted(None));
                            }
                            metrics.reset_ingest();
                            let _ = chat_tx.try_send(ChatEvent::Reset);
                            let _ = signal_tx.try_send(SignalEvent::StreamStop);
                        }
                        if let Some(writer) = metrics_writer.take() {
                            writer.finish();
                        }
                        status_tx.send_replace(None);
                        if let Some(tx) = done {
                            let _ = tx.send(());
                        }
                    }
                }
            }

            Some(()) = pli_rx.recv() => {
                // Drain PLI notifications; direct OBS encoders rely on configured keyint_sec.
                while pli_rx.try_recv().is_ok() {}
                for s in &shards {
                    s.counters.force_pli.store(false, Ordering::Relaxed);
                }
            }

            Some(offer) = offer_rx.recv() => {
                let video_spec = packetizer.as_ref().map(FramePacketizer::video_spec);
                dispatch_viewer_offer_for(
                    offer,
                    &config,
                    packetizer.is_some(),
                    video_spec,
                    &shards,
                    &mut metrics,
                );
            }

            _ = tokio::time::sleep(sleep_dur) => {}
        }

        let now = Instant::now();
        if let Some(p) = packetizer.as_ref()
            && now.duration_since(metrics.last_tick) >= METRICS_INTERVAL
        {
            let codec = p.video_spec().0.to_string();
            tick_metrics_interval(
                now,
                codec,
                &shards,
                &mut metrics,
                &mut metrics_writer,
                &status_tx,
                &mut metrics_rollup,
            );
        } else if packetizer.is_none() && status_tx.borrow().is_some() {
            status_tx.send_replace(None);
        }
    }
}

#[cfg(feature = "whip")]
pub async fn run(
    config: RelayConfig,
    mut metrics_writer: Option<MetricsWriter>,
    status_tx: watch::Sender<Option<MetricsSnapshot>>,
    mut whip_rx: mpsc::Receiver<WhipCommand>,
    mut offer_rx: mpsc::Receiver<ViewerOffer>,
    signal_tx: mpsc::Sender<SignalEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let shard_count = compute_shard_count(config.max_peers);

    let ingest_socket = match bind_ingest_udp(config.media_port) {
        Ok(s) => s,
        Err(e) => {
            error!(err = %e, "Failed to bind ingest UDP socket");
            return;
        }
    };

    let mut all_sockets = Vec::with_capacity(1 + shard_count);
    all_sockets.push(ingest_socket);

    for shard_id in 0..shard_count {
        let port = if config.media_port == 0 {
            0
        } else {
            match config.media_port.checked_add(1 + shard_id as u16) {
                Some(p) => p,
                None => {
                    error!(
                        media_port = config.media_port,
                        shard = shard_id,
                        "Media port range overflow"
                    );
                    return;
                }
            }
        };
        match bind_shard_udp(port) {
            Ok(s) => all_sockets.push(s),
            Err(e) => {
                error!(port, shard = shard_id, err = %e, "Failed to bind shard UDP socket");
                return;
            }
        }
    }

    let mut gathered = gather_all_candidates(all_sockets, &config)
        .await
        .into_iter();
    let (socket, ingest_bound) = gathered.next().expect("ingest socket");

    let dtls_cert = str0m_crypto::from_feature_flags()
        .dtls_provider
        .generate_certificate();

    let (pli_tx, mut pli_rx) = mpsc::channel::<()>(64);
    let (chat_tx, chat_rx) = mpsc::channel::<ChatEvent>(256);
    let Some(mut shards) =
        spawn_egress_shards(gathered, shard_count, &pli_tx, &dtls_cert, &chat_tx)
    else {
        return;
    };
    let _chat_task = spawn_chat_hub(chat_rx, &shards);

    info!(
        media_port = ingest_bound.local_port,
        candidates = ingest_bound.candidates.len(),
        shards = shard_count,
        "Media relay ready"
    );

    let mut ingest: Option<IngestSession> = None;
    let mut metrics = RelayMetrics::new(Instant::now());
    let mut udp_buf = vec![0u8; 2048];
    let mut next_session_seq: u64 = 1;
    let pli_cooldown = PLI_COOLDOWN;

    loop {
        let now = Instant::now();
        let next_deadline = compute_ingest_deadline(now, ingest.as_ref(), metrics.last_tick);
        let sleep_dur = next_deadline
            .saturating_duration_since(now)
            .min(Duration::from_secs(1));

        tokio::select! {
            biased;

            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    debug!("Media relay shutting down");
                    if ingest.is_some() {
                        teardown_ingest(
                            &mut ingest,
                            &shards,
                            &socket,
                            ingest_bound.is_dual_stack,
                            &mut metrics,
                            &chat_tx,
                            &signal_tx,
                        );
                    }
                    for shard in &mut shards {
                        let _ = shard.tx.send(ShardMsg::Shutdown);
                    }
                    for shard in &mut shards {
                        if let Some(h) = shard.handle.take() {
                            let _ = h.join();
                        }
                    }
                    if let Some(writer) = metrics_writer.take() {
                        writer.finish();
                    }
                    break;
                }
            }

            recv = socket.recv_from(&mut udp_buf) => {
                match recv {
                    Ok((n, source)) => {
                        handle_ingest_udp(
                            &udp_buf[..n],
                            source,
                            &ingest_bound,
                            &mut ingest,
                            &shards,
                            &socket,
                            &mut metrics,
                            &signal_tx,
                        );
                        // Drain queued ingest UDP packets in a tight batch to amortize select! overhead.
                        for _ in 1..MAX_UDP_BATCH {
                            match socket.try_recv_from(&mut udp_buf) {
                                Ok((n, source)) => {
                                    handle_ingest_udp(
                                        &udp_buf[..n],
                                        source,
                                        &ingest_bound,
                                        &mut ingest,
                                        &shards,
                                        &socket,
                                        &mut metrics,
                                        &signal_tx,
                                    );
                                }
                                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                                Err(e) => {
                                    metrics.record_udp_drop();
                                    trace!(err = %e, "Ingest UDP try_recv_from error");
                                    break;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        metrics.record_udp_drop();
                        trace!(err = %e, "Ingest UDP recv_from error");
                    }
                }
            }

            Some(()) = pli_rx.recv() => {
                while pli_rx.try_recv().is_ok() {}
                // Newly connected viewers use a shorter cooldown so first-join gets a prompt
                // keyframe without letting simultaneous join bursts flood the encoder.
                let force = shards
                    .iter()
                    .fold(false, |acc, s| s.counters.force_pli.swap(false, Ordering::Relaxed) | acc);
                let cooldown = if force {
                    PLI_CONNECT_COOLDOWN
                } else {
                    pli_cooldown
                };
                if let Some(ing) = ingest.as_mut() {
                    request_ingest_keyframe(
                        ing,
                        &shards,
                        &socket,
                        ingest_bound.is_dual_stack,
                        &mut metrics,
                        &signal_tx,
                        Some(cooldown),
                    );
                }
            }

            Some(cmd) = whip_rx.recv() => {
                match cmd {
                    WhipCommand::Offer { sdp, reply } => {
                        let res = handle_whip_offer(
                            sdp,
                            &ingest_bound,
                            dtls_cert.as_ref(),
                            &mut next_session_seq,
                            &mut ingest,
                            &shards,
                            &mut metrics,
                            &socket,
                            &chat_tx,
                            &signal_tx,
                        );
                        let _ = reply.send(res);
                    }
                    WhipCommand::Delete { session_id, reply } => {
                        let matched = ingest.as_ref().is_some_and(|i| i.id == session_id);
                        if matched {
                            info!(session = %session_id, "WHIP ingest deleted");
                            teardown_ingest(
                                &mut ingest,
                                &shards,
                                &socket,
                                ingest_bound.is_dual_stack,
                                &mut metrics,
                                &chat_tx,
                                &signal_tx,
                            );
                        }
                        let _ = reply.send(matched);
                    }
                }
            }

            Some(offer) = offer_rx.recv() => {
                dispatch_viewer_offer(
                    offer,
                    &config,
                    ingest.as_ref(),
                    &shards,
                    &mut metrics,
                );
            }

            _ = tokio::time::sleep(sleep_dur) => {}
        }

        // Reap a closed ingest session immediately rather than waiting for the next timer tick.
        if ingest.as_ref().is_some_and(|i| !i.rtc.is_alive()) {
            teardown_ingest(
                &mut ingest,
                &shards,
                &socket,
                ingest_bound.is_dual_stack,
                &mut metrics,
                &chat_tx,
                &signal_tx,
            );
        }

        // Run ingest timers and 1s metrics tick outside `select!` so continuous UDP traffic
        // under `biased` cannot starve timeouts or metrics snapshots.
        let now = Instant::now();
        if now >= next_deadline {
            let mut ingest_dead = false;
            if let Some(ing) = ingest.as_mut() {
                if now >= ing.next_timeout {
                    if let Err(e) = ing.rtc.handle_input(Input::Timeout(now)) {
                        debug!(session = %ing.id, err = %e, "Ingest timeout error");
                    }
                    drain_ingest(
                        ing,
                        &shards,
                        &socket,
                        ingest_bound.is_dual_stack,
                        &mut metrics,
                        &signal_tx,
                    );
                }
                if !ing.rtc.is_alive() {
                    ingest_dead = true;
                } else if let Some(last) = ing.last_media_at
                    && now.duration_since(last) >= INGEST_SILENCE_TIMEOUT
                {
                    warn!(
                        session = %ing.id,
                        timeout_secs = INGEST_SILENCE_TIMEOUT.as_secs(),
                        "WHIP ingest media silence timeout"
                    );
                    ingest_dead = true;
                }
            }
            if ingest_dead {
                teardown_ingest(
                    &mut ingest,
                    &shards,
                    &socket,
                    ingest_bound.is_dual_stack,
                    &mut metrics,
                    &chat_tx,
                    &signal_tx,
                );
            }

            // 1s derivative metrics snapshot to JSONL file, folded into 5s stdout debug rollup.
            if let Some(ing) = ingest.as_mut()
                && now.duration_since(metrics.last_tick) >= METRICS_INTERVAL
            {
                let elapsed = now.duration_since(metrics.last_tick);
                metrics.last_tick = now;

                let mut total_viewers = 0usize;
                let mut total_out_bytes = 0u64;
                let mut total_out_pkts = 0u64;
                let mut total_shard_drops = 0u64;
                let mut total_connected = 0usize;
                let mut total_congested = 0usize;
                let mut max_rtt: Option<Duration> = None;
                let mut max_rtt_delta: Option<Duration> = None;
                let mut max_loss: Option<f32> = None;

                for shard in &shards {
                    total_viewers += shard.counters.viewers.load(Ordering::Relaxed);
                    let (bytes, pkts, drops, rtt, rtt_delta, loss, connected, congested) =
                        shard.counters.take_interval();
                    total_out_bytes += bytes;
                    total_out_pkts += pkts;
                    total_shard_drops += drops;
                    total_connected += connected;
                    total_congested += congested;
                    max_rtt = match (max_rtt, rtt) {
                        (Some(a), Some(b)) => Some(a.max(b)),
                        (a, b) => a.or(b),
                    };
                    max_rtt_delta = match (max_rtt_delta, rtt_delta) {
                        (Some(a), Some(b)) => Some(a.max(b)),
                        (a, b) => a.or(b),
                    };
                    max_loss = match (max_loss, loss) {
                        (Some(a), Some(b)) => Some(a.max(b)),
                        (a, b) => a.or(b),
                    };
                }

                if let Some(congested) =
                    metrics.update_congestion(now, total_connected, total_congested)
                {
                    warn!(congested, "Uplink congestion state changed");
                    for shard in &shards {
                        let _ = shard.tx.try_send(ShardMsg::SetCongested(congested));
                    }
                }

                if metrics.last_broadcast_viewers != Some(total_connected) {
                    metrics.last_broadcast_viewers = Some(total_connected);
                    for shard in &shards {
                        let _ = shard.tx.try_send(ShardMsg::ViewerCount(total_connected));
                    }
                }

                let codec = ing
                    .video_spec
                    .map(|(c, _)| c.to_string())
                    .unwrap_or_else(|| "pending".to_string());
                let snap = metrics.take_snapshot(
                    elapsed,
                    codec,
                    total_viewers,
                    total_out_bytes,
                    total_out_pkts,
                    total_shard_drops,
                    max_rtt,
                    max_rtt_delta,
                    max_loss,
                );

                if let Some(writer) = metrics_writer.as_mut() {
                    writer.write(&snap);
                }
                status_tx.send_replace(Some(snap.clone()));

                if let Some(rollup) = ing.metrics_rollup.push(&snap) {
                    debug!(
                        codec = %rollup.codec,
                        viewers = rollup.viewers,
                        in_kbps = format_args!("{:.0}", rollup.in_kbps),
                        out_kbps = format_args!("{:.0}", rollup.out_kbps),
                        in_pps = rollup.in_pps,
                        out_pps = rollup.out_pps,
                        rtt_ms = rollup.rtt_ms,
                        rtt_delta_ms = rollup.rtt_delta_ms,
                        loss_pct = format_args!("{:.1}", rollup.loss_pct),
                        pli = rollup.pli,
                        udp_drops = rollup.udp_drops,
                        offers_rejected = rollup.offers_rejected,
                        congested = rollup.congested,
                        "Stream metrics"
                    );
                }
            } else if ingest.is_none() && status_tx.borrow().is_some() {
                status_tx.send_replace(None);
            }
        }
    }
}

#[cfg(feature = "whip")]
#[allow(clippy::too_many_arguments)]
fn handle_ingest_udp(
    buf: &[u8],
    raw_source: SocketAddr,
    bound: &BoundCandidates,
    ingest: &mut Option<IngestSession>,
    shards: &[ShardHandle],
    socket: &UdpSocket,
    metrics: &mut RelayMetrics,
    signal_tx: &mpsc::Sender<SignalEvent>,
) {
    let Some(ing) = ingest.as_mut() else {
        return;
    };
    let source = from_socket_addr(raw_source);
    let dest = local_dest_for(source, bound);
    let Ok(receive) = Receive::new(Protocol::Udp, source, dest, buf) else {
        return;
    };
    let input = Input::Receive(Instant::now(), receive);
    if ing.rtc.accepts(&input) {
        if let Err(e) = ing.rtc.handle_input(input) {
            debug!(session = %ing.id, err = %e, "Ingest handle_input error");
        }
        drain_ingest(ing, shards, socket, bound.is_dual_stack, metrics, signal_tx);
    } else {
        trace!(addr = %source, bytes = buf.len(), "Ignored unmatched ingest UDP packet");
    }
}

#[inline]
fn local_dest_for(source: SocketAddr, bound: &BoundCandidates) -> SocketAddr {
    if source.is_ipv6() {
        bound.v6_host_addr.unwrap_or(bound.host_addr)
    } else if source.ip().is_loopback() {
        bound.loopback_addr
    } else {
        bound.host_addr
    }
}

#[cfg(feature = "whip")]
fn compute_ingest_deadline(
    now: Instant,
    ingest: Option<&IngestSession>,
    last_metrics_tick: Instant,
) -> Instant {
    let mut earliest = now + Duration::from_millis(250);
    if let Some(ing) = ingest {
        earliest = earliest.min(ing.next_timeout);
        earliest = earliest.min(last_metrics_tick + METRICS_INTERVAL);
    }
    earliest
}

#[cfg(feature = "whip")]
#[allow(clippy::too_many_arguments)]
fn handle_whip_offer(
    sdp: String,
    bound: &BoundCandidates,
    dtls_cert: Option<&DtlsCert>,
    next_session_seq: &mut u64,
    ingest: &mut Option<IngestSession>,
    shards: &[ShardHandle],
    metrics: &mut RelayMetrics,
    socket: &UdpSocket,
    chat_tx: &mpsc::Sender<ChatEvent>,
    signal_tx: &mpsc::Sender<SignalEvent>,
) -> Result<WhipAccepted, WhipError> {
    let offer = SdpOffer::from_sdp_string(&sdp)
        .map_err(|e| WhipError::BadRequest(format!("Invalid SDP offer: {e}")))?;

    let now = Instant::now();
    let mut rtc_cfg = RtcConfig::new()
        .set_rtp_mode(true)
        .set_stats_interval(Some(Duration::from_secs(1)));
    if let Some(cert) = dtls_cert {
        rtc_cfg = rtc_cfg.set_dtls_cert(cert.clone());
    }
    register_offer_av1_formats(rtc_cfg.codec_config(), &sdp);
    let mut rtc = rtc_cfg.build(now);

    for c in &bound.candidates {
        rtc.add_local_candidate(c.clone());
    }

    let answer = rtc
        .sdp_api()
        .accept_offer(offer)
        .map_err(|e| WhipError::BadRequest(format!("Failed to accept SDP offer: {e}")))?;

    let session_id = format!("s{}", *next_session_seq);
    *next_session_seq += 1;

    if let Some(prev) = ingest.as_ref() {
        info!(session = %prev.id, next = %session_id, "Replacing existing WHIP ingest");
        teardown_ingest(
            ingest,
            shards,
            socket,
            bound.is_dual_stack,
            metrics,
            chat_tx,
            signal_tx,
        );
    }

    metrics.last_tick = now;

    let mut session = IngestSession {
        id: session_id.clone(),
        rtc,
        next_timeout: now,
        video_mid: None,
        audio_mid: None,
        video_spec: None,
        video_pt: None,
        audio_pt: None,
        video_ssrc: None,
        connected: false,
        last_media_at: None,
        last_pli_at: None,
        metrics_rollup: MetricsRollup::new(STDOUT_ROLLUP_TICKS),
    };

    let _ = session.rtc.handle_input(Input::Timeout(now));
    drain_ingest(
        &mut session,
        shards,
        socket,
        bound.is_dual_stack,
        metrics,
        signal_tx,
    );

    debug!(session = %session_id, "WHIP ingest offer accepted");
    *ingest = Some(session);

    Ok(WhipAccepted {
        session_id,
        answer_sdp: answer.to_sdp_string(),
    })
}

#[cfg(feature = "whip")]
fn dispatch_viewer_offer(
    offer: ViewerOffer,
    config: &RelayConfig,
    ingest: Option<&IngestSession>,
    shards: &[ShardHandle],
    metrics: &mut RelayMetrics,
) {
    let connected = ingest.is_some_and(|i| i.connected);
    let video_spec = ingest.and_then(|i| i.video_spec);
    dispatch_viewer_offer_for(offer, config, connected, video_spec, shards, metrics);
}

fn dispatch_viewer_offer_for(
    offer: ViewerOffer,
    config: &RelayConfig,
    stream_connected: bool,
    video_spec: Option<(Codec, FormatParams)>,
    shards: &[ShardHandle],
    metrics: &mut RelayMetrics,
) {
    if !stream_connected {
        metrics.record_offer_rejected();
        let _ = offer.reply.send(Err("No active stream".to_string()));
        return;
    }

    if metrics.congested {
        metrics.record_offer_rejected();
        let _ = offer.reply.send(Err("Host uplink congested".to_string()));
        return;
    }

    let total_viewers: usize = shards
        .iter()
        .map(|s| s.counters.viewers.load(Ordering::Relaxed))
        .sum();

    if config.max_peers > 0 && total_viewers >= config.max_peers {
        metrics.record_offer_rejected();
        let _ = offer
            .reply
            .send(Err(format!("Max peers reached ({})", config.max_peers)));
        return;
    }

    let now = Instant::now();
    if config.max_uplink_mbps > 0.0 {
        let in_kbps = metrics.in_kbps(now);
        let projected_mbps = (in_kbps * (total_viewers + 1) as f64) / 1000.0;
        if projected_mbps > config.max_uplink_mbps {
            metrics.record_offer_rejected();
            let _ = offer.reply.send(Err(format!(
                "Uplink cap reached ({projected_mbps:.1} > {:.1} Mbps)",
                config.max_uplink_mbps
            )));
            return;
        }
    }

    // Pick the least-loaded egress shard and pre-increment its viewer count so bursts
    // of simultaneous offers still respect max_peers accurately.
    let target = shards
        .iter()
        .min_by_key(|s| s.counters.viewers.load(Ordering::Relaxed))
        .expect("at least one egress shard");

    target.counters.viewers.fetch_add(1, Ordering::Relaxed);
    let msg = ShardMsg::AddViewer {
        viewer_id: offer.viewer_id,
        sdp: offer.sdp,
        paused: offer.paused,
        video_spec,
        reply: offer.reply,
    };

    if let Err(err) = target.tx.try_send(msg) {
        target.counters.viewers.fetch_sub(1, Ordering::Relaxed);
        metrics.record_offer_rejected();
        let reply = match err {
            TrySendError::Full(ShardMsg::AddViewer { reply, .. })
            | TrySendError::Disconnected(ShardMsg::AddViewer { reply, .. }) => Some(reply),
            _ => None,
        };
        if let Some(r) = reply {
            let _ = r.send(Err("Relay shard busy".to_string()));
        }
    }
}

#[cfg(feature = "whip")]
fn drain_ingest(
    ing: &mut IngestSession,
    shards: &[ShardHandle],
    socket: &UdpSocket,
    is_dual_stack: bool,
    metrics: &mut RelayMetrics,
    signal_tx: &mpsc::Sender<SignalEvent>,
) {
    loop {
        match ing.rtc.poll_output() {
            Ok(Output::Timeout(t)) => {
                ing.next_timeout = t;
                break;
            }
            Ok(Output::Transmit(t)) => {
                if let Err(e) =
                    socket.try_send_to(&t.contents, to_socket_addr(t.destination, is_dual_stack))
                {
                    metrics.record_udp_drop();
                    trace!(session = %ing.id, err = %e, "Ingest UDP send_to error");
                }
            }
            Ok(Output::Event(ev)) => match ev {
                Event::Connected => {
                    ing.connected = true;
                    let started_at = Instant::now();
                    for shard in shards {
                        let _ = shard.tx.send(ShardMsg::StreamStarted(Some(started_at)));
                    }
                    info!(session = %ing.id, "WHIP ingest connected");
                    let _ = signal_tx.try_send(SignalEvent::StreamStart);
                }
                Event::IceConnectionStateChange(IceConnectionState::Disconnected) => {
                    info!(session = %ing.id, "WHIP ingest ICE disconnected");
                    let _ = ing.rtc.close();
                }
                Event::MediaAdded(m) => {
                    let param = negotiated_param(&ing.rtc, m.mid);
                    match m.kind {
                        MediaKind::Video => {
                            if let Some(p) = param {
                                ing.video_mid = Some(m.mid);
                                ing.video_pt = Some(p.pt());
                                ing.video_spec = Some((p.spec().codec, p.spec().format));
                                info!(
                                    session = %ing.id,
                                    codec = %p.spec().codec,
                                    pt = *p.pt(),
                                    "Ingest video track negotiated"
                                );
                            }
                        }
                        MediaKind::Audio => {
                            if let Some(p) = param {
                                ing.audio_mid = Some(m.mid);
                                ing.audio_pt = Some(p.pt());
                                debug!(
                                    session = %ing.id,
                                    codec = %p.spec().codec,
                                    pt = *p.pt(),
                                    "Ingest audio track negotiated"
                                );
                            }
                        }
                    }
                }
                Event::RtpPacket(pkt) => {
                    let now = Instant::now();
                    ing.last_media_at = Some(now);
                    metrics.record_in(pkt.payload.len());

                    // Identify track kind and active codec from the actual incoming PT.
                    let matched_param = ing
                        .rtc
                        .codec_config()
                        .params()
                        .iter()
                        .find(|p| p.pt() == pkt.header.payload_type)
                        .copied();
                    let is_video = match matched_param {
                        Some(p) => {
                            let v = p.spec().codec.kind() == MediaKind::Video;
                            let next_spec = (p.spec().codec, p.spec().format);
                            if v && ing.video_spec != Some(next_spec) {
                                ing.video_pt = Some(p.pt());
                                ing.video_spec = Some(next_spec);
                                info!(
                                    session = %ing.id,
                                    codec = %p.spec().codec,
                                    pt = *p.pt(),
                                    "Active ingest video codec detected"
                                );
                                // Any viewer negotiated against a stale/unknown codec must reconnect.
                                for shard in shards {
                                    let _ = shard.tx.send(ShardMsg::ClearViewers);
                                }
                                let _ = signal_tx.try_send(SignalEvent::StreamStart);
                            }
                            v
                        }
                        None => {
                            Some(pkt.header.payload_type) == ing.video_pt
                                || (ing.video_pt.is_none()
                                    && Some(pkt.header.payload_type) != ing.audio_pt)
                        }
                    };

                    if is_video && ing.video_ssrc.is_none() {
                        ing.video_ssrc = Some(pkt.header.ssrc);
                    }

                    // Zero-copy fanout to all active egress shards; non-blocking try_send
                    // ensures an overloaded shard never backpressures OBS ingest.
                    let mut shared: Option<Arc<SharedRtp>> = None;
                    for shard in shards {
                        if shard.counters.connected_viewers.load(Ordering::Relaxed) == 0 {
                            continue;
                        }
                        let pkt_arc = shared.get_or_insert_with(|| {
                            let is_keyframe_start = is_video
                                && is_rtp_keyframe_start(
                                    ing.video_spec.map(|(c, _)| c),
                                    &pkt.payload,
                                );
                            Arc::new(SharedRtp {
                                is_video,
                                is_keyframe_start,
                                timestamp: pkt.header.timestamp,
                                wall_time: pkt.timestamp,
                                marker: pkt.header.marker,
                                payload: Arc::clone(&pkt.payload),
                            })
                        });
                        if let Err(TrySendError::Full(_)) =
                            shard.tx.try_send(ShardMsg::Rtp(Arc::clone(pkt_arc)))
                        {
                            shard.counters.record_chan_drop();
                        }
                    }
                }
                _ => {}
            },
            Err(e) => {
                warn!(session = %ing.id, err = %e, "Ingest poll_output error");
                break;
            }
        }
    }
}

#[cfg(feature = "whip")]
fn request_ingest_keyframe(
    ing: &mut IngestSession,
    shards: &[ShardHandle],
    socket: &UdpSocket,
    is_dual_stack: bool,
    metrics: &mut RelayMetrics,
    signal_tx: &mpsc::Sender<SignalEvent>,
    cooldown: Option<Duration>,
) {
    let now = Instant::now();
    if let Some(cd) = cooldown
        && let Some(last) = ing.last_pli_at
        && now.duration_since(last) < cd
    {
        return;
    }

    let requested = if let Some(mid) = ing.video_mid
        && let Some(rx) = ing.rtc.direct_api().stream_rx_by_mid(mid, None)
    {
        rx.request_keyframe(KeyframeRequestKind::Pli);
        true
    } else if let Some(ssrc) = ing.video_ssrc
        && let Some(rx) = ing.rtc.direct_api().stream_rx(&ssrc)
    {
        rx.request_keyframe(KeyframeRequestKind::Pli);
        true
    } else {
        false
    };

    if requested {
        ing.last_pli_at = Some(now);
        metrics.record_pli();
        trace!(session = %ing.id, "PLI sent");
        // Drain PLI RTCP packet out to OBS immediately without dropping queued events.
        drain_ingest(ing, shards, socket, is_dual_stack, metrics, signal_tx);
    }
}

#[cfg(feature = "whip")]
fn teardown_ingest(
    ingest: &mut Option<IngestSession>,
    shards: &[ShardHandle],
    socket: &UdpSocket,
    is_dual_stack: bool,
    metrics: &mut RelayMetrics,
    chat_tx: &mpsc::Sender<ChatEvent>,
    signal_tx: &mpsc::Sender<SignalEvent>,
) {
    let mut was_connected = false;
    if let Some(mut ing) = ingest.take() {
        was_connected = ing.connected;
        let _ = ing.rtc.close();
        while let Ok(output) = ing.rtc.poll_output() {
            match output {
                Output::Timeout(_) => break,
                Output::Transmit(t) => {
                    let _ = socket
                        .try_send_to(&t.contents, to_socket_addr(t.destination, is_dual_stack));
                }
                Output::Event(_) => {}
            }
        }
    }
    for shard in shards {
        shard.counters.ingest_bps.store(0, Ordering::Relaxed);
        let _ = shard.tx.send(ShardMsg::ClearViewers);
        let _ = shard.tx.send(ShardMsg::StreamStarted(None));
    }
    metrics.reset_ingest();
    let _ = chat_tx.try_send(ChatEvent::Reset);
    // Only announce a stop for streams that were actually announced as started.
    if was_connected {
        let _ = signal_tx.try_send(SignalEvent::StreamStop);
    }
}

// ============================================================================
// Dedicated OS-thread egress shard with its own UDP socket (zero Tokio overhead)
// ============================================================================

struct EgressShard {
    shard_id: usize,
    socket: std::net::UdpSocket,
    bound: BoundCandidates,
    counters: Arc<ShardCounters>,
    pli_tx: mpsc::Sender<()>,
    dtls_cert: Option<DtlsCert>,
    chat_tx: mpsc::Sender<ChatEvent>,
    viewers: BTreeMap<String, ViewerSession>,
    addr_to_viewer: HashMap<SocketAddr, String>,
    pacer: ShardPacer,
    udp_buf: Vec<u8>,
    congested: bool,
    stream_started_at: Option<Instant>,
    total_viewers: usize,
}

impl EgressShard {
    fn run(mut self, rx: std_mpsc::Receiver<ShardMsg>) {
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
                paused,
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
                        viewer.media_paused = paused;
                        viewer.chat_tx = Some(self.chat_tx.clone());
                        if let Some(mut old) = self.viewers.insert(viewer_id.clone(), viewer) {
                            if let Some(addr) = old.remote_addr {
                                remove_addr_mapping(&mut self.addr_to_viewer, addr, &old.id);
                                self.pacer.drop_dest(addr);
                            }
                            if let Some((orig, latched)) = old.latched_addr {
                                self.pacer.drop_dest(orig);
                                self.pacer.drop_dest(latched);
                            }
                            close_viewer(&mut old, &self.socket, self.bound.is_dual_stack);
                            if let Some(tx) = &old.chat_tx {
                                let _ = tx.try_send(ChatEvent::Closed {
                                    viewer_id: old.id.clone(),
                                });
                            }
                            // Undo extra pre-increment when replacing an existing viewer_id.
                            self.counters.viewers.fetch_sub(1, Ordering::Relaxed);
                            sync_shard_stats(&self.viewers, &mut self.pacer, &self.counters);
                        }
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
                let removed = self.viewers.len();
                for (_, mut v) in std::mem::take(&mut self.viewers) {
                    close_viewer(&mut v, &self.socket, self.bound.is_dual_stack);
                    if let Some(tx) = &v.chat_tx {
                        let _ = tx.try_send(ChatEvent::Closed {
                            viewer_id: v.id.clone(),
                        });
                    }
                }
                self.addr_to_viewer.clear();
                self.pacer.set_viewer_count(0);
                if removed > 0 {
                    self.counters.viewers.fetch_sub(removed, Ordering::Relaxed);
                }
                self.counters.connected_viewers.store(0, Ordering::Relaxed);
                self.counters.set_peer_stats(None, None, None, 0);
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
) {
    let mut dead_viewers: Vec<(String, bool)> = Vec::new();
    let mut want_pli = false;
    let mut stats_dirty = false;

    pacer.flush(now, socket, is_dual_stack, counters);

    for (id, v) in viewers.iter_mut() {
        if v.rtc.is_alive() && now >= v.next_timeout {
            if let Err(e) = v.rtc.handle_input(Input::Timeout(now)) {
                debug!(viewer = %id, err = %e, "Viewer timeout error");
            }
            let (pli, dirty) = drain_viewer(now, v, pacer, true, socket, is_dual_stack, counters);
            want_pli |= pli;
            stats_dirty |= dirty;
        }

        if !v.rtc.is_alive() {
            dead_viewers.push((id.clone(), v.connected));
        } else if !v.connected && now.duration_since(v.created_at) >= VIEWER_HANDSHAKE_TIMEOUT {
            dead_viewers.push((id.clone(), false));
        }
    }

    if !dead_viewers.is_empty() {
        let removed = dead_viewers.len();
        for (id, was_connected) in dead_viewers {
            if let Some(mut v) = viewers.remove(&id) {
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
            } else {
                debug!(viewer = %id, "Viewer handshake timed out");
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
        let Ok(receive) = Receive::new(Protocol::Udp, source, dest, &udp_buf[..n]) else {
            continue;
        };
        let input = Input::Receive(now, receive);

        // Fast O(1) dispatch for known viewer SocketAddrs (including symmetric translation for
        // NAT-rebound viewers whose str0m ICE pair still references the original remote address).
        if let Some(vid) = addr_to_viewer.get(&source)
            && let Some(v) = viewers.get_mut(vid)
        {
            if v.rtc.accepts(&input) {
                if let Err(e) = v.rtc.handle_input(input) {
                    debug!(viewer = %vid, err = %e, "Viewer handle_input error");
                }
                let (pli, dirty) =
                    drain_viewer(now, v, pacer, true, socket, bound.is_dual_stack, counters);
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
                        drain_viewer(now, v, pacer, true, socket, bound.is_dual_stack, counters);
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
        if let Some(vid) = target_id
            && let Some(v) = viewers.get_mut(&vid)
        {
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
            let (pli, dirty) =
                drain_viewer(now, v, pacer, true, socket, bound.is_dual_stack, counters);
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

    let mut rtc_cfg = RtcConfig::new()
        .set_rtp_mode(true)
        .set_stats_interval(Some(Duration::from_secs(1)));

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
        audio_seq: 1,
        rtx_configured: false,
        last_rtt: None,
        min_rtt: None,
        last_loss: None,
        rtx_enabled: bound.rtx_enabled,
        latched_addr: None,
        media_paused: false,
        awaiting_keyframe: true,
        chat_channel: None,
        player_channel: None,
        player_stats_sent: false,
        chat_tx: None,
    };

    let _ = viewer.rtc.handle_input(Input::Timeout(now));
    let _ = drain_viewer(
        now,
        &mut viewer,
        pacer,
        true,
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
        if !v.connected || !v.rtc.is_alive() || v.media_paused {
            continue;
        }
        if v.awaiting_keyframe && v.video_mid.is_some() {
            if !pkt.is_video || !pkt.is_keyframe_start {
                continue;
            }
            v.awaiting_keyframe = false;
            if let Some(cid) = v.player_channel
                && let Some(mut ch) = v.rtc.channel(cid)
            {
                let _ = ch.write(false, br#"{"resumed":true}"#);
            }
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
            // Timestamp the queued RTP packet inside str0m's SendQueue so drain_viewer emits it
            // immediately, preserving per-packet viewer interleaving through ShardPacer.
            let _ = v.rtc.handle_input(Input::Timeout(now));
        }

        // Single-mutation invariant: drain immediately after write_rtp.
        let (pli, dirty) = drain_viewer(now, v, pacer, false, socket, is_dual_stack, counters);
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
    priority: bool,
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
                pacer.send_or_enqueue(
                    now,
                    dest,
                    &t.contents,
                    priority,
                    socket,
                    is_dual_stack,
                    counters,
                );
            }
            Ok(Output::Event(ev)) => match ev {
                Event::Connected => {
                    v.connected = true;
                    if !v.media_paused {
                        want_pli = true;
                        counters.force_pli.store(true, Ordering::Relaxed);
                    }
                    dirty = true;
                    info!(viewer = %v.id, "Viewer connected");
                }
                Event::IceConnectionStateChange(IceConnectionState::Disconnected) => {
                    let _ = v.rtc.close();
                    dirty = true;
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
                    if !v.media_paused {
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
                        if let Some(paused) = parse_player_control(&data.data)
                            && v.media_paused != paused
                        {
                            v.media_paused = paused;
                            dirty = true;
                            if !paused {
                                if v.video_mid.is_some() {
                                    v.awaiting_keyframe = true;
                                    want_pli = true;
                                    counters.force_pli.store(true, Ordering::Relaxed);
                                } else if let Some(cid) = v.player_channel
                                    && let Some(mut ch) = v.rtc.channel(cid)
                                {
                                    let _ = ch.write(false, br#"{"resumed":true}"#);
                                }
                            }
                            debug!(viewer = %v.id, paused, "Viewer media state updated");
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
    let _ = drain_viewer(now, v, pacer, true, socket, is_dual_stack, counters);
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
    let mut earliest = now + Duration::from_millis(50);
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
            .filter(|v| v.connected && v.rtc.is_alive() && !v.media_paused)
    };
    let active_media = live().count();
    let max_rtt = live().filter_map(|v| v.last_rtt).max();
    let max_rtt_delta = live()
        .filter_map(|v| Some(v.last_rtt?.saturating_sub(v.min_rtt?)))
        .max();
    let max_loss = live().filter_map(|v| v.last_loss).reduce(f32::max);
    let congested = live()
        .filter(|v| is_viewer_congested(v.last_rtt, v.min_rtt, v.last_loss))
        .count();
    pacer.set_viewer_count(active_media);
    pacer.seed_ingest_bps(counters.ingest_bps.load(Ordering::Relaxed));
    counters
        .connected_viewers
        .store(connected, Ordering::Relaxed);
    counters.set_peer_stats(max_rtt, max_rtt_delta, max_loss, congested);
}

#[cfg(any(feature = "whip", test))]
fn is_rtp_keyframe_start(codec: Option<Codec>, payload: &[u8]) -> bool {
    let Some(&b0) = payload.first() else {
        return false;
    };
    match codec {
        Some(Codec::H264) => match b0 & 0x1F {
            5 | 7 => true,
            24 => {
                // STAP-A: sequence of [u16 len, nal...]
                let mut pos = 1;
                while pos + 2 < payload.len() {
                    let len = u16::from_be_bytes([payload[pos], payload[pos + 1]]) as usize;
                    pos += 2;
                    if len == 0 || pos + len > payload.len() {
                        break;
                    }
                    if matches!(payload[pos] & 0x1F, 5 | 7) {
                        return true;
                    }
                    pos += len;
                }
                false
            }
            28 => payload.len() >= 2 && (payload[1] & 0x80) != 0 && (payload[1] & 0x1F) == 5,
            _ => false,
        },
        Some(Codec::H265) => {
            if payload.len() < 2 {
                return false;
            }
            match (b0 >> 1) & 0x3F {
                16..=21 | 32 | 33 => true,
                48 => {
                    // Aggregation Packet (AP): sequence of [u16 len, nal...]
                    let mut pos = 2;
                    while pos + 2 < payload.len() {
                        let len = u16::from_be_bytes([payload[pos], payload[pos + 1]]) as usize;
                        pos += 2;
                        if len < 2 || pos + len > payload.len() {
                            break;
                        }
                        if matches!((payload[pos] >> 1) & 0x3F, 16..=21 | 32 | 33) {
                            return true;
                        }
                        pos += len;
                    }
                    false
                }
                49 => {
                    payload.len() >= 3
                        && (payload[2] & 0x80) != 0
                        && matches!(payload[2] & 0x3F, 16..=21)
                }
                _ => false,
            }
        }
        Some(Codec::Av1) => (b0 & 0x88) == 0x08,
        Some(Codec::Vp8) => {
            // S=1 (0x10) and PID=0 (0x07 == 0)
            if (b0 & 0x17) != 0x10 {
                return false;
            }
            let mut pos = 1;
            if (b0 & 0x80) != 0 {
                let Some(&ext) = payload.get(pos) else {
                    return false;
                };
                pos += 1;
                if (ext & 0x80) != 0 {
                    let Some(&pic) = payload.get(pos) else {
                        return false;
                    };
                    pos += if (pic & 0x80) != 0 { 2 } else { 1 };
                }
                if (ext & 0x40) != 0 {
                    pos += 1;
                }
                if (ext & 0x30) != 0 {
                    pos += 1;
                }
            }
            payload.get(pos).is_some_and(|&p| (p & 0x01) == 0)
        }
        Some(Codec::Vp9) => (b0 & 0x48) == 0x08,
        _ => true,
    }
}

fn parse_player_control(data: &[u8]) -> Option<bool> {
    #[derive(serde::Deserialize)]
    struct PlayerControl {
        paused: bool,
    }
    serde_json::from_slice::<PlayerControl>(data)
        .ok()
        .map(|m| m.paused)
}

fn negotiated_param(rtc: &Rtc, mid: Mid) -> Option<PayloadParams> {
    let pt = rtc.media(mid)?.remote_pts().first().copied()?;
    rtc.codec_config()
        .params()
        .iter()
        .find(|p| p.pt() == pt)
        .copied()
}

fn answer_has_active_video(answer_sdp: &str) -> bool {
    answer_sdp.lines().any(|line| {
        let Some(rest) = line.trim().strip_prefix("m=video ") else {
            return false;
        };
        rest.split_whitespace()
            .next()
            .is_some_and(|port| port != "0")
    })
}

/// Workaround for str0m's exact-equality AV1 `level-idx`/`profile`/`tier` matching:
/// registers any AV1 `a=fmtp` parameters advertised by the remote SDP offer so
/// str0m negotiates AV1 regardless of the peer's advertised level-idx.
fn register_offer_av1_formats(cfg: &mut CodecConfig, sdp: &str) {
    let mut av1_pts: Vec<u8> = Vec::new();
    for line in sdp.lines().map(str::trim) {
        let Some(rest) = line.strip_prefix("a=rtpmap:") else {
            continue;
        };
        let Some((pt_str, codec)) = rest.split_once(' ') else {
            continue;
        };
        if codec.to_ascii_lowercase().starts_with("av1/90000")
            && let Ok(pt) = pt_str.parse::<u8>()
            && !av1_pts.contains(&pt)
        {
            av1_pts.push(pt);
        }
    }
    if av1_pts.is_empty() {
        return;
    }

    let mut fmtps: Vec<(Option<u8>, Option<u8>, Option<u8>)> = Vec::new();
    for line in sdp.lines().map(str::trim) {
        let Some(rest) = line.strip_prefix("a=fmtp:") else {
            continue;
        };
        let Some((pt_str, params)) = rest.split_once(' ') else {
            continue;
        };
        let Ok(pt) = pt_str.parse::<u8>() else {
            continue;
        };
        if !av1_pts.contains(&pt) {
            continue;
        }
        let (mut profile, mut level_idx, mut tier) = (None, None, None);
        for kv in params.split(';') {
            let Some((k, v)) = kv.trim().split_once('=') else {
                continue;
            };
            match k.trim().to_ascii_lowercase().as_str() {
                "profile" => profile = v.trim().parse::<u8>().ok(),
                "level-idx" => level_idx = v.trim().parse::<u8>().ok(),
                "tier" => tier = v.trim().parse::<u8>().ok(),
                _ => {}
            }
        }
        fmtps.push((profile, level_idx, tier));
    }

    for (profile, level_idx, tier) in fmtps {
        let norm = (
            profile.unwrap_or(0),
            level_idx.unwrap_or(5),
            tier.unwrap_or(0),
        );
        let already_exists = cfg.params().iter().any(|p| {
            let s = p.spec();
            s.codec == Codec::Av1
                && (
                    s.format.profile.unwrap_or(0),
                    s.format.level_idx.unwrap_or(5),
                    s.format.tier.unwrap_or(0),
                ) == norm
        });
        if already_exists {
            continue;
        }

        let Some(pt) = next_free_pt(cfg) else {
            break;
        };
        let rtx_pt = next_free_pt_excluding(cfg, pt);
        cfg.add_config(
            pt,
            rtx_pt,
            Codec::Av1,
            Frequency::NINETY_KHZ,
            None,
            FormatParams {
                profile,
                level_idx,
                tier,
                ..Default::default()
            },
        );
    }
}

fn is_pt_used(cfg: &CodecConfig, candidate: u8) -> bool {
    let pt = Pt::new_with_value(candidate);
    cfg.params()
        .iter()
        .any(|p| p.pt() == pt || p.resend() == Some(pt) || p.red() == Some(pt))
}

fn next_free_pt(cfg: &CodecConfig) -> Option<Pt> {
    (35..=63)
        .chain(80..=127)
        .find(|&n| !is_pt_used(cfg, n))
        .map(Pt::new_with_value)
}

fn next_free_pt_excluding(cfg: &CodecConfig, exclude: Pt) -> Option<Pt> {
    (35..=63)
        .chain(80..=127)
        .find(|&n| n != *exclude && !is_pt_used(cfg, n))
        .map(Pt::new_with_value)
}

#[cfg(test)]
mod tests {
    use super::*;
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
                    codec: packetize::VideoCodec::H264,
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
    fn control_packet_demux_separates_stun_dtls_rtcp_from_srtp() {
        // STUN (0..=3) and DTLS (20..=63) bypass the media pacer.
        assert!(is_control_packet(&[0x00, 0x01, 0x00, 0x08]));
        assert!(is_control_packet(&[0x16, 0xfe, 0xfd, 0x00]));
        // RTCP SR (200), RR (201), NACK/RTPFB (205), PLI/PSFB (206) bypass.
        assert!(is_control_packet(&[0x80, 200, 0x00, 0x06]));
        assert!(is_control_packet(&[0x80, 201, 0x00, 0x01]));
        assert!(is_control_packet(&[0x81, 205, 0x00, 0x03]));
        assert!(is_control_packet(&[0x81, 206, 0x00, 0x02]));
        // SRTP media (even tiny 80-byte Opus or P-frame tail, marker=0 or marker=1) never bypasses.
        assert!(!is_control_packet(&[0x80, 111, 0x00, 0x01])); // Opus PT 111, M=0
        assert!(!is_control_packet(&[0x80, 111 | 0x80, 0x00, 0x01])); // Opus PT 111, M=1 (239)
        assert!(!is_control_packet(&[0x80, 96, 0x00, 0x01])); // Video PT 96, M=0
        assert!(!is_control_packet(&[0x80, 96 | 0x80, 0x00, 0x01])); // Video PT 96, M=1 (224)
        assert!(!is_control_packet(&[0x80, 127 | 0x80, 0x00, 0x01])); // H264 PT 127, M=1 (255)
    }

    #[test]
    fn pacer_resets_on_zero_and_drops_dest() {
        struct Sink;
        impl UdpTransport for Sink {
            fn send_to(&self, buf: &[u8], _addr: SocketAddr) -> std::io::Result<usize> {
                Ok(buf.len())
            }
            fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
                Err(std::io::Error::from(ErrorKind::WouldBlock))
            }
        }

        let t0 = Instant::now();
        let mut pacer = ShardPacer::new(t0);
        let counters = ShardCounters::new();
        let a1: SocketAddr = "10.0.0.1:40000".parse().unwrap();
        let a2: SocketAddr = "10.0.0.2:40001".parse().unwrap();
        let media = vec![0x80, 96, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0];

        pacer.set_viewer_count(2);
        // Drain initial burst tokens then enqueue packets for both destinations.
        for _ in 0..500 {
            pacer.send_or_enqueue(t0, a1, &media, false, &Sink, false, &counters);
            pacer.send_or_enqueue(t0, a2, &media, false, &Sink, false, &counters);
        }
        assert!(!pacer.queue.is_empty());

        pacer.drop_dest(a1);
        assert!(pacer.queue.iter().all(|(d, _)| *d == a2));
        assert!(!pacer.queue.is_empty());

        pacer.set_congested(true);
        pacer.set_viewer_count(0);
        assert!(pacer.queue.is_empty());
        assert!(!pacer.congested);
        assert!(!pacer.rate_initialized);
        assert_eq!(pacer.rate_bps, PACER_MIN_RATE_BPS);
    }

    #[test]
    fn pacer_sustains_high_bitrate_under_coarse_timer_wakeups() {
        struct Sink;
        impl UdpTransport for Sink {
            fn send_to(&self, buf: &[u8], _addr: SocketAddr) -> std::io::Result<usize> {
                Ok(buf.len())
            }
            fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
                Err(std::io::Error::from(ErrorKind::WouldBlock))
            }
        }

        let t0 = Instant::now();
        let mut pacer = ShardPacer::new(t0);
        let counters = ShardCounters::new();
        let dest: SocketAddr = "10.0.0.1:40000".parse().unwrap();
        let pkt = vec![0x80u8; 1200];

        // Seed a 15 Mbps (1.875 MB/s) stream for 1 viewer and simulate 30fps frames
        // with 5ms coarse OS timer wakeups (e.g. Windows recv_timeout oversleep).
        pacer.set_viewer_count(1);
        pacer.seed_ingest_bps(1_875_000);
        assert!(pacer.rate_initialized);

        let mut now = t0;
        let mut sent_frames_pkts = 0u64;
        for frame in 0..60u64 {
            // 2-second keyframe = 200 packets (~240 KB); P-frame = 48 packets (~57.6 KB).
            let count = if frame % 60 == 0 { 200 } else { 48 };
            for _ in 0..count {
                pacer.send_or_enqueue(now, dest, &pkt, false, &Sink, false, &counters);
                sent_frames_pkts += 1;
            }
            // Advance 33ms in 5ms coarse timer steps.
            for _ in 0..6 {
                now += Duration::from_millis(5);
                pacer.flush(now, &Sink, false, &counters);
            }
            now += Duration::from_millis(3);
            pacer.flush(now, &Sink, false, &counters);
        }
        // Drain tail.
        for _ in 0..20 {
            now += Duration::from_millis(5);
            pacer.flush(now, &Sink, false, &counters);
        }

        let (_, out_pkts, udp_drops, ..) = counters.take_interval();
        assert_eq!(
            udp_drops, 0,
            "expected zero drops at 15 Mbps under 5ms timer wakeups"
        );
        assert_eq!(out_pkts, sent_frames_pkts);
        assert!(pacer.queue.is_empty());
    }

    #[test]
    fn pacer_retries_would_block_without_dropping() {
        use std::sync::atomic::AtomicBool;

        struct FlakySink {
            block: AtomicBool,
        }
        impl UdpTransport for FlakySink {
            fn send_to(&self, buf: &[u8], _addr: SocketAddr) -> std::io::Result<usize> {
                if self.block.load(Ordering::Relaxed) {
                    Err(std::io::Error::from(ErrorKind::WouldBlock))
                } else {
                    Ok(buf.len())
                }
            }
            fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
                Err(std::io::Error::from(ErrorKind::WouldBlock))
            }
        }

        let t0 = Instant::now();
        let mut pacer = ShardPacer::new(t0);
        let counters = ShardCounters::new();
        let dest: SocketAddr = "10.0.0.1:40000".parse().unwrap();
        let pkt = vec![0x80u8; 1000];
        let sink = FlakySink {
            block: AtomicBool::new(true),
        };

        pacer.set_viewer_count(1);
        for _ in 0..5 {
            pacer.send_or_enqueue(t0, dest, &pkt, false, &sink, false, &counters);
        }
        assert_eq!(pacer.queue.len(), 5);
        let (_, out_pkts, udp_drops, ..) = counters.take_interval();
        assert_eq!(out_pkts, 0);
        assert_eq!(udp_drops, 0);

        // Once socket becomes writable, all 5 packets flush cleanly across pacing ticks.
        sink.block.store(false, Ordering::Relaxed);
        pacer.flush(t0 + Duration::from_millis(10), &sink, false, &counters);
        pacer.flush(t0 + Duration::from_millis(20), &sink, false, &counters);
        assert!(pacer.queue.is_empty());
        let (_, out_pkts, udp_drops, ..) = counters.take_interval();
        assert_eq!(out_pkts, 5);
        assert_eq!(udp_drops, 0);
    }

    #[test]
    fn pacer_drains_high_backlog_even_when_congested() {
        let t0 = Instant::now();
        let mut pacer = ShardPacer::new(t0);
        pacer.set_viewer_count(1);
        pacer.seed_ingest_bps(1_500_000); // 12 Mbps
        pacer.set_congested(true);

        let dest: SocketAddr = "127.0.0.1:41002".parse().unwrap();
        let base_rate = pacer.rate_bps;

        // Low queue under congestion tightens pacing slightly below base rate.
        assert!(pacer.effective_rate_bps() < base_rate);

        // At 50% queue depth, congestion throttle relaxes back to base rate.
        let half = pacer.max_queue / 2;
        for _ in 0..half {
            pacer.queue.push_back((dest, vec![0x80u8; 1200]));
        }
        assert!((pacer.effective_rate_bps() - base_rate).abs() < 1.0);

        // At 75% queue depth, pacer boosts above base rate even while congested to avoid drops.
        while pacer.queue.len() < (pacer.max_queue * 3) / 4 {
            pacer.queue.push_back((dest, vec![0x80u8; 1200]));
        }
        assert!(pacer.effective_rate_bps() > base_rate);
    }

    #[test]
    fn pacer_boosts_on_queue_delay_for_low_bitrate_streams() {
        let t0 = Instant::now();
        let mut pacer = ShardPacer::new(t0);
        pacer.set_viewer_count(4);
        pacer.seed_ingest_bps(500_000); // 4 Mbps * 4 viewers = 16 Mbps (~2.3 MB/s paced)
        pacer.set_congested(true);

        let dest: SocketAddr = "127.0.0.1:41003".parse().unwrap();
        let base_rate = pacer.rate_bps;

        // 250 packets (~300 KB) is < 10% of max_queue (4096) but > 120ms of backlog at 16 Mbps.
        for _ in 0..250 {
            pacer.queue.push_back((dest, vec![0x80u8; 1200]));
            pacer.queued_bytes += 1200;
        }
        assert!(pacer.queue.len() < pacer.max_queue / 4);
        assert!(pacer.effective_rate_bps() > base_rate);

        // Removing the destination drops its queued bytes and restores low-queue behavior.
        pacer.drop_dest(dest);
        assert_eq!(pacer.queued_bytes, 0);
        assert!(pacer.effective_rate_bps() < base_rate);
    }

    #[test]
    fn rtp_keyframe_start_detection_across_codecs() {
        // H.264: SPS (7), IDR (5), STAP-A with SPS, FU-A start IDR vs non-IDR / continuation.
        assert!(is_rtp_keyframe_start(Some(Codec::H264), &[0x67, 0x64]));
        assert!(is_rtp_keyframe_start(Some(Codec::H264), &[0x65, 0x88]));
        assert!(!is_rtp_keyframe_start(Some(Codec::H264), &[0x41, 0x9A]));
        assert!(is_rtp_keyframe_start(
            Some(Codec::H264),
            &[24, 0, 2, 0x67, 0x64, 0, 2, 0x68, 0xEE]
        ));
        assert!(is_rtp_keyframe_start(
            Some(Codec::H264),
            &[0x7C, 0x80 | 5, 0xAA]
        ));
        assert!(!is_rtp_keyframe_start(Some(Codec::H264), &[0x7C, 5, 0xAA]));
        assert!(!is_rtp_keyframe_start(
            Some(Codec::H264),
            &[0x7C, 0x80 | 1, 0xAA]
        ));

        // H.265: VPS (32), SPS (33), IDR_W_RADL (19), FU start IDR vs TRAIL_R (1) / continuation.
        assert!(is_rtp_keyframe_start(Some(Codec::H265), &[32 << 1, 0x01]));
        assert!(is_rtp_keyframe_start(Some(Codec::H265), &[33 << 1, 0x01]));
        assert!(is_rtp_keyframe_start(Some(Codec::H265), &[19 << 1, 0x01]));
        assert!(!is_rtp_keyframe_start(Some(Codec::H265), &[1 << 1, 0x01]));
        assert!(is_rtp_keyframe_start(
            Some(Codec::H265),
            &[49 << 1, 0x01, 0x80 | 19]
        ));
        assert!(!is_rtp_keyframe_start(
            Some(Codec::H265),
            &[49 << 1, 0x01, 19]
        ));

        // AV1: Z=0 && N=1 vs Z=1 or N=0.
        assert!(is_rtp_keyframe_start(Some(Codec::Av1), &[0x18, 0x08]));
        assert!(!is_rtp_keyframe_start(Some(Codec::Av1), &[0x10, 0x08]));
        assert!(!is_rtp_keyframe_start(Some(Codec::Av1), &[0x98, 0x08]));

        // VP8: S=1, PID=0, P=0 (keyframe) vs P=1 (interframe) or X+15-bit PictureID.
        assert!(is_rtp_keyframe_start(Some(Codec::Vp8), &[0x10, 0x00]));
        assert!(!is_rtp_keyframe_start(Some(Codec::Vp8), &[0x10, 0x01]));
        assert!(is_rtp_keyframe_start(
            Some(Codec::Vp8),
            &[0x90, 0x80, 0x80, 0x01, 0x00]
        ));

        // VP9: B=1, P=0 (keyframe) vs P=1 (interframe).
        assert!(is_rtp_keyframe_start(Some(Codec::Vp9), &[0x08]));
        assert!(!is_rtp_keyframe_start(Some(Codec::Vp9), &[0x48]));

        // Unknown codec falls back to true so forwarding never stalls.
        assert!(is_rtp_keyframe_start(None, &[0x00]));
    }
}
