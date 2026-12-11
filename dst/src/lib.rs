mod suite;
mod trace;

pub use suite::{FailureKind, RunConfig, SeedFailure, run_seed};
pub use trace::{COMMIT, TraceSummary, TraceWriter, generate_run_id};

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::io::{self, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::ops::AddAssign;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::time::{Duration, Instant};

use trace::{EventRow, SampleRow, TraceBuffer};

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use str0m::change::{SdpAnswer, SdpPendingOffer};
use str0m::channel::ChannelId;
use str0m::media::{Direction, KeyframeRequestKind, MediaKind, Mid, Pt};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, Input, Output, Rtc, RtcConfig};
use tokio::sync::mpsc;

use tiwi_daemon::direct::packetize::{
    DirectVideoConfig, EncodedFrame, FramePacketizer, VideoCodec,
};
use tiwi_daemon::relay::metrics::{RelayMetrics, ShardCounters};
use tiwi_daemon::relay::net::BoundCandidates;
use tiwi_daemon::relay::{
    ShardPacer, UdpTransport, ViewerSession, build_viewer_session, close_viewer,
    compute_shard_deadline, drain_shard_udp, fanout_rtp_shard, sync_shard_stats,
    tick_and_reap_viewers,
};

const IPV4_UDP_OVERHEAD: usize = 28;
const VIEWER_RECV_BUF_PACKETS: usize = 256;
const JITTER_BUFFER_MIN_WAIT: Duration = Duration::from_millis(200);
const JITTER_BUFFER_MAX_WAIT: Duration = Duration::from_millis(600);
const AUDIO_FRAME_INTERVAL: Duration = Duration::from_millis(20);
const AUDIO_FRAME_BYTES: usize = 320;

// ---------------------------------------------------------------------------
// 1. Network: Unidirectional Link Model & 2-Hop Discrete-Event Simulator
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone, Copy, PartialEq)]
enum RateLimit {
    #[default]
    Unlimited,
    /// Virtual queue: `soft_ms == max_ms` is FIFO tail-drop; `soft_ms < max_ms` is linear RED AQM.
    Queue {
        mbps: f64,
        soft_ms: f64,
        max_ms: f64,
    },
    /// Token bucket policer: drops immediately with 0ms queuing delay when tokens are exhausted.
    Policer { mbps: f64, burst_bytes: f64 },
}

impl RateLimit {
    fn shaper(mbps: f64, max_queue_ms: f64) -> Self {
        assert!(mbps > 0.0 && max_queue_ms > 0.0);
        Self::Queue {
            mbps,
            soft_ms: max_queue_ms,
            max_ms: max_queue_ms,
        }
    }

    fn aqm(mbps: f64, soft_ms: f64, max_ms: f64) -> Self {
        assert!(mbps > 0.0 && soft_ms > 0.0 && soft_ms <= max_ms);
        Self::Queue {
            mbps,
            soft_ms,
            max_ms,
        }
    }

    fn policer(mbps: f64, burst_bytes: usize) -> Self {
        assert!(mbps > 0.0 && burst_bytes > 0);
        Self::Policer {
            mbps,
            burst_bytes: burst_bytes as f64,
        }
    }

    fn cap_bps(&self) -> Option<f64> {
        match *self {
            Self::Unlimited => None,
            Self::Queue { mbps, .. } | Self::Policer { mbps, .. } => Some(mbps * 1_000_000.0),
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq)]
enum Loss {
    #[default]
    None,
    Bernoulli(f64),
    /// 2-state Gilbert (Markov) burst loss with stationary `rate` and mean burst length `mean_len`.
    Burst {
        rate: f64,
        mean_len: f64,
    },
}

#[derive(Debug, Default, Clone, Copy, PartialEq)]
enum Jitter {
    #[default]
    None,
    /// Heavy-tailed log-normal jitter (`median_ms * exp(sigma * Z)`), capped at `12 * median_ms`.
    LogNormal { median_ms: f64, sigma: f64 },
}

#[derive(Debug, Default, Clone, PartialEq)]
struct Link {
    blackout: bool,
    mtu: Option<usize>,
    rate: RateLimit,
    loss: Loss,
    base_delay_ms: f64,
    jitter: Jitter,
    reorder_prob: f64,
}

impl Link {
    fn new() -> Self {
        Self::default()
    }

    fn mtu(mut self, mtu: usize) -> Self {
        self.mtu = Some(mtu);
        self
    }

    fn shaper(mut self, mbps: f64, max_queue_ms: f64) -> Self {
        self.rate = RateLimit::shaper(mbps, max_queue_ms);
        self
    }

    fn aqm(mut self, mbps: f64, soft_ms: f64, max_ms: f64) -> Self {
        self.rate = RateLimit::aqm(mbps, soft_ms, max_ms);
        self
    }

    fn policer(mut self, mbps: f64, burst_bytes: usize) -> Self {
        self.rate = RateLimit::policer(mbps, burst_bytes);
        self
    }

    fn delay(mut self, base_ms: f64) -> Self {
        self.base_delay_ms = base_ms.max(0.0);
        self
    }

    fn delay_lognormal(mut self, base_ms: f64, median_ms: f64, sigma: f64) -> Self {
        self.base_delay_ms = base_ms.max(0.0);
        self.jitter = if median_ms > 0.0 {
            Jitter::LogNormal {
                median_ms,
                sigma: sigma.max(0.0),
            }
        } else {
            Jitter::None
        };
        self
    }

    fn burst_loss(mut self, rate: f64, mean_len: f64) -> Self {
        let r = rate.clamp(0.0, 1.0);
        self.loss = if r <= 0.0 {
            Loss::None
        } else if mean_len <= 1.0 {
            Loss::Bernoulli(r)
        } else {
            Loss::Burst {
                rate: r,
                mean_len: mean_len.max(1.0),
            }
        };
        self
    }

    fn reorder(mut self, prob: f64) -> Self {
        self.reorder_prob = prob.clamp(0.0, 0.5);
        self
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Drops {
    mtu: u64,
    queue: u64,
    policer: u64,
    loss: u64,
    blackout: u64,
    recv_buf: u64,
}

impl Drops {
    fn total(self) -> u64 {
        self.mtu + self.queue + self.policer + self.loss + self.blackout + self.recv_buf
    }

    fn delta_since(self, prev: Self) -> Self {
        Self {
            mtu: self.mtu.saturating_sub(prev.mtu),
            queue: self.queue.saturating_sub(prev.queue),
            policer: self.policer.saturating_sub(prev.policer),
            loss: self.loss.saturating_sub(prev.loss),
            blackout: self.blackout.saturating_sub(prev.blackout),
            recv_buf: self.recv_buf.saturating_sub(prev.recv_buf),
        }
    }
}

impl AddAssign for Drops {
    fn add_assign(&mut self, rhs: Self) {
        self.mtu += rhs.mtu;
        self.queue += rhs.queue;
        self.policer += rhs.policer;
        self.loss += rhs.loss;
        self.blackout += rhs.blackout;
        self.recv_buf += rhs.recv_buf;
    }
}

fn derive_seed(seed: u64, tag: &str) -> u64 {
    let mut h = seed ^ 0x9e37_79b9_7f4a_7c15;
    for b in tag.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h ^= h >> 30;
    }
    h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

pub(crate) fn sample_standard_normal(rng: &mut impl Rng) -> f64 {
    let u1 = rng.gen_range(1e-12f64..1.0f64);
    let u2 = rng.gen_range(0.0f64..1.0f64);
    (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
}

pub(crate) fn sample_lognormal(rng: &mut impl Rng, median: f64, sigma: f64) -> f64 {
    if sigma <= 0.0 {
        return median.max(0.0);
    }
    let z = sample_standard_normal(rng);
    (median * (sigma * z).exp()).max(0.0)
}

pub(crate) fn sample_exponential(rng: &mut impl Rng, mean: f64) -> f64 {
    let u = rng.gen_range(1e-12f64..1.0f64);
    -mean.max(1e-6) * u.ln()
}

/// RFC 7983 / RFC 5761 UDP demux: distinguishes RTP media from STUN/DTLS/RTCP control packets
/// so `str0m` control-plane variance never shifts media-plane RNG streams.
fn is_rtp_media(data: &[u8]) -> bool {
    data.len() >= 2 && (128..=191).contains(&data[0]) && !(192..=223).contains(&data[1])
}

struct ChannelRng {
    rng: StdRng,
    in_burst: bool,
}

impl ChannelRng {
    fn new(seed: u64) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            in_burst: false,
        }
    }

    fn sample_loss(&mut self, loss: Loss) -> bool {
        match loss {
            Loss::None => {
                self.in_burst = false;
                false
            }
            Loss::Bernoulli(p) => {
                self.in_burst = false;
                p > 0.0 && (p >= 1.0 || self.rng.r#gen::<f64>() < p)
            }
            Loss::Burst { rate, mean_len } => {
                if rate <= 0.0 {
                    self.in_burst = false;
                    return false;
                }
                if rate >= 1.0 {
                    self.in_burst = true;
                    return true;
                }
                let p_bad_to_good = (1.0 / mean_len).clamp(0.01, 1.0);
                let p_good_to_bad = (p_bad_to_good * rate / (1.0 - rate)).clamp(0.0, 1.0);
                let u: f64 = self.rng.r#gen();
                if self.in_burst {
                    if u < p_bad_to_good {
                        self.in_burst = false;
                    }
                } else if u < p_good_to_bad {
                    self.in_burst = true;
                }
                self.in_burst
            }
        }
    }
}

struct LinkState {
    cfg: Link,
    drops: Drops,
    busy_until: Instant,
    last_arrival: Instant,
    tokens: f64,
    last_refill: Instant,
    media: ChannelRng,
    ctrl: ChannelRng,
}

impl LinkState {
    fn new(cfg: Link, now: Instant, seed: u64) -> Self {
        let tokens = match cfg.rate {
            RateLimit::Policer { burst_bytes, .. } => burst_bytes,
            _ => 0.0,
        };
        Self {
            cfg,
            drops: Drops::default(),
            busy_until: now,
            last_arrival: now,
            tokens,
            last_refill: now,
            media: ChannelRng::new(derive_seed(seed, "media")),
            ctrl: ChannelRng::new(derive_seed(seed, "ctrl")),
        }
    }

    fn refill_policer(&mut self, now: Instant) {
        if let RateLimit::Policer { mbps, burst_bytes } = self.cfg.rate {
            let elapsed = now
                .saturating_duration_since(self.last_refill)
                .as_secs_f64();
            if elapsed > 0.0 {
                let bytes_per_sec = mbps * 1_000_000.0 / 8.0;
                self.tokens = (self.tokens + elapsed * bytes_per_sec).min(burst_bytes);
                self.last_refill = now;
            }
        }
    }

    fn set_rate(&mut self, rate: RateLimit, now: Instant) {
        if !matches!(rate, RateLimit::Queue { .. }) {
            self.busy_until = now;
        }
        if let RateLimit::Policer { burst_bytes, .. } = rate {
            self.refill_policer(now);
            self.tokens = if matches!(self.cfg.rate, RateLimit::Policer { .. }) {
                self.tokens.min(burst_bytes)
            } else {
                burst_bytes
            };
            self.last_refill = now;
        }
        self.cfg.rate = rate;
    }

    fn set_cfg(&mut self, cfg: Link, now: Instant) {
        self.set_rate(cfg.rate, now);
        self.last_arrival = now;
        self.cfg = cfg;
    }

    fn queue_delay_ms(&self, now: Instant) -> f64 {
        match self.cfg.rate {
            RateLimit::Queue { .. } => {
                self.busy_until.saturating_duration_since(now).as_secs_f64() * 1000.0
            }
            _ => 0.0,
        }
    }

    /// Packet transit pipeline: `blackout -> MTU -> rate limit -> loss -> delay/jitter -> reorder`.
    fn sample(&mut self, now: Instant, payload_len: usize, is_media: bool) -> Option<Duration> {
        if self.cfg.blackout {
            self.drops.blackout += 1;
            return None;
        }
        let ip_len = payload_len + IPV4_UDP_OVERHEAD;
        if self.cfg.mtu.is_some_and(|mtu| ip_len > mtu) {
            self.drops.mtu += 1;
            return None;
        }

        self.refill_policer(now);
        let ch = if is_media {
            &mut self.media
        } else {
            &mut self.ctrl
        };

        let queue_delay = match self.cfg.rate {
            RateLimit::Unlimited => Duration::ZERO,
            RateLimit::Queue {
                mbps,
                soft_ms,
                max_ms,
            } => {
                let bytes_per_sec = mbps * 1_000_000.0 / 8.0;
                let tx_secs = ip_len as f64 / bytes_per_sec;
                let backlog_ms =
                    self.busy_until.saturating_duration_since(now).as_secs_f64() * 1000.0;
                if backlog_ms + tx_secs * 1000.0 > max_ms {
                    self.drops.queue += 1;
                    return None;
                }
                if soft_ms < max_ms && backlog_ms > soft_ms {
                    let p = ((backlog_ms - soft_ms) / (max_ms - soft_ms)).clamp(0.0, 0.95);
                    if ch.rng.r#gen::<f64>() < p {
                        self.drops.queue += 1;
                        return None;
                    }
                }
                let finish = self.busy_until.max(now) + Duration::from_secs_f64(tx_secs);
                self.busy_until = finish;
                finish.saturating_duration_since(now)
            }
            RateLimit::Policer { .. } => {
                if self.tokens < ip_len as f64 {
                    self.drops.policer += 1;
                    return None;
                }
                self.tokens -= ip_len as f64;
                Duration::ZERO
            }
        };

        if ch.sample_loss(self.cfg.loss) {
            self.drops.loss += 1;
            return None;
        }

        let jitter_ms = match self.cfg.jitter {
            Jitter::None => 0.0,
            Jitter::LogNormal { median_ms, sigma } if sigma <= 0.0 => {
                ch.rng.gen_range(0.0..=median_ms)
            }
            Jitter::LogNormal { median_ms, sigma } => {
                sample_lognormal(&mut ch.rng, median_ms, sigma).min(median_ms * 12.0)
            }
        };
        let delay_ms =
            (self.cfg.base_delay_ms + queue_delay.as_secs_f64() * 1000.0 + jitter_ms).max(0.0);

        // Single-path jitter preserves FIFO packet order; only `reorder_prob` causes out-of-order delivery.
        let mut arrival = (now + Duration::from_secs_f64(delay_ms / 1000.0)).max(self.last_arrival);
        self.last_arrival = arrival;
        if self.cfg.reorder_prob > 0.0 && ch.rng.r#gen::<f64>() < self.cfg.reorder_prob {
            arrival += Duration::from_secs_f64(ch.rng.gen_range(8.0..=25.0) / 1000.0);
        }
        Some(arrival.saturating_duration_since(now))
    }
}

enum Hop {
    HostDownlink,
    HostSocket,
    ViewerDownlink(String),
    ViewerSocket(String),
}

struct InFlight {
    deliver_at: Instant,
    seq: u64,
    src: SocketAddr,
    hop: Hop,
    data: Vec<u8>,
}

impl PartialEq for InFlight {
    fn eq(&self, other: &Self) -> bool {
        self.deliver_at == other.deliver_at && self.seq == other.seq
    }
}
impl Eq for InFlight {}
impl PartialOrd for InFlight {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for InFlight {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .deliver_at
            .cmp(&self.deliver_at)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

struct ViewerLink {
    public_addr: SocketAddr,
    downlink: LinkState,
    uplink: LinkState,
    recv_buf: VecDeque<(SocketAddr, Vec<u8>)>,
}

struct Net {
    now: Instant,
    seed: u64,
    host_addr: SocketAddr,
    host_uplink: LinkState,
    host_downlink: LinkState,
    host_would_block_prob: f64,
    wb_media_rng: StdRng,
    wb_ctrl_rng: StdRng,
    viewers: BTreeMap<String, ViewerLink>,
    addr_to_viewer: HashMap<SocketAddr, String>,
    in_flight: BinaryHeap<InFlight>,
    next_seq: u64,
    host_recv_buf: VecDeque<(SocketAddr, Vec<u8>)>,
    retired_viewer_drops: Drops,
    host_tx_bytes_total: u64,
    host_tx_pkts_total: u64,
}

impl Net {
    fn new(
        now: Instant,
        host_addr: SocketAddr,
        host_uplink: Link,
        host_downlink: Link,
        seed: u64,
    ) -> Self {
        Self {
            now,
            seed,
            host_addr,
            host_uplink: LinkState::new(host_uplink, now, derive_seed(seed, "host:up")),
            host_downlink: LinkState::new(host_downlink, now, derive_seed(seed, "host:down")),
            host_would_block_prob: 0.0,
            wb_media_rng: StdRng::seed_from_u64(derive_seed(seed, "host:wb:media")),
            wb_ctrl_rng: StdRng::seed_from_u64(derive_seed(seed, "host:wb:ctrl")),
            viewers: BTreeMap::new(),
            addr_to_viewer: HashMap::new(),
            in_flight: BinaryHeap::new(),
            next_seq: 0,
            host_recv_buf: VecDeque::new(),
            retired_viewer_drops: Drops::default(),
            host_tx_bytes_total: 0,
            host_tx_pkts_total: 0,
        }
    }

    fn push_in_flight(&mut self, deliver_at: Instant, src: SocketAddr, hop: Hop, data: Vec<u8>) {
        self.next_seq += 1;
        self.in_flight.push(InFlight {
            deliver_at,
            seq: self.next_seq,
            src,
            hop,
            data,
        });
    }

    fn add_viewer(&mut self, id: String, addr: SocketAddr, downlink: Link, uplink: Link) {
        let down_seed = derive_seed(self.seed, &format!("viewer:{id}:down"));
        let up_seed = derive_seed(self.seed, &format!("viewer:{id}:up"));
        self.addr_to_viewer.insert(addr, id.clone());
        self.viewers.insert(
            id,
            ViewerLink {
                public_addr: addr,
                downlink: LinkState::new(downlink, self.now, down_seed),
                uplink: LinkState::new(uplink, self.now, up_seed),
                recv_buf: VecDeque::new(),
            },
        );
    }

    fn remove_viewer(&mut self, id: &str) {
        if let Some(link) = self.viewers.remove(id) {
            self.addr_to_viewer.remove(&link.public_addr);
            self.retired_viewer_drops += link.downlink.drops;
            self.retired_viewer_drops += link.uplink.drops;
        }
    }

    fn rebind_viewer(&mut self, id: &str, new_port: u16) {
        if let Some(link) = self.viewers.get_mut(id) {
            let new_addr = SocketAddr::new(link.public_addr.ip(), new_port);
            self.addr_to_viewer.remove(&link.public_addr);
            link.public_addr = new_addr;
            self.addr_to_viewer.insert(new_addr, id.to_string());
        }
    }

    fn viewer_drops(&self) -> Drops {
        let mut total = self.retired_viewer_drops;
        for link in self.viewers.values() {
            total += link.downlink.drops;
            total += link.uplink.drops;
        }
        total
    }

    fn send_from_host(&mut self, data: &[u8], dest: SocketAddr) {
        self.host_tx_bytes_total += data.len() as u64;
        self.host_tx_pkts_total += 1;
        let Some(d) = self
            .host_uplink
            .sample(self.now, data.len(), is_rtp_media(data))
        else {
            return;
        };
        let Some(vid) = self.addr_to_viewer.get(&dest).cloned() else {
            return;
        };
        self.push_in_flight(
            self.now + d,
            self.host_addr,
            Hop::ViewerDownlink(vid),
            data.to_vec(),
        );
    }

    fn send_from_viewer(&mut self, id: &str, data: &[u8]) {
        let Some(vlink) = self.viewers.get_mut(id) else {
            return;
        };
        let src = vlink.public_addr;
        let Some(d) = vlink
            .uplink
            .sample(self.now, data.len(), is_rtp_media(data))
        else {
            return;
        };
        self.push_in_flight(self.now + d, src, Hop::HostDownlink, data.to_vec());
    }

    fn next_delivery(&self) -> Option<Instant> {
        self.in_flight.peek().map(|p| p.deliver_at)
    }

    fn deliver_due(&mut self, now: Instant) {
        self.now = now;
        while self.in_flight.peek().is_some_and(|p| p.deliver_at <= now) {
            let pkt = self.in_flight.pop().unwrap();
            match pkt.hop {
                Hop::HostDownlink => {
                    if let Some(d) = self.host_downlink.sample(
                        pkt.deliver_at,
                        pkt.data.len(),
                        is_rtp_media(&pkt.data),
                    ) {
                        self.push_in_flight(pkt.deliver_at + d, pkt.src, Hop::HostSocket, pkt.data);
                    }
                }
                Hop::HostSocket => {
                    if self.host_downlink.cfg.blackout {
                        self.host_downlink.drops.blackout += 1;
                    } else {
                        self.host_recv_buf.push_back((pkt.src, pkt.data));
                    }
                }
                Hop::ViewerDownlink(vid) => {
                    let is_media = is_rtp_media(&pkt.data);
                    let delay = self
                        .viewers
                        .get_mut(&vid)
                        .and_then(|v| v.downlink.sample(pkt.deliver_at, pkt.data.len(), is_media));
                    if let Some(d) = delay {
                        self.push_in_flight(
                            pkt.deliver_at + d,
                            pkt.src,
                            Hop::ViewerSocket(vid),
                            pkt.data,
                        );
                    }
                }
                Hop::ViewerSocket(vid) => {
                    if let Some(v) = self.viewers.get_mut(&vid) {
                        if v.downlink.cfg.blackout {
                            v.downlink.drops.blackout += 1;
                        } else if v.recv_buf.len() >= VIEWER_RECV_BUF_PACKETS {
                            v.downlink.drops.recv_buf += 1;
                        } else {
                            v.recv_buf.push_back((pkt.src, pkt.data));
                        }
                    }
                }
            }
        }
    }

    fn pop_viewer_packet(&mut self, id: &str) -> Option<(SocketAddr, Vec<u8>)> {
        self.viewers.get_mut(id)?.recv_buf.pop_front()
    }
}

struct HostTransport<'a>(&'a RefCell<Net>);

impl UdpTransport for HostTransport<'_> {
    fn send_to(&self, buf: &[u8], addr: SocketAddr) -> io::Result<usize> {
        let mut n = self.0.borrow_mut();
        let prob = n.host_would_block_prob;
        if prob > 0.0 {
            let wb_rng = if is_rtp_media(buf) {
                &mut n.wb_media_rng
            } else {
                &mut n.wb_ctrl_rng
            };
            if wb_rng.gen_bool(prob) {
                return Err(io::Error::from(ErrorKind::WouldBlock));
            }
        }
        n.send_from_host(buf, addr);
        Ok(buf.len())
    }

    fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        match self.0.borrow_mut().host_recv_buf.pop_front() {
            Some((src, data)) => {
                let n = data.len().min(buf.len());
                buf[..n].copy_from_slice(&data[..n]);
                Ok((n, src))
            }
            None => Err(io::Error::from(ErrorKind::WouldBlock)),
        }
    }
}

// ---------------------------------------------------------------------------
// 2. CBR Media Source (Direct ingest by default; optional PLI-capable ingest)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Source {
    bitrate_kbps: u32,
    fps: u32,
    gop_frames: u32,
    keyframe_mult: f64,
    vbr_sigma: f64,
    frame_jitter_ms: f64,
    stall_poisson_mean: Option<Duration>,
    stall_duration: Duration,
    stall_dur_sigma: f64,
    stall_stop_at: Option<Duration>,
    /// `None` = direct ingest mode (ignores PLIs); `Some(d)` = PLI-capable ingest cooldown.
    pli_cooldown: Option<Duration>,
}

impl Source {
    fn cbr(bitrate_kbps: u32, fps: u32) -> Self {
        let fps = fps.max(1);
        Self {
            bitrate_kbps: bitrate_kbps.max(100),
            fps,
            gop_frames: fps.saturating_mul(2).max(1),
            keyframe_mult: 5.0,
            vbr_sigma: 0.0,
            frame_jitter_ms: 0.0,
            stall_poisson_mean: None,
            stall_duration: Duration::from_millis(200),
            stall_dur_sigma: 0.0,
            stall_stop_at: None,
            pli_cooldown: None,
        }
    }

    fn keyframe_mult(mut self, mult: f64) -> Self {
        self.keyframe_mult = mult.max(1.0);
        self
    }

    fn vbr_sigma(mut self, sigma: f64) -> Self {
        self.vbr_sigma = sigma.clamp(0.0, 1.0);
        self
    }

    fn frame_jitter_ms(mut self, jitter_ms: f64) -> Self {
        self.frame_jitter_ms = jitter_ms.max(0.0);
        self
    }

    fn stall_poisson(mut self, mean_interval: Duration, median_dur: Duration, sigma: f64) -> Self {
        self.stall_poisson_mean = Some(mean_interval.max(Duration::from_millis(250)));
        self.stall_duration = median_dur.max(Duration::from_millis(20));
        self.stall_dur_sigma = sigma.clamp(0.0, 1.2);
        self
    }

    fn stall_stop_at(mut self, stop_at: Duration) -> Self {
        self.stall_stop_at = Some(stop_at);
        self
    }

    fn pli_cooldown(mut self, cooldown: Duration) -> Self {
        self.pli_cooldown = Some(cooldown);
        self
    }

    fn frame_sizes(&self) -> (usize, usize) {
        let fps = self.fps.max(1);
        let gop = self.gop_frames.max(1) as f64;
        let bytes_per_sec = self.bitrate_kbps as f64 * 1_000.0 / 8.0;
        let avg_bytes = bytes_per_sec / fps as f64;
        let keyframe_bytes = (avg_bytes * self.keyframe_mult.clamp(1.0, gop))
            .min(bytes_per_sec) // loose 1.0s OBS VBV sanity cap
            .round()
            .max(1_000.0) as usize;
        let pframe_bytes = if gop > 1.0 {
            ((avg_bytes * gop - keyframe_bytes as f64) / (gop - 1.0))
                .round()
                .max(200.0) as usize
        } else {
            keyframe_bytes
        };
        (keyframe_bytes, pframe_bytes)
    }
}

struct SourceState {
    cfg: Source,
    rng: StdRng,
    frame_interval: Duration,
    keyframe_bytes: usize,
    pframe_bytes: usize,
    frame_idx: u64,
    audio_idx: u64,
    nominal_frame_at: Instant,
    next_frame_at: Instant,
    next_audio_at: Instant,
    next_stall_at: Option<Instant>,
    stall_stop_at: Option<Instant>,
    stall_until: Option<Instant>,
    stalled_frames: u32,
    pending_pli: bool,
    last_pli_at: Option<Instant>,
}

impl SourceState {
    fn new(cfg: Source, start: Instant, seed: u64) -> Self {
        let fps = cfg.fps.max(1);
        let (keyframe_bytes, pframe_bytes) = cfg.frame_sizes();
        let stall_stop_at = cfg.stall_stop_at.map(|d| start + d);
        let mut s = Self {
            next_stall_at: None,
            stall_stop_at,
            cfg,
            rng: StdRng::seed_from_u64(derive_seed(seed, "source")),
            frame_interval: Duration::from_secs_f64(1.0 / fps as f64),
            keyframe_bytes,
            pframe_bytes,
            frame_idx: 0,
            audio_idx: 0,
            nominal_frame_at: start,
            next_frame_at: start,
            next_audio_at: start,
            stall_until: None,
            stalled_frames: 0,
            pending_pli: false,
            last_pli_at: None,
        };
        s.next_stall_at = s.schedule_next_stall(start);
        s
    }

    fn schedule_next_stall(&mut self, from: Instant) -> Option<Instant> {
        let mean = self.cfg.stall_poisson_mean?;
        let wait_s = sample_exponential(&mut self.rng, mean.as_secs_f64()).clamp(0.5, 120.0);
        let next = from + Duration::from_secs_f64(wait_s);
        self.stall_stop_at
            .map_or(Some(next), |stop| (next < stop).then_some(next))
    }

    fn video_config(&self) -> DirectVideoConfig {
        DirectVideoConfig {
            codec: VideoCodec::H264,
            extra_data: vec![
                0, 0, 0, 1, 0x67, 0x64, 0x00, 0x28, 0xAC, 0xD9, // SPS
                0, 0, 0, 1, 0x68, 0xEB, 0xEC, 0xB2, // PPS
            ],
        }
    }

    fn set_bitrate_kbps(&mut self, bitrate_kbps: u32) {
        self.cfg.bitrate_kbps = bitrate_kbps.max(100);
        (self.keyframe_bytes, self.pframe_bytes) = self.cfg.frame_sizes();
    }

    fn request_pli(&mut self, now: Instant) -> bool {
        let Some(cooldown) = self.cfg.pli_cooldown else {
            return false;
        };
        if self
            .last_pli_at
            .is_none_or(|last| now.saturating_duration_since(last) >= cooldown)
        {
            self.pending_pli = true;
            self.last_pli_at = Some(now);
            true
        } else {
            false
        }
    }

    fn next_deadline(&self) -> Instant {
        let mut next = self.stall_until.unwrap_or(self.next_frame_at);
        if self.stall_until.is_none()
            && let Some(stall_at) = self.next_stall_at
        {
            next = next.min(stall_at);
        }
        next.min(self.next_audio_at)
    }

    fn schedule_next_frame(&mut self, now: Instant) {
        self.nominal_frame_at += self.frame_interval;
        if self.cfg.frame_jitter_ms <= 0.0 {
            self.next_frame_at = self.nominal_frame_at;
            return;
        }
        let max_j = self
            .cfg
            .frame_jitter_ms
            .min(self.frame_interval.as_secs_f64() * 400.0);
        let delta_ms = self.rng.gen_range(-max_j..=max_j);
        let target = if delta_ms >= 0.0 {
            self.nominal_frame_at + Duration::from_secs_f64(delta_ms / 1000.0)
        } else {
            self.nominal_frame_at
                .checked_sub(Duration::from_secs_f64(-delta_ms / 1000.0))
                .unwrap_or(now)
        };
        self.next_frame_at = target.max(now + Duration::from_millis(1));
    }

    /// Returns `Some(stall_duration)` when an encoder stall starts during this poll.
    fn poll(&mut self, now: Instant, out: &mut Vec<EncodedFrame>) -> Option<Duration> {
        out.clear();
        while self.next_audio_at <= now {
            let pts = self.audio_idx as i64;
            self.audio_idx += 1;
            out.push(EncodedFrame {
                is_video: false,
                is_keyframe: true,
                pts,
                timebase_num: 1,
                timebase_den: 50,
                data: vec![0xFCu8; AUDIO_FRAME_BYTES],
            });
            self.next_audio_at += AUDIO_FRAME_INTERVAL;
        }
        if let Some(until) = self.stall_until {
            if now < until {
                return None;
            }
            self.stall_until = None;
            let burst = self.stalled_frames.min(16);
            self.stalled_frames = 0;
            for _ in 0..burst {
                out.push(self.make_video_frame());
            }
            self.nominal_frame_at = now;
            self.schedule_next_frame(now);
            return None;
        }
        if let Some(stall_at) = self.next_stall_at
            && now >= stall_at
        {
            if self.stall_stop_at.is_some_and(|stop| now >= stop) {
                self.next_stall_at = None;
            } else {
                let dur = if self.cfg.stall_dur_sigma > 0.0 {
                    let ms = sample_lognormal(
                        &mut self.rng,
                        self.cfg.stall_duration.as_secs_f64() * 1_000.0,
                        self.cfg.stall_dur_sigma,
                    )
                    .clamp(30.0, 1_500.0);
                    Duration::from_secs_f64(ms / 1_000.0)
                } else {
                    self.cfg.stall_duration
                };
                self.stalled_frames = (dur.as_secs_f64() / self.frame_interval.as_secs_f64())
                    .round()
                    .max(1.0) as u32;
                self.stall_until = Some(now + dur);
                self.next_stall_at = self.schedule_next_stall(now + dur);
                return Some(dur);
            }
        }
        while self.next_frame_at <= now {
            out.push(self.make_video_frame());
            self.schedule_next_frame(now);
        }
        None
    }

    fn make_video_frame(&mut self) -> EncodedFrame {
        let is_kf = self
            .frame_idx
            .is_multiple_of(self.cfg.gop_frames.max(1) as u64)
            || self.pending_pli;
        self.pending_pli = false;
        let base_size = if is_kf {
            self.keyframe_bytes
        } else {
            self.pframe_bytes
        };
        let size = if self.cfg.vbr_sigma > 0.0 {
            let mult = if is_kf {
                sample_lognormal(&mut self.rng, 1.0, self.cfg.vbr_sigma * 0.35).clamp(0.80, 1.30)
            } else {
                sample_lognormal(&mut self.rng, 1.0, self.cfg.vbr_sigma).clamp(0.40, 2.50)
            };
            (base_size as f64 * mult).round().max(200.0) as usize
        } else {
            base_size
        };
        let mut data = vec![0xAAu8; size + 5];
        data[0..4].copy_from_slice(&[0, 0, 0, 1]);
        data[4] = if is_kf { 0x65 } else { 0x41 };
        let pts = self.frame_idx as i64;
        self.frame_idx += 1;
        EncodedFrame {
            is_video: true,
            is_keyframe: is_kf,
            pts,
            timebase_num: 1,
            timebase_den: self.cfg.fps.max(1),
            data,
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Real str0m Viewer + Jitter Buffer & GOP Decodability Tracker
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MediaState {
    video: bool,
    audio: bool,
}

impl MediaState {
    const PLAYING: Self = Self {
        video: true,
        audio: true,
    };
    const AUDIO_ONLY: Self = Self {
        video: false,
        audio: true,
    };
    const VIDEO_ONLY: Self = Self {
        video: true,
        audio: false,
    };
    const PAUSED: Self = Self {
        video: false,
        audio: false,
    };
    const ALL: [Self; 4] = [
        Self::PLAYING,
        Self::AUDIO_ONLY,
        Self::VIDEO_ONLY,
        Self::PAUSED,
    ];

    fn label(self) -> &'static str {
        match (self.video, self.audio) {
            (true, true) => "v=1,a=1",
            (false, true) => "v=0,a=1",
            (true, false) => "v=1,a=0",
            (false, false) => "v=0,a=0",
        }
    }
}

#[derive(Debug, Clone)]
struct ViewerSpec {
    id: String,
    expect_connect: bool,
    join_at: Duration,
    leave_at: Option<Duration>,
    initial_media: MediaState,
    downlink: Link,
    uplink: Link,
}

impl ViewerSpec {
    fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            expect_connect: true,
            join_at: Duration::ZERO,
            leave_at: None,
            initial_media: MediaState::PLAYING,
            downlink: Link::new(),
            uplink: Link::new(),
        }
    }

    fn initial_media(mut self, media: MediaState) -> Self {
        self.initial_media = media;
        self
    }

    fn downlink(mut self, link: Link) -> Self {
        self.downlink = link;
        self
    }

    fn uplink(mut self, link: Link) -> Self {
        self.uplink = link;
        self
    }

    fn join_at(mut self, at: Duration) -> Self {
        self.join_at = at;
        self
    }

    fn leave_at(mut self, at: Duration) -> Self {
        self.leave_at = Some(at);
        self
    }

    fn blackholed_handshake(mut self) -> Self {
        self.expect_connect = false;
        self.downlink.blackout = true;
        self.uplink.blackout = true;
        self
    }
}

#[derive(Clone, Copy)]
struct SentFrameMeta {
    pkts: usize,
    frame_idx: u64,
    is_keyframe: bool,
    emitted_at: Instant,
}

#[derive(Debug, Clone)]
struct ViewerTick {
    t_secs: u64,
    frames_completed: u64,
    /// Raw decode *events*. Kept only to detect numerator/denominator inconsistency;
    /// decodability itself is measured on `frames_decodable_contiguous`.
    frames_decodable: u64,
    /// Decode events that advanced the decoded-index span by exactly one frame.
    frames_decodable_contiguous: u64,
    /// Decodes making no forward progress within this tick window.
    frames_late_or_duplicate: u64,
    frames_decodable_expected: u64,
    frames_expected: u64,
    e2e_p95_ms: Option<u64>,
}

#[derive(Default)]
struct ViewerTelemetry {
    joined_at: Option<Instant>,
    connected_at: Option<Instant>,
    first_decoded_frame_idx: Option<u64>,
    last_expected_frame_idx: Option<u64>,
    ttff_ms: Option<u64>,
    audio_pkts_rx: u64,
    audio_pkts_expected: u64,
    frames_completed: u64,
    frames_decodable: u64,
    frames_decodable_contiguous: u64,
    frames_gap_frames: u64,
    frames_late_or_duplicate: u64,
    frames_blocked_awaiting_kf: u64,
    frames_expected: u64,
    max_freeze_ms: u64,
    plis_sent: u64,
    rtt_samples_ms: Vec<u64>,
    e2e_latency_ms: Vec<u64>,
    ticks: Vec<ViewerTick>,
    prev_fc: u64,
    prev_fd: u64,
    prev_fdc: u64,
    prev_lod: u64,
    prev_fde: Option<u64>,
    prev_fe: u64,
    prev_e2e_len: usize,
}

impl ViewerTelemetry {
    /// Size of the decoded-index span: the frame indices a viewer could have decoded
    /// between its first decoded frame and the last frame offered to it. `None` means the
    /// span is not defined yet; callers must report that as *undetermined* rather than
    /// substitute a fallback that silently yields 100%.
    fn post_kf_expected(&self) -> Option<u64> {
        match (self.first_decoded_frame_idx, self.last_expected_frame_idx) {
            (Some(first), Some(last)) if last >= first => Some(last - first + 1),
            _ => None,
        }
    }

    fn snapshot_tick(&mut self, t_secs: u64) {
        let cur_fde = self.post_kf_expected();
        let fde_delta = match (cur_fde, self.prev_fde) {
            (Some(cur), Some(prev)) if cur >= prev => cur - prev,
            _ => 0,
        };
        let mut e2e = self.e2e_latency_ms[self.prev_e2e_len..].to_vec();
        self.prev_e2e_len = self.e2e_latency_ms.len();
        e2e.sort_unstable();

        self.ticks.push(ViewerTick {
            t_secs,
            frames_completed: self.frames_completed.saturating_sub(self.prev_fc),
            frames_decodable: self.frames_decodable.saturating_sub(self.prev_fd),
            frames_decodable_contiguous: self
                .frames_decodable_contiguous
                .saturating_sub(self.prev_fdc),
            frames_late_or_duplicate: self.frames_late_or_duplicate.saturating_sub(self.prev_lod),
            frames_decodable_expected: fde_delta,
            frames_expected: self.frames_expected.saturating_sub(self.prev_fe),
            e2e_p95_ms: percentile(&e2e, 0.95),
        });
        self.prev_fc = self.frames_completed;
        self.prev_fd = self.frames_decodable;
        self.prev_fdc = self.frames_decodable_contiguous;
        self.prev_lod = self.frames_late_or_duplicate;
        self.prev_fde = cur_fde;
        self.prev_fe = self.frames_expected;
    }
}

struct RxFrame {
    seqs: HashSet<u16>,
    completed: bool,
}

#[derive(Clone, Copy)]
struct CompletedFrame {
    is_keyframe: bool,
    completed_at: Instant,
    emitted_at: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ViewerStall {
    None,
    ReadOnly,
    Frozen,
}

impl ViewerStall {
    fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ReadOnly => "read_only",
            Self::Frozen => "frozen",
        }
    }
}

struct Viewer {
    id: String,
    expect_connect: bool,
    local_addr: SocketAddr,
    rtc: Rtc,
    next_timeout: Instant,
    stall: ViewerStall,
    player_channel: ChannelId,
    player_channel_open: bool,
    media: MediaState,
    pending_media: Option<MediaState>,
    video_mid: Option<Mid>,
    audio_mid: Option<Mid>,
    audio_pts: Vec<Pt>,
    telemetry: ViewerTelemetry,
    last_decoded_frame_at: Option<Instant>,
    last_decoded_frame_idx: Option<u64>,
    /// Highest decoded frame index seen, never decreasing. `last_decoded_frame_idx` tracks
    /// the most recent decode and can move backwards on out-of-order delivery, so it cannot
    /// be used as the reference for contiguous-progress accounting.
    decoded_high_water: Option<u64>,
    needs_keyframe: bool,
    last_pli_sent_at: Option<Instant>,
    rx_frames: HashMap<u32, RxFrame>,
    rx_frame_order: VecDeque<u32>,
    ready_frames: BTreeMap<u64, CompletedFrame>,
}

impl Viewer {
    fn new(
        now: Instant,
        id: String,
        expect_connect: bool,
        initial_media: MediaState,
        local_addr: SocketAddr,
    ) -> (Self, String, SdpPendingOffer) {
        let mut rtc = RtcConfig::new()
            .set_rtp_mode(true)
            .set_stats_interval(Some(Duration::from_secs(1)))
            .build(now);
        rtc.add_local_candidate(Candidate::host(local_addr, "udp").unwrap());

        let mut change = rtc.sdp_api();
        let video_mid = change.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
        let audio_mid = change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
        let player_channel = change.add_channel("player".to_string());
        let (offer, pending) = change.apply().unwrap();

        let v = Self {
            id,
            expect_connect,
            local_addr,
            rtc,
            next_timeout: now,
            stall: ViewerStall::None,
            player_channel,
            player_channel_open: false,
            media: initial_media,
            pending_media: None,
            video_mid: Some(video_mid),
            audio_mid: Some(audio_mid),
            audio_pts: Vec::new(),
            telemetry: ViewerTelemetry {
                joined_at: Some(now),
                ..ViewerTelemetry::default()
            },
            last_decoded_frame_at: None,
            last_decoded_frame_idx: None,
            decoded_high_water: None,
            needs_keyframe: false,
            last_pli_sent_at: None,
            rx_frames: HashMap::new(),
            rx_frame_order: VecDeque::new(),
            ready_frames: BTreeMap::new(),
        };
        (v, offer.to_sdp_string(), pending)
    }

    fn accept_answer(&mut self, pending: SdpPendingOffer, answer_sdp: &str) -> Result<(), String> {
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

    fn handle_receive(&mut self, now: Instant, src: SocketAddr, data: &[u8]) {
        if let Ok(r) = Receive::new(Protocol::Udp, src, self.local_addr, data) {
            let _ = self.rtc.handle_input(Input::Receive(now, r));
        }
    }

    /// Maximum wait for a missing frame (NACK/RTX recovery budget) before requesting a PLI.
    fn jitter_buffer_wait(&self) -> Duration {
        let Some(&rtt_ms) = self.telemetry.rtt_samples_ms.last() else {
            return JITTER_BUFFER_MIN_WAIT;
        };
        let budget_ms = (rtt_ms as f64 * 1.5 + 80.0).round() as u64;
        Duration::from_millis(budget_ms).clamp(JITTER_BUFFER_MIN_WAIT, JITTER_BUFFER_MAX_WAIT)
    }

    fn next_wakeup(&self) -> Instant {
        self.ready_frames
            .values()
            .next()
            .map_or(self.next_timeout, |f| {
                self.next_timeout
                    .min(f.completed_at + self.jitter_buffer_wait())
            })
    }

    fn is_connected(&self) -> bool {
        self.telemetry.connected_at.is_some()
    }

    fn handle_timeout(&mut self, now: Instant) {
        if now >= self.next_timeout && self.rtc.is_alive() {
            let _ = self.rtc.handle_input(Input::Timeout(now));
        }
        self.flush_jitter_buffer(now);

        let frozen = self
            .last_decoded_frame_at
            .or(self.telemetry.connected_at)
            .is_some_and(|last| now.saturating_duration_since(last) >= Duration::from_millis(500));
        if self.is_connected()
            && self.rtc.is_alive()
            && self.stall == ViewerStall::None
            && self.media.video
            && (frozen || self.needs_keyframe)
            && let Some(mid) = self.video_mid
            && self
                .last_pli_sent_at
                .is_none_or(|t| now.saturating_duration_since(t) >= Duration::from_secs(1))
            && let Some(rx) = self.rtc.direct_api().stream_rx_by_mid(mid, None)
        {
            rx.request_keyframe(KeyframeRequestKind::Pli);
            self.last_pli_sent_at = Some(now);
            self.telemetry.plis_sent += 1;
        }
    }

    fn record_freeze_gap(&mut self, now: Instant) {
        if let Some(prev) = self.last_decoded_frame_at {
            let gap_ms = now.saturating_duration_since(prev).as_millis() as u64;
            self.telemetry.max_freeze_ms = self.telemetry.max_freeze_ms.max(gap_ms);
        }
    }

    fn decode_frame(&mut self, now: Instant, frame_idx: u64, f: CompletedFrame) {
        self.telemetry.frames_decodable += 1;
        // Decodability is a ratio against the decoded-index span, so only contiguous
        // progress may feed the numerator. Re-decodes of the same index (PLI / keyframe
        // restart) and indices skipped past are accounted separately instead of inflating
        // the numerator above its denominator.
        //
        // The comparison must use a monotonic high-water mark, not `last_decoded_frame_idx`:
        // a late frame arriving out of order moves that field backwards, which would let the
        // next frames re-increment indices already counted and inflate the numerator again.
        match self.decoded_high_water {
            // First decode anchors the span; count it as decoded.
            None => {
                self.telemetry.frames_decodable_contiguous += 1;
                self.decoded_high_water = Some(frame_idx);
            }
            Some(prev) if frame_idx > prev => {
                self.telemetry.frames_gap_frames += frame_idx - prev - 1;
                if frame_idx == prev + 1 {
                    self.telemetry.frames_decodable_contiguous += 1;
                }
                self.decoded_high_water = Some(frame_idx);
            }
            // Same index re-decoded, or a late frame behind the high-water mark: a delivery
            // anomaly, but never numerator progress.
            Some(_) => self.telemetry.frames_late_or_duplicate += 1,
        }
        self.last_decoded_frame_idx = Some(frame_idx);
        self.needs_keyframe = false;
        if self.telemetry.first_decoded_frame_idx.is_none() {
            self.telemetry.first_decoded_frame_idx = Some(frame_idx);
            self.telemetry.ttff_ms = self
                .telemetry
                .joined_at
                .map(|j| now.saturating_duration_since(j).as_millis() as u64);
        } else {
            self.record_freeze_gap(now);
        }
        self.last_decoded_frame_at = Some(now);
        self.telemetry
            .e2e_latency_ms
            .push(now.saturating_duration_since(f.emitted_at).as_millis() as u64);
    }

    fn try_decode_keyframe(&mut self, now: Instant) -> bool {
        let Some(kf_idx) = self
            .ready_frames
            .iter()
            .find(|(_, f)| f.is_keyframe)
            .map(|(&idx, _)| idx)
        else {
            return false;
        };
        self.ready_frames.retain(|&idx, _| idx >= kf_idx);
        let f = self.ready_frames.remove(&kf_idx).unwrap();
        self.decode_frame(now, kf_idx, f);
        true
    }

    fn flush_jitter_buffer(&mut self, now: Instant) {
        let max_wait = self.jitter_buffer_wait();
        loop {
            let Some(prev) = self.last_decoded_frame_idx else {
                if !self.try_decode_keyframe(now) {
                    self.ready_frames
                        .retain(|_, f| now.saturating_duration_since(f.completed_at) <= max_wait);
                    break;
                }
                continue;
            };

            self.ready_frames.retain(|&idx, _| idx > prev);
            if let Some(next_f) = self.ready_frames.remove(&(prev + 1)) {
                self.decode_frame(now, prev + 1, next_f);
                continue;
            }
            if self.needs_keyframe {
                if !self.try_decode_keyframe(now) {
                    // Retain recent P-frames within the RTX window so an in-flight keyframe
                    // completing via RTX can immediately decode the frames behind it.
                    self.ready_frames
                        .retain(|_, f| now.saturating_duration_since(f.completed_at) <= max_wait);
                    break;
                }
                continue;
            }

            let Some(first_f) = self.ready_frames.values().next() else {
                break;
            };
            if now.saturating_duration_since(first_f.completed_at) < max_wait {
                break;
            }
            if self.try_decode_keyframe(now) {
                continue;
            }
            self.needs_keyframe = true;
            self.ready_frames.clear();
            break;
        }
    }

    fn drain(
        &mut self,
        now: Instant,
        sent_frames: &HashMap<u32, SentFrameMeta>,
        net: &RefCell<Net>,
    ) {
        loop {
            match self.rtc.poll_output() {
                Ok(Output::Timeout(t)) => {
                    self.next_timeout = t;
                    break;
                }
                Ok(Output::Transmit(t)) => net.borrow_mut().send_from_viewer(&self.id, &t.contents),
                Ok(Output::Event(Event::Connected)) => {
                    self.telemetry.connected_at = Some(now);
                }
                Ok(Output::Event(Event::ChannelOpen(cid, _))) => {
                    if cid == self.player_channel {
                        self.player_channel_open = true;
                        if let Some(media) = self.pending_media.take() {
                            self.send_media(media);
                        }
                    }
                }
                Ok(Output::Event(Event::MediaAdded(m))) => {
                    if m.kind == MediaKind::Video {
                        self.video_mid = Some(m.mid);
                    } else if m.kind == MediaKind::Audio
                        && let Some(med) = self.rtc.media(m.mid)
                    {
                        self.audio_pts = med.remote_pts().to_vec();
                    }
                }
                Ok(Output::Event(Event::PeerStats(stats))) => {
                    let rtt = stats.rtt.or_else(|| {
                        stats
                            .selected_candidate_pair
                            .and_then(|p| p.current_round_trip_time)
                    });
                    if let Some(r) = rtt {
                        self.telemetry.rtt_samples_ms.push(r.as_millis() as u64);
                    }
                }
                Ok(Output::Event(Event::RtpPacket(pkt))) => {
                    if self.audio_pts.contains(&pkt.header.payload_type) {
                        self.telemetry.audio_pkts_rx += 1;
                        continue;
                    }
                    let ts = pkt.header.timestamp;
                    let frame = self.rx_frames.entry(ts).or_insert_with(|| {
                        self.rx_frame_order.push_back(ts);
                        RxFrame {
                            seqs: HashSet::new(),
                            completed: false,
                        }
                    });
                    frame.seqs.insert(pkt.header.sequence_number);
                    if !frame.completed
                        && let Some(&meta) = sent_frames.get(&ts)
                        && frame.seqs.len() >= meta.pkts
                    {
                        frame.completed = true;
                        self.telemetry.frames_completed += 1;
                        if self
                            .last_decoded_frame_idx
                            .is_none_or(|prev| meta.frame_idx > prev)
                        {
                            self.ready_frames.insert(
                                meta.frame_idx,
                                CompletedFrame {
                                    is_keyframe: meta.is_keyframe,
                                    completed_at: now,
                                    emitted_at: meta.emitted_at,
                                },
                            );
                            self.flush_jitter_buffer(now);
                        }
                    }
                    while self.rx_frame_order.len() > 240 {
                        if let Some(old_ts) = self.rx_frame_order.pop_front() {
                            self.rx_frames.remove(&old_ts);
                        }
                    }
                }
                Ok(Output::Event(_)) => {}
                Err(_) => break,
            }
        }
    }

    fn finalize_freeze(&mut self, end: Instant) {
        self.flush_jitter_buffer(end);
        let Some(conn) = self.telemetry.connected_at else {
            return;
        };
        if self.last_decoded_frame_at.is_some() {
            self.record_freeze_gap(end);
        } else {
            let gap_ms = end.saturating_duration_since(conn).as_millis() as u64;
            if gap_ms > 500 {
                self.telemetry.max_freeze_ms = self.telemetry.max_freeze_ms.max(gap_ms);
            }
        }
    }

    fn set_media(&mut self, media: MediaState) {
        let video_resumed = !self.media.video && media.video;
        self.media = media;
        if video_resumed {
            self.last_decoded_frame_at = None;
            self.needs_keyframe = false;
        }
        if self.player_channel_open {
            self.send_media(media);
        } else {
            self.pending_media = Some(media);
        }
    }

    fn send_media(&mut self, media: MediaState) {
        if let Some(mut ch) = self.rtc.channel(self.player_channel) {
            let msg = format!(r#"{{"video":{},"audio":{}}}"#, media.video, media.audio);
            let _ = ch.write(false, msg.as_bytes());
        }
    }

    fn into_report(mut self, survived: bool) -> ViewerReport {
        self.telemetry.rtt_samples_ms.sort_unstable();
        self.telemetry.e2e_latency_ms.sort_unstable();

        let dec_exp = self.telemetry.post_kf_expected();
        ViewerReport {
            id: self.id,
            connected: self.telemetry.connected_at.is_some(),
            survived,
            frame_delivery_pct: pct(
                self.telemetry.frames_completed,
                self.telemetry.frames_expected,
            ),
            decodable_frame_pct: pct(
                self.telemetry.frames_decodable_contiguous,
                dec_exp.unwrap_or(0),
            ),
            frames_blocked_awaiting_kf: self.telemetry.frames_blocked_awaiting_kf,
            audio_delivery_pct: pct(
                self.telemetry.audio_pkts_rx,
                self.telemetry.audio_pkts_expected,
            ),
            ttff_ms: self.telemetry.ttff_ms,
            rtt_p95_ms: percentile(&self.telemetry.rtt_samples_ms, 0.95),
            e2e_p95_ms: percentile(&self.telemetry.e2e_latency_ms, 0.95),
            max_freeze_ms: self.telemetry.max_freeze_ms,
            plis_sent: self.telemetry.plis_sent,
            ticks: self.telemetry.ticks,
        }
    }
}

// ---------------------------------------------------------------------------
// 4. Simulation World, Event Loop & Report
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum Action {
    SetHostUplink(Link),
    SetHostDownlink(Link),
    SetHostUplinkRate(RateLimit),
    SetHostUplinkLoss(Loss),
    SetHostBlackout(bool),
    SetHostWouldBlock(f64),
    SetSourceBitrate(u32),
    RebindViewer { id: String, new_port: u16 },
    SetViewerStall { id: String, stall: ViewerStall },
    SetViewerMedia { id: String, media: MediaState },
}

struct TimelineTick {
    t_secs: u64,
    active_viewers: usize,
    active_unpaused_viewers: usize,
    tx_mbps: f64,
    host_queue_delay_ms: f64,
    decodable_frame_pct: f64,
    frame_delivery_pct: f64,
    host_drops: Drops,
    relay_udp_drops: u64,
    relay_plis: u64,
    congested: bool,
    in_blackout: bool,
}

struct WindowReport {
    decodable_frame_pct: f64,
    e2e_p95_ms: Option<u64>,
    /// No expected frame index was recorded across the window; the percentage is
    /// meaningless and must not be compared against a threshold.
    undetermined: bool,
    /// Raw decode events exceeded the expected span. `pct()` clamps at 100%, so this
    /// condition is otherwise silently hidden.
    overcount: bool,
    /// Decodes that made no forward progress (same index re-decoded, or a frame arriving
    /// behind the high-water mark). Ordinary delivery behaviour, so this is context for a
    /// low figure rather than a failure on its own.
    late_or_duplicate: u64,
}

struct ViewerReport {
    id: String,
    connected: bool,
    survived: bool,
    frame_delivery_pct: f64,
    decodable_frame_pct: f64,
    /// Frames offered while the session was still awaiting a keyframe. Attribution only:
    /// a low decodability window with a high count here points at keyframe recovery rather
    /// than at packet delivery.
    frames_blocked_awaiting_kf: u64,
    audio_delivery_pct: f64,
    ttff_ms: Option<u64>,
    rtt_p95_ms: Option<u64>,
    e2e_p95_ms: Option<u64>,
    max_freeze_ms: u64,
    plis_sent: u64,
    ticks: Vec<ViewerTick>,
}

fn window_stats(ticks: &[ViewerTick], start_s: u64, end_s: u64) -> WindowReport {
    let (mut fd, mut fde, mut fde_raw, mut lod, mut e2e_max) =
        (0u64, 0u64, 0u64, 0u64, None::<u64>);
    for tick in ticks {
        if tick.t_secs > start_s && tick.t_secs <= end_s {
            fd += tick.frames_decodable_contiguous;
            fde += tick.frames_decodable_expected;
            fde_raw += tick.frames_decodable;
            lod += tick.frames_late_or_duplicate;
            if let Some(p95) = tick.e2e_p95_ms {
                e2e_max = Some(e2e_max.map_or(p95, |cur| cur.max(p95)));
            }
        }
    }
    WindowReport {
        decodable_frame_pct: pct(fd, fde),
        e2e_p95_ms: e2e_max,
        // A window in which the expected span never advanced carries no information.
        // Deciding this per-tick instead would flag any window whose first tick precedes
        // the viewer's first decode, turning slow start-up into a false failure.
        undetermined: fde == 0,
        overcount: fde_raw > fde,
        late_or_duplicate: lod,
    }
}

impl ViewerReport {
    /// Metrics over `(start, end]` in virtual seconds (1-second tick resolution).
    fn window(&self, start: Duration, end: Duration) -> WindowReport {
        window_stats(&self.ticks, start.as_secs(), end.as_secs())
    }
}

struct LiveState<'a> {
    t_secs: u64,
    cleanup_ok: bool,
    unreaped_dead_handshakes: usize,
    mtu_drops: u64,
    viewers: &'a BTreeMap<String, Viewer>,
    relay_sessions: &'a BTreeMap<String, ViewerSession>,
}

impl LiveState<'_> {
    fn viewer_alive(&self, id: &str) -> bool {
        self.viewers
            .get(id)
            .is_some_and(|v| viewer_survived(v, self.relay_sessions))
    }

    fn viewer_window(&self, id: &str, start_s: u64, end_s: u64) -> Option<WindowReport> {
        self.viewers
            .get(id)
            .map(|v| window_stats(&v.telemetry.ticks, start_s, end_s))
    }
}

struct Report {
    seed: u64,
    duration: Duration,
    source_bitrate_kbps: u32,
    host_uplink_drops: Drops,
    host_downlink_drops: Drops,
    viewer_drops: Drops,
    relay_udp_drops: u64,
    relay_pacer_drops: u64,
    relay_send_errors: u64,
    relay_plis: u64,
    congested_pct: f64,
    cleanup_ok: bool,
    unreaped_dead_handshakes: usize,
    had_silent_blackhole: bool,
    viewers: Vec<ViewerReport>,
    events: Vec<(u64, String)>,
    timeline: Vec<TimelineTick>,
    stopped: bool,
}

impl Report {
    fn viewer(&self, id: &str) -> &ViewerReport {
        self.viewers
            .iter()
            .find(|v| v.id == id)
            .unwrap_or_else(|| panic!("viewer '{id}' not found in report"))
    }

    fn summary(&self) -> String {
        let mut s = String::new();
        let _ = writeln!(
            s,
            "=== DST Report (seed={}, {}s, source={}kbps) ===",
            self.seed,
            self.duration.as_secs(),
            self.source_bitrate_kbps,
        );
        let _ = writeln!(
            s,
            "Relay: plis={}, udp_drops={} (pacer={}, send_err={}), congested={:.0}%, cleanup_ok={}, unreaped_dead={}, silent_blackhole={}",
            self.relay_plis,
            self.relay_udp_drops,
            self.relay_pacer_drops,
            self.relay_send_errors,
            self.congested_pct,
            self.cleanup_ok,
            self.unreaped_dead_handshakes,
            self.had_silent_blackhole,
        );
        for (label, d) in [
            ("host_up", &self.host_uplink_drops),
            ("host_down", &self.host_downlink_drops),
            ("viewers", &self.viewer_drops),
        ] {
            let _ = writeln!(
                s,
                "Drops {label:<9}: mtu={} queue={} policer={} loss={} blackout={} recv_buf={}",
                d.mtu, d.queue, d.policer, d.loss, d.blackout, d.recv_buf
            );
        }
        for v in &self.viewers {
            let _ = writeln!(
                s,
                "Viewer {:<12} conn={} surv={} dec={:5.1}% comp={:5.1}% audio={:5.1}% ttff={:?}ms rtt_p95={:?}ms e2e_p95={:?}ms max_frz={}ms plis={}",
                v.id,
                v.connected,
                v.survived,
                v.decodable_frame_pct,
                v.frame_delivery_pct,
                v.audio_delivery_pct,
                v.ttff_ms,
                v.rtt_p95_ms,
                v.e2e_p95_ms,
                v.max_freeze_ms,
                v.plis_sent,
            );
        }
        if !self.events.is_empty() {
            let _ = writeln!(s, "Events:");
            for (t_ms, msg) in &self.events {
                let _ = writeln!(s, "  t={t_ms:>5}ms  {msg}");
            }
        }
        let _ = writeln!(s, "Timeline (1s):");
        for t in &self.timeline {
            let _ = writeln!(
                s,
                "  t={:>2}s v={} tx={:>5.1}M q={:>5.1}ms dec={:>5.1}% comp={:>5.1}% hdrop(q={},p={},l={}) rdrop={} pli={} cong={} blk={}",
                t.t_secs,
                t.active_viewers,
                t.tx_mbps,
                t.host_queue_delay_ms,
                t.decodable_frame_pct,
                t.frame_delivery_pct,
                t.host_drops.queue,
                t.host_drops.policer,
                t.host_drops.loss,
                t.relay_udp_drops,
                t.relay_plis,
                u8::from(t.congested),
                u8::from(t.in_blackout),
            );
        }
        s
    }
}

struct World {
    duration: Duration,
    seed: u64,
    run_meta_detail: String,
    trace: Option<Arc<TraceWriter>>,
    sample_interval: Duration,
    stop: Option<Arc<AtomicBool>>,
    max_peers: usize,
    max_uplink_mbps: f64,
    source: Source,
    host_uplink: Link,
    host_downlink: Link,
    viewers: Vec<ViewerSpec>,
    actions: Vec<(Duration, Action)>,
}

impl World {
    fn new(duration: Duration, seed: u64) -> Self {
        Self {
            duration,
            seed,
            run_meta_detail: String::new(),
            trace: None,
            sample_interval: Duration::from_millis(100),
            stop: None,
            max_peers: 0,
            max_uplink_mbps: 0.0,
            source: Source::cbr(8_000, 60),
            host_uplink: Link::new(),
            host_downlink: Link::new(),
            viewers: Vec::new(),
            actions: Vec::new(),
        }
    }

    fn run_meta_detail(mut self, detail: impl Into<String>) -> Self {
        self.run_meta_detail = detail.into();
        self
    }

    fn trace(mut self, trace: Option<Arc<TraceWriter>>, sample_interval: Duration) -> Self {
        self.trace = trace;
        self.sample_interval = sample_interval.max(Duration::from_millis(1));
        self
    }

    fn stop(mut self, stop: Option<Arc<AtomicBool>>) -> Self {
        self.stop = stop;
        self
    }

    fn admission(mut self, max_peers: usize, max_uplink_mbps: f64) -> Self {
        self.max_peers = max_peers;
        self.max_uplink_mbps = max_uplink_mbps.max(0.0);
        self
    }

    fn source(mut self, source: Source) -> Self {
        self.source = source;
        self
    }

    fn host_uplink(mut self, link: Link) -> Self {
        self.host_uplink = link;
        self
    }

    fn host_downlink(mut self, link: Link) -> Self {
        self.host_downlink = link;
        self
    }

    fn add_viewer(mut self, spec: ViewerSpec) -> Self {
        self.viewers.push(spec);
        self
    }

    fn at(mut self, at: Duration, action: Action) -> Self {
        self.actions.push((at, action));
        self
    }

    fn run_checked(
        self,
        mut on_tick: impl FnMut(&LiveState<'_>) -> Result<(), String>,
    ) -> Result<Report, Box<(String, Report)>> {
        enum Scheduled {
            Disconnect(String),
            Action(Action),
            Spawn(ViewerSpec),
        }

        let t0 = Instant::now();
        let end_time = t0 + self.duration;

        // Deterministic same-timestamp order: Disconnect (0) -> host/network Action (1) -> Spawn (2).
        let mut schedule: Vec<(Instant, u8, Scheduled)> = Vec::new();
        for (at, action) in self.actions {
            schedule.push((t0 + at, 1, Scheduled::Action(action)));
        }
        for v in self.viewers {
            if let Some(leave) = v.leave_at {
                schedule.push((t0 + leave, 0, Scheduled::Disconnect(v.id.clone())));
            }
            schedule.push((t0 + v.join_at, 2, Scheduled::Spawn(v)));
        }
        schedule.sort_by_key(|(at, order, _)| (*at, *order));

        let source_bitrate_kbps = self.source.bitrate_kbps;
        let mut host_blackout_in_tick = self.host_uplink.blackout;

        let host_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let net = RefCell::new(Net::new(
            t0,
            host_addr,
            self.host_uplink,
            self.host_downlink,
            self.seed,
        ));
        let bound = BoundCandidates {
            local_port: host_addr.port(),
            loopback_addr: host_addr,
            host_addr,
            v6_host_addr: None,
            is_dual_stack: false,
            stun_target: None,
            last_stun_refresh: None,
            rtx_enabled: true,
            candidates: vec![Candidate::host(host_addr, "udp").unwrap()],
        };

        let mut source = SourceState::new(self.source, t0, self.seed);
        let mut packetizer = FramePacketizer::new(&source.video_config());
        let video_spec = Some(packetizer.video_spec());
        let counters = ShardCounters::new();
        let mut metrics = RelayMetrics::new(t0);
        let mut relay_sessions: BTreeMap<String, ViewerSession> = BTreeMap::new();
        let mut addr_to_viewer: HashMap<SocketAddr, String> = HashMap::new();
        let mut pacer = ShardPacer::new(t0);
        let mut congested = false;
        let (pli_tx, mut pli_rx) = mpsc::channel::<()>(64);

        let mut viewers: BTreeMap<String, Viewer> = BTreeMap::new();
        let mut retired_viewers: Vec<ViewerReport> = Vec::new();
        let mut next_ip: u16 = 10;
        let mut sent_frame_pkts: HashMap<u32, SentFrameMeta> = HashMap::new();
        let mut sent_frame_order: VecDeque<u32> = VecDeque::new();
        let (mut frames_buf, mut rtp_buf, mut udp_buf) = (Vec::new(), Vec::new(), [0u8; 2048]);

        let (mut events, mut timeline) = (Vec::new(), Vec::new());
        let (mut total_ticks, mut congested_ticks) = (0u64, 0u64);
        let mut prev_relay_plis = 0u64;
        let mut prev_host_drops = Drops::default();

        let seed = self.seed;
        let sample_interval = self.sample_interval;
        let max_peers = self.max_peers;
        let max_uplink_mbps = self.max_uplink_mbps;
        let mut trace_buf = self.trace.map(TraceBuffer::new);
        let mut run = RunCounters::default();
        let mut rtt_scratch: Vec<u64> = Vec::new();

        let elapsed_ms = |t: Instant| t.saturating_duration_since(t0).as_millis() as u64;
        if trace_buf.is_some() {
            let detail = if self.run_meta_detail.is_empty() {
                format!(
                    "bitrate_kbps={} fps={} duration_s={}",
                    source_bitrate_kbps,
                    source.cfg.fps,
                    self.duration.as_secs()
                )
            } else {
                self.run_meta_detail
            };
            push_trace_event(&mut trace_buf, seed, 0, "run_start", None, &detail);
        }

        let mut schedule = schedule.into_iter().peekable();
        let mut now = t0;
        let mut next_tick = t0 + Duration::from_secs(1);
        let mut next_sample = t0;
        let mut abort_err: Option<String> = None;
        let mut stopped = false;

        while now <= end_time {
            net.borrow_mut().now = now;

            // 1. Apply scheduled events
            while schedule.peek().is_some_and(|(at, _, _)| *at <= now) {
                let (_, _, event) = schedule.next().unwrap();
                let t_ms = elapsed_ms(now);
                match event {
                    Scheduled::Action(Action::SetHostUplink(link)) => {
                        let detail = format!(
                            "rate={:?} loss={:?} base_ms={:.1} mtu={:?}",
                            link.rate, link.loss, link.base_delay_ms, link.mtu
                        );
                        let mut n = net.borrow_mut();
                        host_blackout_in_tick |= link.blackout;
                        n.host_uplink.set_cfg(link, now);
                        record_event(
                            &mut events,
                            &mut trace_buf,
                            seed,
                            t_ms,
                            "host_uplink",
                            None,
                            &detail,
                            "host_uplink replaced".into(),
                        );
                    }
                    Scheduled::Action(Action::SetHostDownlink(link)) => {
                        let detail =
                            format!("loss={:?} base_ms={:.1}", link.loss, link.base_delay_ms);
                        net.borrow_mut().host_downlink.set_cfg(link, now);
                        record_event(
                            &mut events,
                            &mut trace_buf,
                            seed,
                            t_ms,
                            "host_downlink",
                            None,
                            &detail,
                            "host_downlink replaced".into(),
                        );
                    }
                    Scheduled::Action(Action::SetHostUplinkRate(rate)) => {
                        net.borrow_mut().host_uplink.set_rate(rate, now);
                        let detail = format!("{rate:?}");
                        record_event(
                            &mut events,
                            &mut trace_buf,
                            seed,
                            t_ms,
                            "host_uplink_rate",
                            None,
                            &detail,
                            format!("host_uplink rate -> {detail}"),
                        );
                    }
                    Scheduled::Action(Action::SetHostUplinkLoss(loss)) => {
                        net.borrow_mut().host_uplink.cfg.loss = loss;
                        let detail = format!("{loss:?}");
                        record_event(
                            &mut events,
                            &mut trace_buf,
                            seed,
                            t_ms,
                            "host_uplink_loss",
                            None,
                            &detail,
                            format!("host_uplink loss -> {detail}"),
                        );
                    }
                    Scheduled::Action(Action::SetHostBlackout(blackout)) => {
                        let mut n = net.borrow_mut();
                        n.host_uplink.cfg.blackout = blackout;
                        n.host_downlink.cfg.blackout = blackout;
                        host_blackout_in_tick |= blackout;
                        let detail = if blackout { "true" } else { "false" };
                        record_event(
                            &mut events,
                            &mut trace_buf,
                            seed,
                            t_ms,
                            "host_blackout",
                            None,
                            detail,
                            format!("host_blackout = {detail}"),
                        );
                    }
                    Scheduled::Action(Action::SetHostWouldBlock(prob)) => {
                        net.borrow_mut().host_would_block_prob = prob.clamp(0.0, 1.0);
                        let detail = format!("{prob:.2}");
                        record_event(
                            &mut events,
                            &mut trace_buf,
                            seed,
                            t_ms,
                            "host_wouldblock",
                            None,
                            &detail,
                            format!("host_would_block = {detail}"),
                        );
                    }
                    Scheduled::Action(Action::SetSourceBitrate(kbps)) => {
                        source.set_bitrate_kbps(kbps);
                        let detail = format!("{kbps}kbps");
                        record_event(
                            &mut events,
                            &mut trace_buf,
                            seed,
                            t_ms,
                            "source_bitrate",
                            None,
                            &detail,
                            format!("source_bitrate -> {detail}"),
                        );
                    }
                    Scheduled::Action(Action::RebindViewer { id, new_port }) => {
                        net.borrow_mut().rebind_viewer(&id, new_port);
                        let detail = format!("port={new_port}");
                        record_event(
                            &mut events,
                            &mut trace_buf,
                            seed,
                            t_ms,
                            "nat_rebind",
                            Some(&id),
                            &detail,
                            format!("{id} NAT rebind -> port {new_port}"),
                        );
                    }
                    Scheduled::Action(Action::SetViewerStall { id, stall }) => {
                        if let Some(v) = viewers.get_mut(&id) {
                            v.stall = stall;
                        }
                        let detail = stall.as_str();
                        record_event(
                            &mut events,
                            &mut trace_buf,
                            seed,
                            t_ms,
                            "viewer_stall",
                            Some(&id),
                            detail,
                            format!("{id} stall = {detail}"),
                        );
                    }
                    Scheduled::Action(Action::SetViewerMedia { id, media }) => {
                        if let Some(v) = viewers.get_mut(&id) {
                            v.set_media(media);
                        }
                        let detail = media.label();
                        record_event(
                            &mut events,
                            &mut trace_buf,
                            seed,
                            t_ms,
                            "viewer_media",
                            Some(&id),
                            detail,
                            format!("{id} media = {detail}"),
                        );
                    }
                    Scheduled::Spawn(spec) => {
                        debug_assert!(
                            !viewers.contains_key(&spec.id),
                            "duplicate viewer id: {}",
                            spec.id
                        );
                        // Production admission control (`max_peers` / `max_uplink_mbps`), matching
                        // `daemon/src/relay/mod.rs`. Probe viewers ("healthy", "recovery") bypass
                        // rejection so liveness assertions remain well-defined.
                        let is_probe = spec.id == "healthy" || spec.id == "recovery";
                        if !is_probe {
                            let cur_viewers = relay_sessions.len();
                            let reject_reason = if max_peers > 0 && cur_viewers >= max_peers {
                                Some(format!("max_peers={max_peers}"))
                            } else if max_uplink_mbps > 0.0 {
                                let in_kbps = {
                                    let k = metrics.in_kbps(now);
                                    if k > 0.0 {
                                        k
                                    } else {
                                        source.cfg.bitrate_kbps as f64
                                    }
                                };
                                let projected_mbps = (in_kbps * (cur_viewers + 1) as f64) / 1000.0;
                                (projected_mbps > max_uplink_mbps).then(|| {
                                    format!(
                                        "max_uplink_mbps={max_uplink_mbps:.1} projected={projected_mbps:.1}"
                                    )
                                })
                            } else {
                                None
                            };
                            if let Some(reason) = reject_reason {
                                run.offers_rejected_total += 1;
                                metrics.record_offer_rejected();
                                record_event(
                                    &mut events,
                                    &mut trace_buf,
                                    seed,
                                    t_ms,
                                    "offer_rejected",
                                    Some(&spec.id),
                                    &reason,
                                    format!("{} rejected ({reason})", spec.id),
                                );
                                continue;
                            }
                        }
                        let spawn_detail = format!(
                            "expect_connect={} down_rate={:?} down_delay_ms={:.1}",
                            spec.expect_connect, spec.downlink.rate, spec.downlink.base_delay_ms
                        );
                        let idx = next_ip;
                        next_ip = next_ip.wrapping_add(1);
                        let addr = SocketAddr::new(
                            IpAddr::V4(Ipv4Addr::new(
                                10,
                                1,
                                (idx / 250) as u8,
                                (idx % 250 + 1) as u8,
                            )),
                            40_000 + (idx % 20_000),
                        );
                        net.borrow_mut().add_viewer(
                            spec.id.clone(),
                            addr,
                            spec.downlink,
                            spec.uplink,
                        );
                        let (mut v, offer_sdp, pending) = Viewer::new(
                            now,
                            spec.id.clone(),
                            spec.expect_connect,
                            spec.initial_media,
                            addr,
                        );
                        let transport = HostTransport(&net);
                        match build_viewer_session(
                            now,
                            spec.id.clone(),
                            offer_sdp,
                            video_spec,
                            &bound,
                            None,
                            &mut pacer,
                            &transport,
                            &counters,
                        ) {
                            Ok((mut session, ans)) if v.accept_answer(pending, &ans).is_ok() => {
                                session.video_active = spec.initial_media.video;
                                session.audio_active = spec.initial_media.audio;
                                session.awaiting_keyframe = spec.initial_media.video;
                                session.sync_audio_with_keyframe =
                                    spec.initial_media.video && spec.initial_media.audio;
                                let _ = v.rtc.handle_input(Input::Timeout(now));
                                v.drain(now, &sent_frame_pkts, &net);
                                counters.viewers.fetch_add(1, AtomicOrdering::Relaxed);
                                relay_sessions.insert(spec.id.clone(), session);
                                viewers.insert(spec.id.clone(), v);
                                if t_ms > 0 {
                                    events.push((t_ms, format!("{} joined", spec.id)));
                                }
                                push_trace_event(
                                    &mut trace_buf,
                                    seed,
                                    t_ms,
                                    "viewer_join",
                                    Some(&spec.id),
                                    &spawn_detail,
                                );
                            }
                            _ => net.borrow_mut().remove_viewer(&spec.id),
                        }
                    }
                    Scheduled::Disconnect(id) => {
                        if let Some(mut v) = viewers.remove(&id) {
                            v.finalize_freeze(now);
                            run.retired_frames_decodable += v.telemetry.frames_decodable;
                            run.retired_frames_expected += v.telemetry.frames_expected;
                            run.retired_audio_rx += v.telemetry.audio_pkts_rx;
                            if id == "healthy" {
                                run.healthy_retired = Some(RetiredHealthy {
                                    frames_decodable: v.telemetry.frames_decodable,
                                    frames_expected: v.telemetry.frames_expected,
                                    audio_rx: v.telemetry.audio_pkts_rx,
                                    max_freeze_ms: v.telemetry.max_freeze_ms,
                                });
                            }
                            let survived = viewer_survived(&v, &relay_sessions);
                            let _ = v.rtc.close();
                            v.drain(now, &sent_frame_pkts, &net);
                            retired_viewers.push(v.into_report(survived));
                        }
                        if let Some(mut session) = relay_sessions.remove(&id) {
                            if let Some(addr) = session.remote_addr {
                                pacer.drop_dest(addr);
                            }
                            addr_to_viewer.retain(|_, vid| vid != &id);
                            close_viewer(&mut session, &HostTransport(&net), false);
                            counters.viewers.fetch_sub(1, AtomicOrdering::Relaxed);
                            sync_shard_stats(&relay_sessions, &mut pacer, &counters);
                        }
                        net.borrow_mut().remove_viewer(&id);
                        record_event(
                            &mut events,
                            &mut trace_buf,
                            seed,
                            t_ms,
                            "viewer_leave",
                            Some(&id),
                            "scheduled",
                            format!("{id} disconnected"),
                        );
                    }
                }
            }

            // 2. Deliver due packets across 2-hop heap & drain relay UDP
            net.borrow_mut().deliver_due(now);
            if !net.borrow().host_recv_buf.is_empty() {
                drain_shard_udp(
                    now,
                    &HostTransport(&net),
                    &mut udp_buf,
                    &bound,
                    &mut relay_sessions,
                    &mut addr_to_viewer,
                    &mut pacer,
                    &counters,
                    &pli_tx,
                );
            }

            // 3. Step real str0m viewers
            for (vid, v) in &mut viewers {
                if v.stall == ViewerStall::Frozen {
                    continue;
                }
                if v.stall == ViewerStall::None {
                    loop {
                        let pkt = net.borrow_mut().pop_viewer_packet(vid);
                        let Some((src, data)) = pkt else { break };
                        v.handle_receive(now, src, &data);
                        v.drain(now, &sent_frame_pkts, &net);
                    }
                }
                v.handle_timeout(now);
                v.drain(now, &sent_frame_pkts, &net);
            }

            // 4. Step media source -> real FramePacketizer -> real fanout_rtp_shard
            let mut saw_pli = counters.force_pli.swap(false, AtomicOrdering::Relaxed);
            while pli_rx.try_recv().is_ok() {
                saw_pli = true;
            }
            if saw_pli && source.request_pli(now) {
                run.relay_plis += 1;
                push_trace_event(
                    &mut trace_buf,
                    seed,
                    elapsed_ms(now),
                    "pli_sent",
                    None,
                    "relay",
                );
            }
            if let Some(stall_dur) = source.poll(now, &mut frames_buf)
                && trace_buf.is_some()
            {
                let detail = format!("dur_ms={}", stall_dur.as_millis());
                push_trace_event(
                    &mut trace_buf,
                    seed,
                    elapsed_ms(now),
                    "encoder_stall",
                    None,
                    &detail,
                );
            }
            if !frames_buf.is_empty() {
                let transport = HostTransport(&net);
                for frame in &frames_buf {
                    if frame.is_video {
                        run.in_frames_total += 1;
                        if frame.is_keyframe {
                            run.in_keyframes_total += 1;
                        }
                    }
                    packetizer.packetize(frame, now, &mut rtp_buf);
                    if !frame.is_video {
                        for (vid, session) in &relay_sessions {
                            if session.connected
                                && session.rtc.is_alive()
                                && session.forwards_audio()
                                && let Some(v) = viewers.get_mut(vid)
                            {
                                v.telemetry.audio_pkts_expected += rtp_buf.len() as u64;
                            }
                        }
                    } else if let Some(first) = rtp_buf.first() {
                        let ts = first.timestamp;
                        let frame_idx = frame.pts.max(0) as u64;
                        sent_frame_pkts.insert(
                            ts,
                            SentFrameMeta {
                                pkts: rtp_buf.len(),
                                frame_idx,
                                is_keyframe: frame.is_keyframe,
                                emitted_at: now,
                            },
                        );
                        sent_frame_order.push_back(ts);
                        while sent_frame_order.len() > 300 {
                            if let Some(old) = sent_frame_order.pop_front() {
                                sent_frame_pkts.remove(&old);
                            }
                        }
                        for (vid, session) in &relay_sessions {
                            // Every offered frame is expected. Excluding frames while the
                            // session awaits a keyframe froze the denominator exactly during
                            // the stalls the decodability assertions are meant to catch.
                            if session.connected
                                && session.rtc.is_alive()
                                && session.video_active
                                && let Some(v) = viewers.get_mut(vid)
                            {
                                v.telemetry.frames_expected += 1;
                                v.telemetry.frames_blocked_awaiting_kf +=
                                    u64::from(session.awaiting_keyframe);
                                v.telemetry.last_expected_frame_idx = Some(frame_idx);
                            }
                        }
                    }
                    for pkt in &rtp_buf {
                        run.in_bytes_total += pkt.payload.len() as u64;
                        run.in_pkts_total += 1;
                        metrics.record_in(pkt.payload.len());
                        fanout_rtp_shard(
                            now,
                            pkt,
                            &mut relay_sessions,
                            &mut pacer,
                            congested,
                            &transport,
                            false,
                            &counters,
                            &pli_tx,
                        );
                    }
                }
            }

            // 5. Step relay timers & dead-handshake reaper
            if !relay_sessions.is_empty() {
                tick_and_reap_viewers(
                    now,
                    &mut relay_sessions,
                    &mut addr_to_viewer,
                    &mut pacer,
                    &HostTransport(&net),
                    false,
                    &counters,
                    &pli_tx,
                );
            }

            // 6. 1-second metrics & production congestion tick
            if now >= next_tick {
                next_tick += Duration::from_secs(1);
                total_ticks += 1;

                let (out_bytes, drops, connected, congested_viewers) =
                    collect_relay_drops(&counters, &mut run);

                if let Some(new_cong) = metrics.update_congestion(now, connected, congested_viewers)
                {
                    congested = new_cong;
                    pacer.set_congested(congested);
                    let detail = if congested { "true" } else { "false" };
                    record_event(
                        &mut events,
                        &mut trace_buf,
                        seed,
                        elapsed_ms(now),
                        "relay_congested",
                        None,
                        detail,
                        format!("relay congested = {detail}"),
                    );
                }
                if congested {
                    congested_ticks += 1;
                }

                let (mut d_fc, mut d_fdc, mut d_fde, mut d_fe) = (0u64, 0u64, 0u64, 0u64);
                for v in viewers.values_mut() {
                    v.telemetry.snapshot_tick(total_ticks);
                    if let Some(last) = v.telemetry.ticks.last() {
                        d_fc += last.frames_completed;
                        d_fdc += last.frames_decodable_contiguous;
                        d_fde += last.frames_decodable_expected;
                        d_fe += last.frames_expected;
                    }
                }

                let (host_queue_delay_ms, cur_host_drops, host_blk) = {
                    let n = net.borrow();
                    (
                        n.host_uplink.queue_delay_ms(now),
                        n.host_uplink.drops,
                        n.host_uplink.cfg.blackout,
                    )
                };
                let delta_drops = cur_host_drops.delta_since(prev_host_drops);
                prev_host_drops = cur_host_drops;

                let d_plis = run.relay_plis.saturating_sub(prev_relay_plis);
                prev_relay_plis = run.relay_plis;

                let in_blackout = host_blk || host_blackout_in_tick;
                host_blackout_in_tick = host_blk;

                let active_unpaused_viewers = relay_sessions
                    .iter()
                    .filter(|(vid, s)| {
                        s.connected
                            && s.video_active
                            && viewers
                                .get(*vid)
                                .is_some_and(|v| v.stall != ViewerStall::Frozen)
                    })
                    .count();

                timeline.push(TimelineTick {
                    t_secs: total_ticks,
                    active_viewers: connected,
                    active_unpaused_viewers,
                    tx_mbps: out_bytes as f64 * 8.0 / 1_000_000.0,
                    host_queue_delay_ms,
                    decodable_frame_pct: pct(d_fdc, d_fde),
                    frame_delivery_pct: pct(d_fc, d_fe),
                    host_drops: delta_drops,
                    relay_udp_drops: drops,
                    relay_plis: d_plis,
                    congested,
                    in_blackout,
                });

                let cleanup_ok = check_cleanup(&relay_sessions, &addr_to_viewer, &counters, &pacer);
                let unreaped_dead_handshakes =
                    count_unreaped_dead_handshakes(&viewers, &relay_sessions, now);
                let mtu_drops = {
                    let n = net.borrow();
                    n.host_uplink.drops.mtu + n.host_downlink.drops.mtu + n.viewer_drops().mtu
                };
                let live = LiveState {
                    t_secs: total_ticks,
                    cleanup_ok,
                    unreaped_dead_handshakes,
                    mtu_drops,
                    viewers: &viewers,
                    relay_sessions: &relay_sessions,
                };
                if let Err(err) = on_tick(&live) {
                    push_trace_event(
                        &mut trace_buf,
                        seed,
                        elapsed_ms(now),
                        "invariant_fail",
                        None,
                        &err,
                    );
                    abort_err = Some(err);
                    break;
                }
            }

            // 6b. High-resolution Parquet trace sample (default 100ms, only when --trace is enabled)
            if let Some(tb) = trace_buf.as_mut()
                && now >= next_sample
            {
                while next_sample <= now {
                    next_sample += sample_interval;
                }
                let row = build_sample_row(
                    seed,
                    elapsed_ms(now),
                    now,
                    &run,
                    &pacer,
                    &counters,
                    &net.borrow(),
                    &relay_sessions,
                    congested,
                    &viewers,
                    &mut rtt_scratch,
                );
                let _ = tb.push_sample(&row);
            }

            if now >= end_time {
                break;
            }

            if self
                .stop
                .as_ref()
                .is_some_and(|s| s.load(AtomicOrdering::Relaxed))
            {
                stopped = true;
                break;
            }

            // 7. Jump virtual clock to earliest deadline
            let mut next = end_time.min(source.next_deadline()).min(next_tick);
            if trace_buf.is_some() {
                next = next.min(next_sample);
            }
            if let Some(d) = net.borrow().next_delivery() {
                next = next.min(d);
            }
            if !relay_sessions.is_empty() {
                next = next.min(compute_shard_deadline(now, &relay_sessions, &pacer));
            }
            for v in viewers.values() {
                if v.rtc.is_alive() && v.stall != ViewerStall::Frozen {
                    next = next.min(v.next_wakeup());
                }
            }
            if let Some((at, _, _)) = schedule.peek() {
                next = next.min(*at);
            }
            now = if next <= now {
                now + Duration::from_micros(250)
            } else {
                next
            };
        }

        // Flush Parquet trace buffer before finalizing report (run_end is written by run_seed)
        if let Some(mut tb) = trace_buf {
            let _ = tb.flush();
        }

        // Finalize report
        collect_relay_drops(&counters, &mut run);

        let unreaped_dead_handshakes =
            count_unreaped_dead_handshakes(&viewers, &relay_sessions, end_time);

        let mut viewer_reports = retired_viewers;
        for (_, mut v) in viewers {
            v.finalize_freeze(now);
            let survived = viewer_survived(&v, &relay_sessions);
            viewer_reports.push(v.into_report(survived));
        }
        viewer_reports.sort_by(|a, b| a.id.cmp(&b.id));

        let cleanup_ok = check_cleanup(&relay_sessions, &addr_to_viewer, &counters, &pacer);

        let mut zero_streak = 0usize;
        let mut had_silent_blackhole = false;
        for t in &timeline {
            if t.active_unpaused_viewers > 0 && t.frame_delivery_pct == 0.0 && !t.in_blackout {
                zero_streak += 1;
                if zero_streak >= 3 {
                    had_silent_blackhole = true;
                    break;
                }
            } else {
                zero_streak = 0;
            }
        }

        let n = net.borrow();
        let host_uplink_drops = n.host_uplink.drops;
        let host_downlink_drops = n.host_downlink.drops;
        let viewer_drops = n.viewer_drops();
        drop(n);

        let report = Report {
            seed: self.seed,
            duration: now.saturating_duration_since(t0),
            source_bitrate_kbps,
            host_uplink_drops,
            host_downlink_drops,
            viewer_drops,
            relay_udp_drops: run.relay_udp_drops,
            relay_pacer_drops: run.relay_pacer_drops,
            relay_send_errors: run.relay_send_errors,
            relay_plis: run.relay_plis,
            congested_pct: if total_ticks > 0 {
                congested_ticks as f64 / total_ticks as f64 * 100.0
            } else {
                0.0
            },
            cleanup_ok,
            unreaped_dead_handshakes,
            had_silent_blackhole,
            viewers: viewer_reports,
            events,
            timeline,
            stopped,
        };
        match abort_err {
            Some(err) => Err(Box::new((err, report))),
            None => Ok(report),
        }
    }
}

#[derive(Clone, Copy)]
struct RetiredHealthy {
    frames_decodable: u64,
    frames_expected: u64,
    audio_rx: u64,
    max_freeze_ms: u64,
}

#[derive(Default)]
struct RunCounters {
    in_bytes_total: u64,
    in_pkts_total: u64,
    in_frames_total: u64,
    in_keyframes_total: u64,
    relay_udp_drops: u64,
    relay_pacer_drops: u64,
    relay_send_errors: u64,
    relay_plis: u64,
    offers_rejected_total: u64,
    retired_frames_decodable: u64,
    retired_frames_expected: u64,
    retired_audio_rx: u64,
    healthy_retired: Option<RetiredHealthy>,
}

fn push_trace_event(
    trace_buf: &mut Option<TraceBuffer>,
    seed: u64,
    elapsed_ms: u64,
    kind: &str,
    target: Option<&str>,
    detail: &str,
) {
    if let Some(tb) = trace_buf.as_mut() {
        let _ = tb.push_event(&EventRow {
            seed,
            elapsed_ms,
            kind,
            target,
            detail,
        });
    }
}

#[allow(clippy::too_many_arguments)]
fn record_event(
    events: &mut Vec<(u64, String)>,
    trace_buf: &mut Option<TraceBuffer>,
    seed: u64,
    elapsed_ms: u64,
    kind: &str,
    target: Option<&str>,
    detail: &str,
    summary_msg: String,
) {
    events.push((elapsed_ms, summary_msg));
    push_trace_event(trace_buf, seed, elapsed_ms, kind, target, detail);
}

fn loss_to_bps(loss: f32) -> u32 {
    (loss.clamp(0.0, 1.0) * 10_000.0).round() as u32
}

#[allow(clippy::too_many_arguments)]
fn build_sample_row(
    seed: u64,
    elapsed_ms: u64,
    now: Instant,
    run: &RunCounters,
    pacer: &ShardPacer,
    counters: &ShardCounters,
    net: &Net,
    relay_sessions: &BTreeMap<String, ViewerSession>,
    relay_congested: bool,
    viewers: &BTreeMap<String, Viewer>,
    rtt_scratch: &mut Vec<u64>,
) -> SampleRow {
    let ps = pacer.snapshot_stats();
    let (pend_udp_d, pend_pacer_d, pend_send_e) = counters.peek_drops();

    rtt_scratch.clear();
    let mut rtt_max_us: Option<u64> = None;
    let mut rtt_delta_max_us: Option<u64> = None;
    let mut loss_max_bps: Option<u32> = None;
    let mut viewers_connected = 0u32;
    let mut viewers_congested = 0u32;
    for session in relay_sessions.values() {
        if session.connected {
            viewers_connected += 1;
        }
        if let Some(rtt) = session.last_rtt {
            let us = rtt.as_micros() as u64;
            rtt_scratch.push(us);
            rtt_max_us = Some(rtt_max_us.map_or(us, |m| m.max(us)));
            if let Some(min_rtt) = session.min_rtt {
                let delta = us.saturating_sub(min_rtt.as_micros() as u64);
                rtt_delta_max_us = Some(rtt_delta_max_us.map_or(delta, |m| m.max(delta)));
            }
        }
        if let Some(loss) = session.last_loss {
            let bps = loss_to_bps(loss);
            loss_max_bps = Some(loss_max_bps.map_or(bps, |m| m.max(bps)));
        }
        if tiwi_daemon::relay::metrics::is_viewer_congested(
            session.last_rtt,
            session.min_rtt,
            session.last_loss,
        ) {
            viewers_congested += 1;
        }
    }
    rtt_scratch.sort_unstable();
    let rtt_p50_us = percentile(rtt_scratch, 0.50);

    let (healthy_rtt_us, healthy_min_rtt_us, healthy_loss_bps) = relay_sessions
        .get("healthy")
        .map_or((None, None, None), |s| {
            (
                s.last_rtt.map(|d| d.as_micros() as u64),
                s.min_rtt.map(|d| d.as_micros() as u64),
                s.last_loss.map(loss_to_bps),
            )
        });
    let (
        healthy_frames_decodable_total,
        healthy_frames_expected_total,
        healthy_audio_rx_total,
        healthy_max_freeze_ms,
        healthy_e2e_last_ms,
        healthy_jitter_buf_len,
    ) = if let Some(h) = viewers.get("healthy") {
        (
            h.telemetry.frames_decodable,
            h.telemetry.frames_expected,
            h.telemetry.audio_pkts_rx,
            h.telemetry.max_freeze_ms,
            h.telemetry.e2e_latency_ms.last().copied(),
            Some(h.ready_frames.len() as u32),
        )
    } else if let Some(h) = run.healthy_retired {
        (
            h.frames_decodable,
            h.frames_expected,
            h.audio_rx,
            h.max_freeze_ms,
            None,
            None,
        )
    } else {
        (0, 0, 0, 0, None, None)
    };

    let mut all_frames_decodable_total = run.retired_frames_decodable;
    let mut all_frames_expected_total = run.retired_frames_expected;
    let mut all_audio_rx_total = run.retired_audio_rx;
    let mut all_e2e_max_ms: Option<u64> = None;
    for v in viewers.values() {
        all_frames_decodable_total += v.telemetry.frames_decodable;
        all_frames_expected_total += v.telemetry.frames_expected;
        all_audio_rx_total += v.telemetry.audio_pkts_rx;
        if let Some(&last_e2e) = v.telemetry.e2e_latency_ms.last() {
            all_e2e_max_ms = Some(all_e2e_max_ms.map_or(last_e2e, |m| m.max(last_e2e)));
        }
    }

    SampleRow {
        seed,
        elapsed_ms,
        in_bytes_total: run.in_bytes_total,
        in_pkts_total: run.in_pkts_total,
        in_frames_total: run.in_frames_total,
        in_keyframes_total: run.in_keyframes_total,
        out_bytes_total: net.host_tx_bytes_total,
        out_pkts_total: net.host_tx_pkts_total,
        udp_drops_total: run.relay_udp_drops + pend_udp_d,
        pacer_drops_total: run.relay_pacer_drops + pend_pacer_d,
        send_errors_total: run.relay_send_errors + pend_send_e,
        pli_total: run.relay_plis,
        offers_rejected_total: run.offers_rejected_total,
        pacer_queued_bytes: ps.queued_bytes as u64,
        pacer_queue_len: ps.queue_len as u32,
        pacer_priority_len: ps.priority_len as u32,
        pacer_rate_bps: ps.rate_bps.round().max(0.0) as u64,
        pacer_max_queue: ps.max_queue as u32,
        pacer_congested: ps.congested,
        host_uplink_cap_bps: net
            .host_uplink
            .cfg
            .rate
            .cap_bps()
            .map(|bps| bps.round().max(0.0) as u64),
        host_uplink_queue_us: (net.host_uplink.queue_delay_ms(now) * 1_000.0)
            .round()
            .clamp(0.0, u32::MAX as f64) as u32,
        host_uplink_drops_total: net.host_uplink.drops.total(),
        host_uplink_mtu_drops_total: net.host_uplink.drops.mtu,
        host_blackout: net.host_uplink.cfg.blackout,
        host_wouldblock_bps: (net.host_would_block_prob * 10_000.0)
            .round()
            .clamp(0.0, 10_000.0) as u32,
        viewers_total: relay_sessions.len() as u32,
        viewers_connected,
        viewers_congested,
        relay_congested,
        rtt_p50_us,
        rtt_max_us,
        rtt_delta_max_us,
        loss_max_bps,
        healthy_rtt_us,
        healthy_min_rtt_us,
        healthy_loss_bps,
        healthy_frames_decodable_total,
        healthy_frames_expected_total,
        healthy_audio_rx_total,
        healthy_max_freeze_ms,
        healthy_e2e_last_ms,
        healthy_jitter_buf_len,
        all_frames_decodable_total,
        all_frames_expected_total,
        all_audio_rx_total,
        all_e2e_max_ms,
    }
}

fn count_unreaped_dead_handshakes(
    viewers: &BTreeMap<String, Viewer>,
    relay_sessions: &BTreeMap<String, ViewerSession>,
    at: Instant,
) -> usize {
    viewers
        .iter()
        .filter(|(id, v)| {
            !v.expect_connect
                && v.telemetry
                    .joined_at
                    .is_some_and(|j| j + Duration::from_secs(22) <= at)
                && relay_sessions.contains_key(*id)
        })
        .count()
}

fn check_cleanup(
    relay_sessions: &BTreeMap<String, ViewerSession>,
    addr_to_viewer: &HashMap<SocketAddr, String>,
    counters: &ShardCounters,
    pacer: &ShardPacer,
) -> bool {
    let connected = relay_sessions.values().filter(|s| s.connected).count();
    let pacer_idle_ok = if relay_sessions.is_empty() {
        let ps = pacer.snapshot_stats();
        ps.queued_bytes == 0 && ps.queue_len == 0 && ps.priority_len == 0
    } else {
        true
    };
    relay_sessions.len() == counters.viewers.load(AtomicOrdering::Relaxed)
        && connected == counters.connected_viewers.load(AtomicOrdering::Relaxed)
        && addr_to_viewer.len() <= relay_sessions.len()
        && addr_to_viewer
            .values()
            .all(|vid| relay_sessions.contains_key(vid))
        && pacer_idle_ok
}

fn viewer_survived(v: &Viewer, relay_sessions: &BTreeMap<String, ViewerSession>) -> bool {
    v.is_connected()
        && v.rtc.is_alive()
        && relay_sessions
            .get(&v.id)
            .is_some_and(|session| session.connected && session.rtc.is_alive())
}

fn collect_relay_drops(
    counters: &ShardCounters,
    run: &mut RunCounters,
) -> (u64, u64, usize, usize) {
    let (out_bytes, _, drops, _, _, _, connected, congested_viewers) = counters.take_interval();
    let (pacer_d, send_e, _) = counters.take_drop_breakdown();
    run.relay_udp_drops += drops;
    run.relay_pacer_drops += pacer_d;
    run.relay_send_errors += send_e;
    (out_bytes, drops, connected, congested_viewers)
}

fn pct(num: u64, den: u64) -> f64 {
    if den > 0 {
        (num as f64 / den as f64 * 100.0).min(100.0)
    } else {
        0.0
    }
}

fn percentile(sorted: &[u64], p: f64) -> Option<u64> {
    (!sorted.is_empty()).then(|| sorted[((sorted.len() - 1) as f64 * p).round() as usize])
}

// ---------------------------------------------------------------------------
// 5. Framework Primitive Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod unit {
    use super::*;

    #[test]
    fn policer_drops_immediately_without_adding_queue_delay() {
        let t0 = Instant::now();
        // 10 Mbps = 1250 bytes/ms, burst = 5000 bytes (4 packets of 1222B + 28B = 1250B)
        let mut link = LinkState::new(Link::new().policer(10.0, 5_000).delay(5.0), t0, 1);

        for _ in 0..4 {
            assert_eq!(link.sample(t0, 1222, true), Some(Duration::from_millis(5)));
        }
        assert_eq!(link.sample(t0, 1222, true), None);
        assert_eq!(link.drops.policer, 1);
        assert_eq!(link.queue_delay_ms(t0), 0.0);

        let t1 = t0 + Duration::from_millis(2);
        assert_eq!(link.sample(t1, 1222, true), Some(Duration::from_millis(5)));
        assert_eq!(link.sample(t1, 1222, true), Some(Duration::from_millis(5)));
        assert_eq!(link.sample(t1, 1222, true), None);
        assert_eq!(link.drops.policer, 2);
    }

    #[test]
    fn set_cfg_resets_policer_tokens_and_clears_stale_queue_backlog() {
        let t0 = Instant::now();
        let mut link = LinkState::new(Link::new().shaper(1.0, 200.0), t0, 1);
        assert!(link.sample(t0, 1200, true).is_some());
        assert!(link.queue_delay_ms(t0) > 0.0);

        link.set_cfg(Link::new().policer(10.0, 5_000).delay(5.0), t0);
        assert_eq!(link.queue_delay_ms(t0), 0.0);
        for _ in 0..4 {
            assert_eq!(link.sample(t0, 1222, true), Some(Duration::from_millis(5)));
        }
        assert_eq!(link.sample(t0, 1222, true), None);
    }

    #[test]
    fn markov_burst_loss_matches_rate_and_burst_length() {
        let t0 = Instant::now();
        let mut link = LinkState::new(Link::new().burst_loss(0.05, 4.0), t0, 42);
        let (mut drops, mut episodes, mut prev) = (0u64, 0u64, false);
        for _ in 0..100_000u64 {
            let dropped = link.sample(t0, 1000, true).is_none();
            if dropped {
                drops += 1;
                if !prev {
                    episodes += 1;
                }
            }
            prev = dropped;
        }
        let rate = drops as f64 / 100_000.0;
        let burst = drops as f64 / episodes.max(1) as f64;
        assert!((rate - 0.05).abs() < 0.01, "rate={rate}");
        assert!((burst - 4.0).abs() < 0.5, "burst={burst}");
    }

    #[test]
    fn two_hop_heap_avoids_phantom_backlog_on_shared_host_downlink() {
        let t0 = Instant::now();
        let host = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 5000);
        let slow = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 1, 0, 1)), 40001);
        let fast = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 1, 0, 2)), 40002);
        let mut net = Net::new(
            t0,
            host,
            Link::new(),
            Link::new().shaper(1000.0, 40.0).delay(5.0),
            7,
        );
        net.add_viewer("slow".into(), slow, Link::new(), Link::new().delay(100.0));
        net.add_viewer("fast".into(), fast, Link::new(), Link::new().delay(5.0));

        net.send_from_viewer("slow", &[0u8; 100]);
        net.now = t0 + Duration::from_millis(1);
        net.send_from_viewer("fast", &[0u8; 100]);

        net.deliver_due(t0 + Duration::from_millis(15));
        assert_eq!(net.host_recv_buf.len(), 1);
        assert_eq!(net.host_recv_buf[0].0, fast);
    }

    #[test]
    fn source_cbr_matches_target_bitrate_and_respects_direct_vs_pli_mode() {
        let t0 = Instant::now();
        let mut direct = SourceState::new(Source::cbr(8_000, 60), t0, 1);
        assert!(!direct.request_pli(t0), "direct mode ignores PLIs");

        let (mut buf, mut total_bytes) = (Vec::new(), 0usize);
        for i in 0..120 {
            direct.poll(t0 + Duration::from_secs_f64(i as f64 / 60.0), &mut buf);
            total_bytes += buf
                .iter()
                .filter(|f| f.is_video)
                .map(|f| f.data.len().saturating_sub(5))
                .sum::<usize>();
        }
        assert!((total_bytes as f64 / 2_000_000.0 - 1.0).abs() < 0.02);

        let mut pli_source = SourceState::new(
            Source::cbr(8_000, 60).pli_cooldown(Duration::from_secs(1)),
            t0,
            1,
        );
        assert!(pli_source.request_pli(t0 + Duration::from_millis(100)));
        assert!(!pli_source.request_pli(t0 + Duration::from_millis(500)));
        assert!(pli_source.request_pli(t0 + Duration::from_millis(1_100)));
    }

    #[test]
    fn procedural_media_state_combinations_cover_all_joins_and_transitions() {
        // Every viewer joins in one of the 4 {video, audio} states.
        let mut world = World::new(Duration::from_secs(20), 42)
            .source(Source::cbr(4_000, 30).pli_cooldown(Duration::from_millis(500)));
        for (idx, media) in MediaState::ALL.into_iter().enumerate() {
            world = world.add_viewer(
                ViewerSpec::new(format!("v{idx}"))
                    .join_at(Duration::from_millis(idx as u64 * 50))
                    .initial_media(media)
                    .downlink(Link::new().delay(10.0))
                    .uplink(Link::new().delay(10.0)),
            );
        }

        // Pre-open transition on a newly joined audio-only viewer before DataChannel opens.
        world = world.at(
            Duration::from_millis(70),
            Action::SetViewerMedia {
                id: "v1".into(),
                media: MediaState::PLAYING,
            },
        );

        // Procedurally step v0 through every ordered pair (from != to) across MediaState::ALL.
        let mut t_ms = 1_500u64;
        for &from in &MediaState::ALL {
            world = world.at(
                Duration::from_millis(t_ms),
                Action::SetViewerMedia {
                    id: "v0".into(),
                    media: from,
                },
            );
            t_ms += 600;
            for &to in &MediaState::ALL {
                if to == from {
                    continue;
                }
                world = world
                    .at(
                        Duration::from_millis(t_ms),
                        Action::SetViewerMedia {
                            id: "v0".into(),
                            media: to,
                        },
                    )
                    .at(
                        Duration::from_millis(t_ms + 300),
                        Action::SetViewerMedia {
                            id: "v0".into(),
                            media: from,
                        },
                    );
                t_ms += 600;
            }
        }

        // Restore all viewers to full playback for the final recovery window.
        for idx in 0..4 {
            world = world.at(
                Duration::from_millis(t_ms + 200),
                Action::SetViewerMedia {
                    id: format!("v{idx}"),
                    media: MediaState::PLAYING,
                },
            );
        }

        let report = world
            .run_checked(|live| {
                if !live.cleanup_ok {
                    return Err("cleanup_ok=false".to_string());
                }
                Ok(())
            })
            .unwrap_or_else(|b| panic!("simulation aborted: {}", b.0));

        assert!(report.cleanup_ok);
        for idx in 0..4 {
            let v = report.viewer(&format!("v{idx}"));
            assert!(v.connected && v.survived, "v{idx} failed");
            let recovery = v.window(Duration::from_secs(17), Duration::from_secs(20));
            assert!(
                recovery.decodable_frame_pct >= 80.0,
                "v{idx} recovery decodable={:.1}%",
                recovery.decodable_frame_pct
            );
            assert!(
                v.audio_delivery_pct >= 80.0,
                "v{idx} audio={:.1}%",
                v.audio_delivery_pct
            );
        }
    }
}
