use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self as std_mpsc, TrySendError};
use std::time::{Duration, Instant};

use str0m::config::DtlsCert;
use str0m::format::{Codec, FormatParams};
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, warn};

use super::SharedRtp;
use super::metrics::{MetricsRollup, MetricsSnapshot, MetricsWriter, RelayMetrics, ShardCounters};
use super::net::{BoundCandidates, bind_shard_udp};
use super::pacer::ShardPacer;
use super::shard::{EgressShard, ShardMsg};
use crate::RelayConfig;
use crate::chat::{ChatEvent, ChatOut, run_chat_hub};
use crate::signal::{SignalEvent, ViewerOffer};

const SHARD_CHANNEL_CAP: usize = 2048;

struct ShardHandle {
    tx: std_mpsc::SyncSender<ShardMsg>,
    counters: Arc<ShardCounters>,
    handle: Option<std::thread::JoinHandle<()>>,
}

pub(crate) fn compute_shard_count(max_peers: usize) -> usize {
    let mut shard_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2);
    if max_peers > 0 {
        shard_count = shard_count.min(max_peers);
    }
    shard_count.clamp(1, 32)
}

pub(crate) fn bind_shard_sockets(
    shard_count: usize,
    media_port: u16,
    port_offset: u16,
) -> Option<Vec<(tokio::net::UdpSocket, bool)>> {
    let mut sockets = Vec::with_capacity(shard_count);
    for shard_id in 0..shard_count {
        let port = if media_port == 0 {
            0
        } else {
            match media_port.checked_add(port_offset + shard_id as u16) {
                Some(p) => p,
                None => {
                    error!(media_port, shard = shard_id, "Media port range overflow");
                    return None;
                }
            }
        };
        match bind_shard_udp(port) {
            Ok(s) => sockets.push(s),
            Err(e) => {
                error!(port, shard = shard_id, err = %e, "Failed to bind shard UDP socket");
                return None;
            }
        }
    }
    Some(sockets)
}

pub(crate) struct ShardPool {
    shards: Vec<ShardHandle>,
    chat_tx: mpsc::Sender<ChatEvent>,
    _chat_task: tokio::task::JoinHandle<()>,
}

impl ShardPool {
    pub(crate) fn spawn(
        gathered: impl Iterator<Item = (tokio::net::UdpSocket, BoundCandidates)>,
        shard_count: usize,
        pli_tx: &mpsc::Sender<()>,
        dtls_cert: &Option<DtlsCert>,
    ) -> Option<Self> {
        let (chat_tx, chat_rx) = mpsc::channel::<ChatEvent>(256);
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

        let shard_txs: Vec<std_mpsc::SyncSender<ShardMsg>> =
            shards.iter().map(|s| s.tx.clone()).collect();
        let chat_task = tokio::spawn(run_chat_hub(chat_rx, move |out| match out {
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
        }));

        Some(Self {
            shards,
            chat_tx,
            _chat_task: chat_task,
        })
    }

    pub(crate) fn notify_stream_started(&self, started_at: Instant) {
        for shard in &self.shards {
            let _ = shard.tx.send(ShardMsg::StreamStarted(Some(started_at)));
        }
    }

    pub(crate) fn clear_viewers(&self) {
        for shard in &self.shards {
            let _ = shard.tx.send(ShardMsg::ClearViewers);
        }
    }

    pub(crate) fn reset_stream(
        &self,
        metrics: &mut RelayMetrics,
        signal_tx: &mpsc::Sender<SignalEvent>,
        announce_stop: bool,
    ) {
        self.clear_viewers();
        for shard in &self.shards {
            shard.counters.ingest_bps.store(0, Ordering::Relaxed);
            let _ = shard.tx.send(ShardMsg::StreamStarted(None));
        }
        metrics.reset_ingest();
        let _ = self.chat_tx.try_send(ChatEvent::Reset);
        if announce_stop {
            let _ = signal_tx.try_send(SignalEvent::StreamStop);
        }
    }

    pub(crate) fn take_force_pli(&self) -> bool {
        self.shards.iter().fold(false, |acc, s| {
            s.counters.force_pli.swap(false, Ordering::Relaxed) | acc
        })
    }

    pub(crate) fn fanout_rtp(&self, pkt: SharedRtp) {
        let mut pkt = Some(pkt);
        self.fanout_rtp_with(|| pkt.take().expect("shared rtp"));
    }

    /// Zero-copy fanout to all active egress shards; lazily constructs `SharedRtp` only when
    /// at least one shard has a connected viewer, and never backpressures ingest.
    pub(crate) fn fanout_rtp_with(&self, build: impl FnOnce() -> SharedRtp) {
        let mut build = Some(build);
        let mut shared: Option<Arc<SharedRtp>> = None;
        for shard in &self.shards {
            if shard.counters.connected_viewers.load(Ordering::Relaxed) == 0 {
                continue;
            }
            let pkt_arc =
                shared.get_or_insert_with(|| Arc::new(build.take().expect("shared rtp builder")()));
            if let Err(TrySendError::Full(_)) =
                shard.tx.try_send(ShardMsg::Rtp(Arc::clone(pkt_arc)))
            {
                shard.counters.record_chan_drop();
            }
        }
    }

    pub(crate) fn dispatch_offer(
        &self,
        offer: ViewerOffer,
        config: &RelayConfig,
        stream_connected: bool,
        video_spec: Option<(Codec, FormatParams)>,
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

        let total_viewers: usize = self
            .shards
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
        let target = self
            .shards
            .iter()
            .min_by_key(|s| s.counters.viewers.load(Ordering::Relaxed))
            .expect("at least one egress shard");

        target.counters.viewers.fetch_add(1, Ordering::Relaxed);
        let msg = ShardMsg::AddViewer {
            viewer_id: offer.viewer_id,
            sdp: offer.sdp,
            video: offer.video,
            audio: offer.audio,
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

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn tick_metrics(
        &self,
        now: Instant,
        codec: String,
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

        for shard in &self.shards {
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
            for shard in &self.shards {
                let _ = shard.tx.try_send(ShardMsg::SetCongested(congested));
            }
        }

        if metrics.last_broadcast_viewers != Some(total_connected) {
            metrics.last_broadcast_viewers = Some(total_connected);
            for shard in &self.shards {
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
        for shard in &self.shards {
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

    pub(crate) fn shutdown(&mut self, metrics_writer: &mut Option<MetricsWriter>) {
        for shard in &mut self.shards {
            let _ = shard.tx.send(ShardMsg::Shutdown);
        }
        for shard in &mut self.shards {
            if let Some(h) = shard.handle.take() {
                let _ = h.join();
            }
        }
        if let Some(writer) = metrics_writer.take() {
            writer.finish();
        }
    }
}
