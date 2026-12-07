use std::time::{Duration, Instant};

use str0m::crypto as str0m_crypto;
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, info, warn};

use super::packetize::{DirectVideoConfig, EncodedFrame, FramePacketizer};
use crate::RelayConfig;
use crate::relay::metrics::{MetricsRollup, MetricsSnapshot, MetricsWriter, RelayMetrics};
use crate::relay::net::gather_all_candidates;
use crate::relay::{
    METRICS_INTERVAL, STDOUT_ROLLUP_TICKS, ShardPool, SharedRtp, bind_shard_sockets,
    compute_shard_count,
};
use crate::signal::{SignalEvent, ViewerOffer};

/// Commands accepted by the direct-frame relay ingest (`direct::run`).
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

/// Runs the relay with direct encoded frames pushed from an embedded producer (e.g. OBS plugin),
/// bypassing WHIP HTTP/DTLS ingest while reusing the exact same sharded WebRTC egress engine.
pub async fn run(
    config: RelayConfig,
    status_tx: watch::Sender<Option<MetricsSnapshot>>,
    mut direct_rx: mpsc::Receiver<DirectCommand>,
    mut offer_rx: mpsc::Receiver<ViewerOffer>,
    signal_tx: mpsc::Sender<SignalEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let shard_count = compute_shard_count(config.max_peers);
    let Some(shard_sockets) = bind_shard_sockets(shard_count, config.media_port, 0) else {
        return;
    };

    let gathered = gather_all_candidates(shard_sockets, &config).await;
    let dtls_cert = str0m_crypto::from_feature_flags()
        .dtls_provider
        .generate_certificate();

    let (pli_tx, mut pli_rx) = mpsc::channel::<()>(64);
    let Some(mut pool) = ShardPool::spawn(gathered.into_iter(), shard_count, &pli_tx, &dtls_cert)
    else {
        return;
    };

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
                        pool.reset_stream(&mut metrics, &signal_tx, true);
                    }
                    pool.shutdown(&mut metrics_writer);
                    break;
                }
            }

            Some(cmd) = direct_rx.recv() => {
                match cmd {
                    DirectCommand::Start { video, run_ts } => {
                        if packetizer.is_some() {
                            pool.reset_stream(&mut metrics, &signal_tx, false);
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
                        pool.notify_stream_started(started_at);
                        let _ = signal_tx.try_send(SignalEvent::StreamStart);
                    }
                    DirectCommand::Frame(frame) => {
                        if let Some(p) = packetizer.as_mut() {
                            let wall_time = Instant::now();
                            metrics.record_in(frame.data.len());
                            p.packetize(&frame, wall_time, &mut rtp_scratch);
                            for pkt in rtp_scratch.drain(..) {
                                pool.fanout_rtp(pkt);
                            }
                        }
                    }
                    DirectCommand::Stop { done } => {
                        if packetizer.take().is_some() {
                            info!("Direct stream stopped");
                            pool.reset_stream(&mut metrics, &signal_tx, true);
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
                let _ = pool.take_force_pli();
            }

            Some(offer) = offer_rx.recv() => {
                let video_spec = packetizer.as_ref().map(FramePacketizer::video_spec);
                pool.dispatch_offer(
                    offer,
                    &config,
                    packetizer.is_some(),
                    video_spec,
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
            pool.tick_metrics(
                now,
                codec,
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
