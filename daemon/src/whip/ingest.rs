use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use str0m::change::SdpOffer;
use str0m::config::DtlsCert;
use str0m::crypto as str0m_crypto;
use str0m::format::{Codec, FormatParams};
use str0m::media::{KeyframeRequestKind, MediaKind, Mid, Pt};
use str0m::net::{Protocol, Receive};
use str0m::rtp::Ssrc;
use str0m::{Event, IceConnectionState, Input, Output, Rtc, RtcConfig};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, trace, warn};

use super::http::{WhipAccepted, WhipCommand, WhipError};
use crate::RelayConfig;
use crate::relay::metrics::{MetricsRollup, MetricsSnapshot, MetricsWriter, RelayMetrics};
use crate::relay::net::{
    BoundCandidates, bind_ingest_udp, from_socket_addr, gather_all_candidates, to_socket_addr,
};
use crate::relay::sdp::{negotiated_param, register_offer_av1_formats};
use crate::relay::shard::local_dest_for;
use crate::relay::{
    MAX_UDP_BATCH, METRICS_INTERVAL, STDOUT_ROLLUP_TICKS, ShardPool, SharedRtp, bind_shard_sockets,
    compute_shard_count,
};
use crate::signal::{SignalEvent, ViewerOffer};

const INGEST_SILENCE_TIMEOUT: Duration = Duration::from_secs(15);
const PLI_COOLDOWN: Duration = Duration::from_secs(1);
const PLI_CONNECT_COOLDOWN: Duration = Duration::from_millis(500);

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
    let Some(shard_sockets) = bind_shard_sockets(shard_count, config.media_port, 1) else {
        return;
    };

    let mut all_sockets = Vec::with_capacity(1 + shard_count);
    all_sockets.push(ingest_socket);
    all_sockets.extend(shard_sockets);

    let mut gathered = gather_all_candidates(all_sockets, &config)
        .await
        .into_iter();
    let (socket, ingest_bound) = gathered.next().expect("ingest socket");

    let dtls_cert = str0m_crypto::from_feature_flags()
        .dtls_provider
        .generate_certificate();

    let (pli_tx, mut pli_rx) = mpsc::channel::<()>(64);
    let Some(mut pool) = ShardPool::spawn(gathered, shard_count, &pli_tx, &dtls_cert) else {
        return;
    };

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
                            &pool,
                            &socket,
                            ingest_bound.is_dual_stack,
                            &mut metrics,
                            &signal_tx,
                        );
                    }
                    pool.shutdown(&mut metrics_writer);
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
                            &pool,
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
                                        &pool,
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
                let cooldown = if pool.take_force_pli() {
                    PLI_CONNECT_COOLDOWN
                } else {
                    pli_cooldown
                };
                if let Some(ing) = ingest.as_mut() {
                    request_ingest_keyframe(
                        ing,
                        &pool,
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
                            &pool,
                            &mut metrics,
                            &socket,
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
                                &pool,
                                &socket,
                                ingest_bound.is_dual_stack,
                                &mut metrics,
                                &signal_tx,
                            );
                        }
                        let _ = reply.send(matched);
                    }
                }
            }

            Some(offer) = offer_rx.recv() => {
                let connected = ingest.as_ref().is_some_and(|i| i.connected);
                let video_spec = ingest.as_ref().and_then(|i| i.video_spec);
                pool.dispatch_offer(offer, &config, connected, video_spec, &mut metrics);
            }

            _ = tokio::time::sleep(sleep_dur) => {}
        }

        // Reap a closed ingest session immediately rather than waiting for the next timer tick.
        if ingest.as_ref().is_some_and(|i| !i.rtc.is_alive()) {
            teardown_ingest(
                &mut ingest,
                &pool,
                &socket,
                ingest_bound.is_dual_stack,
                &mut metrics,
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
                        &pool,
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
                    &pool,
                    &socket,
                    ingest_bound.is_dual_stack,
                    &mut metrics,
                    &signal_tx,
                );
            }

            // 1s derivative metrics snapshot to JSONL file, folded into 5s stdout debug rollup.
            if let Some(ing) = ingest.as_mut()
                && now.duration_since(metrics.last_tick) >= METRICS_INTERVAL
            {
                let codec = ing
                    .video_spec
                    .map(|(c, _)| c.to_string())
                    .unwrap_or_else(|| "pending".to_string());
                pool.tick_metrics(
                    now,
                    codec,
                    &mut metrics,
                    &mut metrics_writer,
                    &status_tx,
                    &mut ing.metrics_rollup,
                );
            } else if ingest.is_none() && status_tx.borrow().is_some() {
                status_tx.send_replace(None);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_ingest_udp(
    buf: &[u8],
    raw_source: SocketAddr,
    bound: &BoundCandidates,
    ingest: &mut Option<IngestSession>,
    pool: &ShardPool,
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
        drain_ingest(ing, pool, socket, bound.is_dual_stack, metrics, signal_tx);
    } else {
        trace!(addr = %source, bytes = buf.len(), "Ignored unmatched ingest UDP packet");
    }
}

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

#[allow(clippy::too_many_arguments)]
fn handle_whip_offer(
    sdp: String,
    bound: &BoundCandidates,
    dtls_cert: Option<&DtlsCert>,
    next_session_seq: &mut u64,
    ingest: &mut Option<IngestSession>,
    pool: &ShardPool,
    metrics: &mut RelayMetrics,
    socket: &UdpSocket,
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
            pool,
            socket,
            bound.is_dual_stack,
            metrics,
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
        pool,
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

fn drain_ingest(
    ing: &mut IngestSession,
    pool: &ShardPool,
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
                    pool.notify_stream_started(Instant::now());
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
                                pool.clear_viewers();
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

                    let video_codec = ing.video_spec.map(|(c, _)| c);
                    pool.fanout_rtp_with(|| {
                        let is_keyframe_start =
                            is_video && is_rtp_keyframe_start(video_codec, &pkt.payload);
                        SharedRtp {
                            is_video,
                            is_keyframe_start,
                            timestamp: pkt.header.timestamp,
                            wall_time: pkt.timestamp,
                            marker: pkt.header.marker,
                            payload: Arc::clone(&pkt.payload),
                        }
                    });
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

fn request_ingest_keyframe(
    ing: &mut IngestSession,
    pool: &ShardPool,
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
        drain_ingest(ing, pool, socket, is_dual_stack, metrics, signal_tx);
    }
}

fn teardown_ingest(
    ingest: &mut Option<IngestSession>,
    pool: &ShardPool,
    socket: &UdpSocket,
    is_dual_stack: bool,
    metrics: &mut RelayMetrics,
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
    // Only announce a stop for streams that were actually announced as started.
    pool.reset_stream(metrics, signal_tx, was_connected);
}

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

#[cfg(test)]
mod tests {
    use super::*;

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
