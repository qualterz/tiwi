mod output;
mod record;

use std::cell::Cell;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

use str0m::crypto::CryptoError;
use str0m::crypto::dtls::{
    DtlsCert, DtlsImplError, DtlsInstance, DtlsOutput, DtlsProvider, DtlsVersion, ProtocolVersion,
};

use output::{OutputQueue, PendingEvent, derive_keying_material};
use record::RecordOp;

pub(super) static SIM_DTLS: SimDtlsProvider = SimDtlsProvider;

const RETRANSMIT_INTERVAL: Duration = Duration::from_millis(250);
const MAX_RETRANSMIT_INTERVAL: Duration = Duration::from_secs(2);
const IDLE_TIMEOUT: Duration = Duration::from_secs(3600);
const NONCE_LEN: usize = 8;
const CLIENT_HELLO_MIN_LEN: usize = 320;
const SERVER_HELLO_CERT_LEN: usize = 1140;
const SERVER_DONE_LEN: usize = 240;

thread_local! {
    static NEXT_SESSION_NONCE: Cell<u64> = const { Cell::new(1) };
}

pub(super) fn reset_session_nonces() {
    NEXT_SESSION_NONCE.with(|c| c.set(1));
}

fn next_session_nonce() -> u64 {
    NEXT_SESSION_NONCE.with(|c| {
        let n = c.get();
        c.set(n.wrapping_add(1));
        n
    })
}

#[derive(Debug)]
pub(super) struct SimDtlsProvider;

impl DtlsProvider for SimDtlsProvider {
    fn generate_certificate(&self) -> Option<DtlsCert> {
        Some(super::viewer_cert())
    }

    fn new_dtls(
        &self,
        cert: &DtlsCert,
        now: Instant,
        _dtls_version: DtlsVersion,
        mtu: Option<usize>,
    ) -> Result<Box<dyn DtlsInstance>, CryptoError> {
        Ok(Box::new(SimDtlsInstance::new(
            cert.certificate.clone(),
            now,
            mtu,
        )))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandshakeState {
    Idle,
    ClientSentHello,
    ServerReceivedHello,
    Connected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CloseState {
    Open,
    Closing,
    Closed,
}

#[derive(Debug)]
struct SimDtlsInstance {
    local_cert: Vec<u8>,
    local_nonce: u64,
    peer_nonce: Option<u64>,
    peer_cert: Option<Vec<u8>>,
    got_server_hello: bool,
    got_server_done: bool,
    mtu: Option<usize>,
    state: HandshakeState,
    active: bool,
    close_state: CloseState,
    last_now: Instant,
    retransmit_at: Instant,
    retransmit_interval: Duration,
    output: OutputQueue,
    early_rx_app: VecDeque<Vec<u8>>,
}

impl SimDtlsInstance {
    fn new(local_cert: Vec<u8>, now: Instant, mtu: Option<usize>) -> Self {
        Self {
            local_cert,
            local_nonce: next_session_nonce(),
            peer_nonce: None,
            peer_cert: None,
            got_server_hello: false,
            got_server_done: false,
            mtu,
            state: HandshakeState::Idle,
            active: false,
            close_state: CloseState::Open,
            last_now: now,
            retransmit_at: now + IDLE_TIMEOUT,
            retransmit_interval: RETRANSMIT_INTERVAL,
            output: OutputQueue::new(),
            early_rx_app: VecDeque::new(),
        }
    }

    fn encode_hello_payload(&self, min_len: usize) -> Vec<u8> {
        let cap = self.mtu.map_or(min_len, |m| {
            m.saturating_sub(34).max(NONCE_LEN + self.local_cert.len())
        });
        let target_len = min_len.min(cap);
        let mut payload = Vec::with_capacity(target_len.max(NONCE_LEN + self.local_cert.len()));
        payload.extend_from_slice(&self.local_nonce.to_le_bytes());
        payload.extend_from_slice(&self.local_cert);
        if payload.len() < target_len {
            payload.resize(target_len, 0xD7);
        }
        payload
    }

    fn decode_hello_payload(payload: &[u8]) -> Option<(u64, Vec<u8>)> {
        if payload.len() < NONCE_LEN {
            return None;
        }
        let nonce = u64::from_le_bytes(payload[..NONCE_LEN].try_into().ok()?);
        let cert_end = payload[NONCE_LEN..]
            .iter()
            .rposition(|&b| b != 0xD7)
            .map_or(NONCE_LEN, |i| NONCE_LEN + i + 1);
        Some((nonce, payload[NONCE_LEN..cert_end].to_vec()))
    }

    fn encode_server_done_payload(&self) -> Vec<u8> {
        let mut payload = Vec::with_capacity(SERVER_DONE_LEN);
        payload.extend_from_slice(&self.local_nonce.to_le_bytes());
        payload.resize(SERVER_DONE_LEN, 0xD8);
        payload
    }

    fn push_server_flight(&mut self) {
        self.output.push_tx(
            RecordOp::ServerHello.encode(&self.encode_hello_payload(SERVER_HELLO_CERT_LEN)),
        );
        self.output
            .push_tx(RecordOp::ServerHelloDone.encode(&self.encode_server_done_payload()));
    }

    fn complete_handshake(&mut self, peer_cert: Option<Vec<u8>>, peer_nonce: u64) {
        self.state = HandshakeState::Connected;
        let (client_nonce, server_nonce) = if self.active {
            (self.local_nonce, peer_nonce)
        } else {
            (peer_nonce, self.local_nonce)
        };
        if let Some(cert) = peer_cert {
            self.output.push_event(PendingEvent::PeerCert(cert));
        }
        self.output
            .push_event(PendingEvent::Keying(derive_keying_material(
                client_nonce,
                server_nonce,
            )));
        self.output.push_event(PendingEvent::Connected);
    }

    fn maybe_finish_client_handshake(&mut self) {
        if self.got_server_hello
            && self.got_server_done
            && let Some(server_nonce) = self.peer_nonce
        {
            self.output.push_tx(RecordOp::ClientFinished.encode(&[]));
            let cert = self.peer_cert.take();
            self.complete_handshake(cert, server_nonce);
        }
    }
}

impl DtlsInstance for SimDtlsInstance {
    fn set_active(&mut self, active: bool) {
        self.active = active;
        if active && self.state == HandshakeState::Idle {
            self.state = HandshakeState::ClientSentHello;
            self.output.push_tx(
                RecordOp::ClientHello.encode(&self.encode_hello_payload(CLIENT_HELLO_MIN_LEN)),
            );
            self.retransmit_interval = RETRANSMIT_INTERVAL;
            self.retransmit_at = self.last_now + self.retransmit_interval;
        }
    }

    fn handle_packet(&mut self, packet: &[u8]) -> Result<(), DtlsImplError> {
        if self.close_state == CloseState::Closed {
            return Ok(());
        }
        let Some((op, payload)) = RecordOp::decode(packet) else {
            return Ok(());
        };
        match (op, self.active, self.state) {
            (RecordOp::ClientHello, false, HandshakeState::Idle) => {
                let Some((nonce, cert)) = Self::decode_hello_payload(payload) else {
                    return Ok(());
                };
                self.peer_nonce = Some(nonce);
                self.peer_cert = Some(cert);
                self.state = HandshakeState::ServerReceivedHello;
                self.retransmit_interval = RETRANSMIT_INTERVAL;
                self.push_server_flight();
                self.retransmit_at = self.last_now + self.retransmit_interval;
            }
            (RecordOp::ClientHello, false, HandshakeState::ServerReceivedHello) => {
                self.push_server_flight();
                self.retransmit_at = self.last_now + self.retransmit_interval;
            }
            (RecordOp::ServerHello, true, HandshakeState::ClientSentHello) => {
                let Some((nonce, cert)) = Self::decode_hello_payload(payload) else {
                    return Ok(());
                };
                self.peer_nonce = Some(nonce);
                self.peer_cert = Some(cert);
                self.got_server_hello = true;
                self.maybe_finish_client_handshake();
            }
            (RecordOp::ServerHelloDone, true, HandshakeState::ClientSentHello) => {
                if payload.len() < NONCE_LEN {
                    return Ok(());
                }
                let Ok(bytes) = payload[..NONCE_LEN].try_into() else {
                    return Ok(());
                };
                self.peer_nonce = Some(u64::from_le_bytes(bytes));
                self.got_server_done = true;
                self.maybe_finish_client_handshake();
            }
            (
                RecordOp::ServerHello | RecordOp::ServerHelloDone,
                true,
                HandshakeState::Connected,
            ) => {
                // Server missed our earlier Finished; resend idempotently.
                self.output.push_tx(RecordOp::ClientFinished.encode(&[]));
            }
            (RecordOp::ClientFinished, false, HandshakeState::ServerReceivedHello) => {
                let cert = self.peer_cert.take();
                let client_nonce = self.peer_nonce.unwrap_or(0);
                self.complete_handshake(cert, client_nonce);
                self.output.extend_app_data(self.early_rx_app.drain(..));
            }
            (RecordOp::AppData, _, HandshakeState::Connected) => {
                self.output
                    .push_event(PendingEvent::AppData(payload.to_vec()));
            }
            (RecordOp::AppData, false, HandshakeState::ServerReceivedHello) => {
                // Client Finished and initial SCTP AppData leave in one burst and can reorder under jitter.
                self.early_rx_app.push_back(payload.to_vec());
            }
            (RecordOp::CloseNotify, _, _) => {
                self.close_state = CloseState::Closed;
                self.output.push_event(PendingEvent::CloseNotify);
            }
            _ => {}
        }
        Ok(())
    }

    fn poll_output<'a>(&mut self, buf: &'a mut [u8]) -> DtlsOutput<'a> {
        if let Some(out) = self.output.poll(buf) {
            return out;
        }
        if self.close_state == CloseState::Closing {
            self.close_state = CloseState::Closed;
        }
        let has_retransmit = matches!(
            self.state,
            HandshakeState::ClientSentHello | HandshakeState::ServerReceivedHello
        );
        let timeout = if self.close_state != CloseState::Closed && has_retransmit {
            self.retransmit_at
        } else {
            self.last_now + IDLE_TIMEOUT
        };
        DtlsOutput::Timeout(timeout)
    }

    fn handle_timeout(&mut self, now: Instant) -> Result<(), DtlsImplError> {
        self.last_now = now;
        if self.close_state == CloseState::Closed || now < self.retransmit_at {
            return Ok(());
        }
        match self.state {
            HandshakeState::ClientSentHello => {
                self.output.push_tx(
                    RecordOp::ClientHello.encode(&self.encode_hello_payload(CLIENT_HELLO_MIN_LEN)),
                );
            }
            HandshakeState::ServerReceivedHello => self.push_server_flight(),
            HandshakeState::Idle | HandshakeState::Connected => return Ok(()),
        }
        self.retransmit_interval = (self.retransmit_interval * 2).min(MAX_RETRANSMIT_INTERVAL);
        self.retransmit_at = now + self.retransmit_interval;
        Ok(())
    }

    fn send_application_data(&mut self, data: &[u8]) -> Result<usize, DtlsImplError> {
        if self.close_state != CloseState::Open {
            return Err(DtlsImplError::ConnectionClosed);
        }
        if self.state != HandshakeState::Connected || data.is_empty() {
            return Ok(0);
        }
        self.output.push_tx(RecordOp::AppData.encode(data));
        Ok(data.len())
    }

    fn is_active(&self) -> bool {
        self.active
    }

    fn protocol_version(&self) -> Option<ProtocolVersion> {
        (self.state == HandshakeState::Connected).then_some(ProtocolVersion::DTLS1_2)
    }

    fn is_closing(&self) -> bool {
        self.close_state == CloseState::Closing
    }

    fn is_closed(&self) -> bool {
        self.close_state == CloseState::Closed
    }

    fn close(&mut self) -> Result<(), DtlsImplError> {
        if self.close_state != CloseState::Open {
            return Ok(());
        }
        self.close_state = CloseState::Closing;
        self.output.push_tx(RecordOp::CloseNotify.encode(&[]));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use str0m::crypto::dtls::{
        DtlsInstance, DtlsOutput, DtlsProvider, DtlsVersion, ProtocolVersion,
    };

    use super::{SIM_DTLS, reset_session_nonces};
    use crate::engine::crypto::{host_cert, viewer_cert};
    use crate::engine::time::SimTime;

    struct DrainedOutputs {
        packets: Vec<Vec<u8>>,
        app_data: Vec<Vec<u8>>,
        keying: Option<Vec<u8>>,
        connected: bool,
        closed_notify: bool,
        timeout: Option<Instant>,
    }

    fn drain_packets(inst: &mut dyn DtlsInstance) -> DrainedOutputs {
        let mut buf = [0u8; 2048];
        let mut out = DrainedOutputs {
            packets: Vec::new(),
            app_data: Vec::new(),
            keying: None,
            connected: false,
            closed_notify: false,
            timeout: None,
        };
        loop {
            match inst.poll_output(&mut buf) {
                DtlsOutput::Packet(p) => out.packets.push(p.to_vec()),
                DtlsOutput::ApplicationData(d) => out.app_data.push(d.to_vec()),
                DtlsOutput::Connected => out.connected = true,
                DtlsOutput::CloseNotify => out.closed_notify = true,
                DtlsOutput::KeyingMaterial(km, _) => out.keying = Some(km.to_vec()),
                DtlsOutput::PeerCert(_) => {}
                DtlsOutput::Timeout(t) => {
                    out.timeout = Some(t);
                    break;
                }
                _ => break,
            }
        }
        out
    }

    #[test]
    fn sim_dtls_handshake_retransmit_app_data_and_close() {
        reset_session_nonces();
        let t0 = SimTime::ZERO.to_instant();
        let mut client = SIM_DTLS
            .new_dtls(&viewer_cert(), t0, DtlsVersion::Dtls12, None)
            .expect("client");
        let mut server = SIM_DTLS
            .new_dtls(&host_cert(), t0, DtlsVersion::Dtls12, None)
            .expect("server");

        server.set_active(false);
        client.set_active(true);

        // Drop the first ClientHello, then trigger timeout retransmit.
        let dropped = drain_packets(&mut *client);
        assert_eq!(dropped.packets.len(), 1);
        assert!(dropped.packets[0][0] >= 20 && dropped.packets[0][0] < 64);
        assert_eq!(
            client
                .send_application_data(b"early")
                .expect("pre-handshake"),
            0
        );

        let t1 = t0 + Duration::from_millis(250);
        client.handle_timeout(t1).expect("retransmit");
        let ch = drain_packets(&mut *client);
        assert_eq!(
            ch.timeout
                .expect("retransmit timeout")
                .saturating_duration_since(t1),
            Duration::from_millis(500)
        );
        server
            .handle_packet(&ch.packets[0])
            .expect("server recv ch");
        let sh = drain_packets(&mut *server);
        assert_eq!(sh.packets.len(), 2, "server flight uses two datagrams");
        assert!(sh.packets[0].len() > 1_000, "ServerHello carries cert size");
        // Deliver ServerHelloDone before ServerHello to verify flight reordering tolerance.
        client
            .handle_packet(&sh.packets[1])
            .expect("client recv sh done first");
        assert!(!drain_packets(&mut *client).connected);
        client
            .handle_packet(&sh.packets[0])
            .expect("client recv sh");
        let fin = drain_packets(&mut *client);
        assert!(fin.connected);
        server
            .handle_packet(&fin.packets[0])
            .expect("server recv fin");
        let srv_done = drain_packets(&mut *server);
        assert!(srv_done.connected);
        assert_eq!(fin.keying, srv_done.keying);
        assert_eq!(client.protocol_version(), Some(ProtocolVersion::DTLS1_2));

        assert_eq!(client.send_application_data(b"sctp").expect("send"), 4);
        let app = drain_packets(&mut *client);
        server.handle_packet(&app.packets[0]).expect("recv app");
        let rx = drain_packets(&mut *server);
        assert_eq!(rx.app_data, vec![b"sctp".to_vec()]);

        client.close().expect("close");
        let alerts = drain_packets(&mut *client);
        assert!(client.is_closed());
        server
            .handle_packet(&alerts.packets[0])
            .expect("close notify");
        let closed = drain_packets(&mut *server);
        assert!(closed.closed_notify && server.is_closed());
    }

    #[test]
    fn sim_dtls_derives_distinct_keying_material_per_session() {
        reset_session_nonces();
        let t0 = SimTime::ZERO.to_instant();
        let run_one = || {
            let mut client = SIM_DTLS
                .new_dtls(&viewer_cert(), t0, DtlsVersion::Dtls12, None)
                .expect("client");
            let mut server = SIM_DTLS
                .new_dtls(&host_cert(), t0, DtlsVersion::Dtls12, None)
                .expect("server");
            server.set_active(false);
            client.set_active(true);
            let ch = drain_packets(&mut *client);
            server.handle_packet(&ch.packets[0]).expect("ch");
            let sh = drain_packets(&mut *server);
            for pkt in &sh.packets {
                client.handle_packet(pkt).expect("sh");
            }
            drain_packets(&mut *client).keying.expect("keying")
        };
        assert_ne!(run_one(), run_one());
    }
}
