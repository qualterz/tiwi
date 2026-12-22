use std::collections::VecDeque;

use str0m::crypto::dtls::{DtlsOutput, KeyingMaterial, SrtpProfile};

use crate::random::splitmix64;

/// `SrtpProfile::AEAD_AES_128_GCM` requires `2 * (16-byte key + 12-byte salt) = 56` bytes.
pub(super) fn derive_keying_material(client_nonce: u64, server_nonce: u64) -> [u8; 56] {
    let mut out = [0u8; 56];
    let mut state = splitmix64(client_nonce ^ splitmix64(server_nonce ^ 0x9e37_79b9_7f4a_7c15));
    for chunk in out.chunks_mut(8) {
        state = splitmix64(state);
        chunk.copy_from_slice(&state.to_le_bytes());
    }
    out
}

#[derive(Debug)]
pub(super) enum PendingEvent {
    PeerCert(Vec<u8>),
    Keying([u8; 56]),
    Connected,
    AppData(Vec<u8>),
    CloseNotify,
}

#[derive(Debug)]
pub(super) struct OutputQueue {
    tx_packets: VecDeque<Vec<u8>>,
    rx_events: VecDeque<PendingEvent>,
}

impl OutputQueue {
    pub(super) fn new() -> Self {
        Self {
            tx_packets: VecDeque::new(),
            rx_events: VecDeque::new(),
        }
    }

    pub(super) fn push_tx(&mut self, pkt: Vec<u8>) {
        self.tx_packets.push_back(pkt);
    }

    pub(super) fn push_event(&mut self, event: PendingEvent) {
        self.rx_events.push_back(event);
    }

    pub(super) fn extend_app_data(&mut self, chunks: impl Iterator<Item = Vec<u8>>) {
        self.rx_events.extend(chunks.map(PendingEvent::AppData));
    }

    pub(super) fn poll<'a>(&mut self, buf: &'a mut [u8]) -> Option<DtlsOutput<'a>> {
        if let Some(pkt) = self.tx_packets.front() {
            if buf.len() < pkt.len() {
                return Some(DtlsOutput::BufferTooSmall { needed: pkt.len() });
            }
            let n = pkt.len();
            buf[..n].copy_from_slice(pkt);
            self.tx_packets.pop_front();
            return Some(DtlsOutput::Packet(&buf[..n]));
        }
        if let Some(PendingEvent::PeerCert(b) | PendingEvent::AppData(b)) = self.rx_events.front()
            && buf.len() < b.len()
        {
            return Some(DtlsOutput::BufferTooSmall { needed: b.len() });
        }
        let event = self.rx_events.pop_front()?;
        Some(match event {
            PendingEvent::PeerCert(b) => {
                buf[..b.len()].copy_from_slice(&b);
                DtlsOutput::PeerCert(&buf[..b.len()])
            }
            PendingEvent::AppData(b) => {
                buf[..b.len()].copy_from_slice(&b);
                DtlsOutput::ApplicationData(&buf[..b.len()])
            }
            PendingEvent::Keying(material) => DtlsOutput::KeyingMaterial(
                KeyingMaterial::new(&material),
                SrtpProfile::AEAD_AES_128_GCM,
            ),
            PendingEvent::Connected => DtlsOutput::Connected,
            PendingEvent::CloseNotify => DtlsOutput::CloseNotify,
        })
    }
}
