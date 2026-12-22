//! Deterministic cryptography fixtures and providers for `str0m` in DST runs.
//!
//! Eliminates wall-clock DTLS/key-generation nondeterminism and per-viewer ECDSA
//! overhead by:
//! - Seeding `str0m`'s thread-local `fastrand` RNG from [`StreamId::Str0m`].
//! - Installing `SimDtlsProvider` and `PassThroughSrtpProvider` while reusing
//!   `str0m`'s stateless SHA-1/HMAC/SHA-256 hashers for STUN and `a=fingerprint`.
//!
//! Known limitation — cross-process determinism: the `fastrand` seed above pins
//! str0m's *randomness* (ICE tie-breakers, STUN transaction ids and SSRCs all draw
//! through `NonCryptographicRng`), but str0m also keeps process-random internal
//! *ordering* (HashMap iteration over session/stream state) that the DST cannot
//! reach. For most seeds this never surfaces — seed 42 reproduces byte-identically
//! across processes — but seed 7 (internet env, churn, up to 96 viewers) forks into
//! two valid trace outputs: first observed as a 4-byte STUN Binding Request
//! difference (USE-CANDIDATE present vs absent) at t=340394, cascading to plis 341
//! vs 344. Both fingerprints pass all assertions, so seed 7 is gated on assertions
//! only, not on a single fingerprint.

mod dtls;
mod srtp;

use str0m::crypto::dtls::DtlsCert;
use str0m::crypto::{CryptoProvider, from_feature_flags};

use crate::random::{Seed, StreamId};

use dtls::SIM_DTLS;
use srtp::PASS_THROUGH_SRTP;

const HOST_CERT_BYTES: &[u8] = b"tiwi-dst-host-dtls-cert-v1";
const HOST_KEY_BYTES: &[u8] = b"tiwi-dst-host-dtls-key-v1";
const VIEWER_CERT_BYTES: &[u8] = b"tiwi-dst-viewer-dtls-cert-v1";
const VIEWER_KEY_BYTES: &[u8] = b"tiwi-dst-viewer-dtls-key-v1";

/// Initializes `str0m` and `is` for a deterministic simulation run.
///
/// Seeds `fastrand` on the calling thread from `(seed, StreamId::Str0m)` and installs
/// the process-wide deterministic [`CryptoProvider`] combining `SimDtlsProvider` and
/// `PassThroughSrtpProvider` with `str0m`'s stateless hash/HMAC providers.
pub fn init_str0m_for_seed(seed: Seed) {
    fastrand::seed(seed.raw(StreamId::Str0m));
    dtls::reset_session_nonces();
    let base = from_feature_flags();
    CryptoProvider {
        srtp_provider: &PASS_THROUGH_SRTP,
        sha1_hmac_provider: base.sha1_hmac_provider,
        sha1_provider: base.sha1_provider,
        sha256_provider: base.sha256_provider,
        dtls_provider: &SIM_DTLS,
    }
    .install_process_default();
}

/// Returns the static deterministic DTLS certificate fixture used by the relay host.
pub fn host_cert() -> DtlsCert {
    DtlsCert {
        certificate: HOST_CERT_BYTES.to_vec(),
        private_key: HOST_KEY_BYTES.to_vec(),
    }
}

/// Returns the static deterministic DTLS certificate fixture used by simulated viewers.
pub fn viewer_cert() -> DtlsCert {
    DtlsCert {
        certificate: VIEWER_CERT_BYTES.to_vec(),
        private_key: VIEWER_KEY_BYTES.to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use str0m::crypto::CryptoProvider;
    use str0m::net::Protocol;
    use str0m::{Candidate, Event, Input, Output, Rtc, RtcConfig};

    use super::{host_cert, init_str0m_for_seed, viewer_cert};
    use crate::engine::time::SimTime;
    use crate::random::Seed;

    fn exchange_rtc(host: &mut Rtc, viewer: &mut Rtc, mut now: SimTime) -> (bool, bool, bool) {
        let mut connected = [false; 2];
        let mut got_hello = false;
        for _ in 0..32 {
            let instant = now.to_instant();
            host.handle_input(Input::Timeout(instant))
                .expect("host tick");
            viewer
                .handle_input(Input::Timeout(instant))
                .expect("viewer tick");
            if pump_one(host, viewer, instant, &mut connected[0], &mut got_hello)
                || pump_one(viewer, host, instant, &mut connected[1], &mut got_hello)
            {
                now = now.saturating_add_micros(5_000);
                continue;
            }
            if connected[0] && connected[1] && got_hello {
                break;
            }
            now = now.saturating_add_micros(10_000);
        }
        (connected[0], connected[1], got_hello)
    }

    fn pump_one(
        src: &mut Rtc,
        dst: &mut Rtc,
        now: std::time::Instant,
        connected: &mut bool,
        got_hello: &mut bool,
    ) -> bool {
        let mut moved = false;
        while let Ok(out) = src.poll_output() {
            match out {
                Output::Transmit(tx) => {
                    let recv = str0m::net::Receive {
                        proto: Protocol::Udp,
                        source: tx.source,
                        destination: tx.destination,
                        contents: (&*tx.contents).try_into().expect("datagram"),
                    };
                    let _ = dst.handle_input(Input::Receive(now, recv));
                    moved = true;
                }
                Output::Event(Event::Connected) => *connected = true,
                Output::Event(Event::ChannelOpen(cid, _)) => {
                    if let Some(mut ch) = src.channel(cid) {
                        let _ = ch.write(false, b"ping");
                    }
                }
                Output::Event(Event::ChannelData(d)) if d.data == b"ping" => *got_hello = true,
                Output::Event(_) => {}
                Output::Timeout(_) => break,
            }
        }
        moved
    }

    #[test]
    fn cert_fixtures_are_deterministic_and_distinct() {
        let h1 = host_cert();
        let h2 = host_cert();
        let v1 = viewer_cert();

        assert_eq!(h1.certificate, h2.certificate);
        assert_eq!(h1.private_key, h2.private_key);
        assert_ne!(h1.certificate, v1.certificate);
        assert_ne!(h1.private_key, v1.private_key);
    }

    #[test]
    fn init_str0m_for_seed_connects_rtc_peers_and_verifies_fingerprint() {
        init_str0m_for_seed(Seed(42));
        assert!(CryptoProvider::get_default().is_some());

        let t0 = SimTime::ZERO;
        let host_addr = "10.0.0.1:5000".parse().expect("host addr");
        let viewer_addr = "10.1.0.2:5001".parse().expect("viewer addr");

        let mut host = RtcConfig::new()
            .set_dtls_cert(host_cert())
            .build(t0.to_instant());
        let mut viewer = RtcConfig::new()
            .set_dtls_cert(viewer_cert())
            .build(t0.to_instant());

        host.add_local_candidate(Candidate::host(host_addr, "udp").expect("host cand"));
        viewer.add_local_candidate(Candidate::host(viewer_addr, "udp").expect("viewer cand"));

        let mut change = viewer.sdp_api();
        change.add_channel("player".to_string());
        let (offer, pending) = change.apply().expect("offer");
        let answer = host.sdp_api().accept_offer(offer).expect("answer");
        viewer
            .sdp_api()
            .accept_answer(pending, answer)
            .expect("accept answer");

        let (h_conn, v_conn, got_hello) = exchange_rtc(&mut host, &mut viewer, t0);
        assert!(h_conn && v_conn && got_hello);
    }
}
