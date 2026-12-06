pub(crate) mod chat;
pub mod discord;
#[cfg(any(test, feature = "dst"))]
pub mod dst;
pub mod relay;
pub mod signal;
#[cfg(feature = "whip")]
pub mod whip;

use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;
use tokio::sync::{mpsc, oneshot, watch};
use tracing::info;

pub use discord::{DEFAULT_DISCORD_APP_ID, DiscordPresence};
pub use relay::DirectCommand;
pub use relay::metrics::{MetricsSnapshot, MetricsWriter, format_utc_filename_ts, prune_old_files};
pub use relay::packetize::{DirectVideoConfig, EncodedFrame, VideoCodec};

pub const DEFAULT_VIEWER_URL: &str = "https://qualterz.github.io/tiwi/";
pub const DEFAULT_MQTT_URL: &str = "wss://broker.emqx.io:8084/mqtt";
pub const DEFAULT_STUN_SERVER: &str = "stun.l.google.com:19302";

/// Core configuration for running the Tiwi media relay and signaling engine.
#[derive(Debug, Clone)]
pub struct RelayConfig {
    pub token: String,
    pub viewer_url: String,
    pub mqtt_url: String,
    pub stun_server: String,
    pub public_ip: Option<IpAddr>,
    pub media_port: u16,
    pub max_peers: usize,
    pub max_uplink_mbps: f64,
    pub logs_dir: Option<PathBuf>,
    pub discord_activity: bool,
    pub discord_app_id: String,
}

impl Default for RelayConfig {
    fn default() -> Self {
        Self {
            token: generate_token(),
            viewer_url: DEFAULT_VIEWER_URL.to_string(),
            mqtt_url: DEFAULT_MQTT_URL.to_string(),
            stun_server: DEFAULT_STUN_SERVER.to_string(),
            public_ip: None,
            media_port: 0,
            max_peers: 0,
            max_uplink_mbps: 0.0,
            logs_dir: None,
            discord_activity: false,
            discord_app_id: DEFAULT_DISCORD_APP_ID.to_string(),
        }
    }
}

impl RelayConfig {
    pub fn watch_url(&self) -> String {
        let base = self.viewer_url.trim_end_matches('#');
        format!("{base}#{}", self.token)
    }
}

pub fn default_logs_dir() -> Option<PathBuf> {
    dirs::data_local_dir().map(|d| d.join("tiwi").join("logs"))
}

pub fn generate_token() -> String {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Embedded Tiwi relay engine accepting encoded video/audio frames directly
/// (without WHIP HTTP/DTLS ingest), intended for native integrations like the OBS plugin.
pub struct DirectEngine {
    watch_url: String,
    direct_tx: mpsc::Sender<DirectCommand>,
    status_rx: watch::Receiver<Option<MetricsSnapshot>>,
    signaling_connected: Arc<AtomicBool>,
    shutdown_tx: watch::Sender<bool>,
    discord: DiscordPresence,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl DirectEngine {
    pub fn start(mut config: RelayConfig) -> Result<Self, String> {
        if config.token.is_empty() {
            config.token = generate_token();
        }
        let watch_url = config.watch_url();
        let discord = DiscordPresence::new(config.discord_app_id.clone(), config.discord_activity);

        let (direct_tx, direct_rx) = mpsc::channel(512);
        let (offer_tx, offer_rx) = mpsc::channel(64);
        let (signal_tx, signal_rx) = mpsc::channel(32);
        let (status_tx, status_rx) = watch::channel(None);
        let signaling_connected = Arc::new(AtomicBool::new(false));
        let signal_connected_flag = Arc::clone(&signaling_connected);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let worker = std::thread::Builder::new()
            .name("tiwi-direct-engine".to_string())
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(e) => {
                        tracing::error!(err = %e, "Failed to build direct engine runtime");
                        return;
                    }
                };

                rt.block_on(async move {
                    let signal_task = tokio::spawn(signal::run(
                        config.mqtt_url.clone(),
                        config.token.clone(),
                        offer_tx,
                        signal_rx,
                        Some(signal_connected_flag),
                    ));

                    relay::run_direct(
                        config,
                        status_tx,
                        direct_rx,
                        offer_rx,
                        signal_tx,
                        shutdown_rx,
                    )
                    .await;

                    let _ = signal_task.await;
                    info!("Direct engine stopped cleanly");
                });
            })
            .map_err(|e| format!("Failed to spawn direct engine thread: {e}"))?;

        Ok(Self {
            watch_url,
            direct_tx,
            status_rx,
            signaling_connected,
            shutdown_tx,
            discord,
            worker: Some(worker),
        })
    }

    pub fn watch_url(&self) -> &str {
        &self.watch_url
    }

    /// Enables or disables Discord Activity live.
    pub fn set_discord_activity(&self, enabled: bool) {
        self.discord.set_enabled(enabled);
    }

    /// Announces stream start and initializes the RTP packetizer for the given video codec.
    pub fn start_stream(&self, video: DirectVideoConfig, run_ts: String) -> bool {
        let ok = self
            .direct_tx
            .blocking_send(DirectCommand::Start { video, run_ts })
            .is_ok();
        if ok {
            self.discord.set_streaming(self.watch_url.clone());
        }
        ok
    }

    /// Pushes an encoded video or audio frame without blocking the caller thread.
    pub fn push_frame(&self, frame: EncodedFrame) -> bool {
        self.direct_tx.try_send(DirectCommand::Frame(frame)).is_ok()
    }

    /// Tears down all viewer sessions and announces stream stop over signaling.
    pub fn stop_stream(&self) -> bool {
        self.discord.stop_streaming();
        let (tx, rx) = oneshot::channel();
        if self
            .direct_tx
            .blocking_send(DirectCommand::Stop { done: Some(tx) })
            .is_err()
        {
            return false;
        }
        let _ = rx.blocking_recv();
        true
    }

    /// Returns the most recent 1-second metrics snapshot, or `None` when idle.
    pub fn metrics(&self) -> Option<MetricsSnapshot> {
        self.status_rx.borrow().clone()
    }

    /// Returns whether the MQTT signaling broker connection is currently established.
    pub fn signaling_connected(&self) -> bool {
        self.signaling_connected.load(Ordering::Acquire)
    }

    /// Gracefully shuts down the relay, flushes `StreamStop` over MQTT, and joins the worker thread.
    pub fn shutdown(mut self) {
        self.shutdown_inner();
    }

    fn shutdown_inner(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for DirectEngine {
    fn drop(&mut self) {
        self.shutdown_inner();
    }
}
