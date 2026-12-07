pub(crate) mod chat;
pub mod direct;
pub mod discord;
pub mod relay;
pub mod signal;
#[cfg(feature = "whip")]
pub mod whip;

use std::net::IpAddr;
use std::path::PathBuf;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;

pub use direct::{DirectCommand, DirectEngine, DirectVideoConfig, EncodedFrame, VideoCodec};
pub use discord::{DEFAULT_DISCORD_APP_ID, DiscordPresence};
pub use relay::metrics::{MetricsSnapshot, MetricsWriter, format_utc_filename_ts, prune_old_files};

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
