use std::io::{self, Read, Write};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::json;
use tracing::{debug, info, warn};

/// Default Discord Application ID (public client_id from Discord Developer Portal).
pub const DEFAULT_DISCORD_APP_ID: &str = "1577651379533779065";

const OP_HANDSHAKE: u32 = 0;
const OP_FRAME: u32 = 1;
const OP_CLOSE: u32 = 2;
const MAX_IPC_SLOTS: u8 = 10;
const REFRESH_INTERVAL: Duration = Duration::from_secs(15);
#[cfg(unix)]
const IPC_IO_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug)]
enum PresenceCmd {
    SetEnabled(bool),
    SetStreaming { watch_url: String },
    StopStreaming,
    Shutdown,
}

/// Non-blocking handle for controlling Discord Rich Presence from the relay or OBS dock.
pub struct DiscordPresence {
    tx: mpsc::Sender<PresenceCmd>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl DiscordPresence {
    pub fn new(app_id: String, enabled: bool) -> Self {
        let (tx, rx) = mpsc::channel();
        let worker = std::thread::Builder::new()
            .name("tiwi-discord-rpc".to_string())
            .spawn(move || run_worker(app_id, enabled, rx))
            .ok();
        Self { tx, worker }
    }

    pub fn set_enabled(&self, enabled: bool) {
        let _ = self.tx.send(PresenceCmd::SetEnabled(enabled));
    }

    pub fn set_streaming(&self, watch_url: String) {
        let _ = self.tx.send(PresenceCmd::SetStreaming { watch_url });
    }

    pub fn stop_streaming(&self) {
        let _ = self.tx.send(PresenceCmd::StopStreaming);
    }
}

impl Drop for DiscordPresence {
    fn drop(&mut self) {
        let _ = self.tx.send(PresenceCmd::Shutdown);
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn run_worker(app_id: String, mut enabled: bool, rx: mpsc::Receiver<PresenceCmd>) {
    let mut client: Option<IpcClient> = None;
    let mut active_stream: Option<(String, u64)> = None;
    let mut nonce: u64 = 1;

    loop {
        let cmd = if enabled && let Some((url, started_at)) = active_stream.as_ref() {
            match rx.recv_timeout(REFRESH_INTERVAL) {
                Ok(cmd) => cmd,
                Err(RecvTimeoutError::Timeout) => {
                    apply_activity(&app_id, &mut client, url, *started_at, &mut nonce, false);
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => break,
            }
        } else {
            match rx.recv() {
                Ok(cmd) => cmd,
                Err(_) => break,
            }
        };

        match cmd {
            PresenceCmd::SetEnabled(next) => {
                if enabled == next {
                    continue;
                }
                enabled = next;
                if enabled {
                    if let Some((url, started_at)) = active_stream.as_ref() {
                        apply_activity(&app_id, &mut client, url, *started_at, &mut nonce, true);
                    }
                } else {
                    clear_activity(&mut client, &mut nonce);
                }
            }
            PresenceCmd::SetStreaming { watch_url } => {
                let started_at = now_epoch_secs();
                if enabled {
                    apply_activity(
                        &app_id,
                        &mut client,
                        &watch_url,
                        started_at,
                        &mut nonce,
                        true,
                    );
                }
                active_stream = Some((watch_url, started_at));
            }
            PresenceCmd::StopStreaming => {
                active_stream = None;
                clear_activity(&mut client, &mut nonce);
            }
            PresenceCmd::Shutdown => {
                clear_activity(&mut client, &mut nonce);
                break;
            }
        }
    }
}

fn apply_activity(
    app_id: &str,
    client: &mut Option<IpcClient>,
    watch_url: &str,
    started_at: u64,
    nonce: &mut u64,
    warn_on_connect_err: bool,
) {
    if app_id.trim().is_empty() {
        if warn_on_connect_err {
            warn!("Discord Activity enabled, but discord_app_id is empty");
        }
        return;
    }

    let was_connected = client.is_some();
    let c = match client.as_mut() {
        Some(c) => c,
        None => match IpcClient::connect(app_id) {
            Ok(c) => client.insert(c),
            Err(e) => {
                if warn_on_connect_err {
                    warn!(err = %e, "Discord desktop client not reachable for Discord Activity");
                } else {
                    debug!(err = %e, "Discord desktop client still not reachable");
                }
                return;
            }
        },
    };

    let payload = build_set_activity_payload(std::process::id(), watch_url, started_at, *nonce);
    *nonce += 1;

    match c.send_and_read(OP_FRAME, &payload) {
        Ok(()) => {
            if !was_connected {
                info!("Discord Activity active");
            }
        }
        Err(e) => {
            warn!(err = %e, "Discord Activity update failed; reconnecting once");
            *client = None;
            match IpcClient::connect(app_id).and_then(|mut reconnected| {
                reconnected
                    .send_and_read(OP_FRAME, &payload)
                    .map(|()| reconnected)
            }) {
                Ok(reconnected) => {
                    *client = Some(reconnected);
                    info!("Discord Activity active");
                }
                Err(retry_err) => {
                    warn!(err = %retry_err, "Discord Activity reconnect failed");
                }
            }
        }
    }
}

fn clear_activity(client: &mut Option<IpcClient>, nonce: &mut u64) {
    let Some(mut c) = client.take() else {
        return;
    };
    let payload = build_clear_activity_payload(std::process::id(), *nonce);
    *nonce += 1;
    let _ = c.send_and_read(OP_FRAME, &payload);
}

fn build_set_activity_payload(pid: u32, watch_url: &str, started_at: u64, nonce: u64) -> String {
    json!({
        "cmd": "SET_ACTIVITY",
        "args": {
            "pid": pid,
            "activity": {
                "details": "Streaming",
                "timestamps": {
                    "start": started_at
                },
                "buttons": [
                    {
                        "label": "Watch",
                        "url": watch_url
                    }
                ]
            }
        },
        "nonce": format!("tiwi-{nonce}")
    })
    .to_string()
}

fn build_clear_activity_payload(pid: u32, nonce: u64) -> String {
    json!({
        "cmd": "SET_ACTIVITY",
        "args": {
            "pid": pid,
            "activity": null
        },
        "nonce": format!("tiwi-{nonce}")
    })
    .to_string()
}

fn encode_ipc_frame(op: u32, payload: &str) -> Vec<u8> {
    let bytes = payload.as_bytes();
    let mut frame = Vec::with_capacity(8 + bytes.len());
    frame.extend_from_slice(&op.to_le_bytes());
    frame.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    frame.extend_from_slice(bytes);
    frame
}

#[cfg(windows)]
type IpcStream = std::fs::File;

#[cfg(unix)]
type IpcStream = std::os::unix::net::UnixStream;

struct IpcClient {
    stream: IpcStream,
}

impl IpcClient {
    fn connect(app_id: &str) -> io::Result<Self> {
        let stream = open_discord_ipc()?;
        let mut client = Self { stream };
        let handshake = json!({
            "v": 1,
            "client_id": app_id,
        })
        .to_string();
        client.send_and_read(OP_HANDSHAKE, &handshake)?;
        Ok(client)
    }

    fn send_and_read(&mut self, op: u32, payload: &str) -> io::Result<()> {
        let frame = encode_ipc_frame(op, payload);
        self.stream.write_all(&frame)?;
        self.stream.flush()?;

        let mut header = [0u8; 8];
        self.stream.read_exact(&mut header)?;
        let resp_op = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
        let len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
        if len > 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Discord IPC frame too large",
            ));
        }
        let mut body = vec![0u8; len];
        self.stream.read_exact(&mut body)?;
        let text = String::from_utf8_lossy(&body);
        debug!(op = resp_op, body = %text, "Discord IPC response");
        if resp_op == OP_CLOSE {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                format!("Discord IPC closed connection: {text}"),
            ));
        }
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&text)
            && val.get("evt").and_then(|v| v.as_str()) == Some("ERROR")
        {
            let msg = val
                .pointer("/data/message")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown Discord IPC error");
            return Err(io::Error::other(format!("Discord IPC error: {msg}")));
        }
        Ok(())
    }
}

#[cfg(windows)]
fn open_discord_ipc() -> io::Result<IpcStream> {
    let mut last_err = io::Error::new(io::ErrorKind::NotFound, "Discord IPC pipe not found");
    for slot in 0..MAX_IPC_SLOTS {
        let path = format!(r"\\.\pipe\discord-ipc-{slot}");
        match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
        {
            Ok(file) => return Ok(file),
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

#[cfg(unix)]
fn open_discord_ipc() -> io::Result<IpcStream> {
    let dirs = [
        std::env::var("XDG_RUNTIME_DIR").ok(),
        std::env::var("TMPDIR").ok(),
        std::env::var("TMP").ok(),
        std::env::var("TEMP").ok(),
        Some("/tmp".to_string()),
    ];
    let mut last_err = io::Error::new(io::ErrorKind::NotFound, "Discord IPC socket not found");
    for base in dirs.into_iter().flatten() {
        let base = base.trim_end_matches('/');
        for slot in 0..MAX_IPC_SLOTS {
            let candidates = [
                format!("{base}/discord-ipc-{slot}"),
                format!("{base}/app/com.discordapp.Discord/discord-ipc-{slot}"),
                format!("{base}/snap.discord/discord-ipc-{slot}"),
            ];
            for path in candidates {
                match std::os::unix::net::UnixStream::connect(&path) {
                    Ok(sock) => {
                        let _ = sock.set_read_timeout(Some(IPC_IO_TIMEOUT));
                        let _ = sock.set_write_timeout(Some(IPC_IO_TIMEOUT));
                        return Ok(sock);
                    }
                    Err(e) => last_err = e,
                }
            }
        }
    }
    Err(last_err)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_ipc_frame_header_and_body() {
        let frame = encode_ipc_frame(OP_HANDSHAKE, r#"{"v":1}"#);
        assert_eq!(&frame[0..4], &0u32.to_le_bytes());
        assert_eq!(&frame[4..8], &7u32.to_le_bytes());
        assert_eq!(&frame[8..], br#"{"v":1}"#);
    }

    #[test]
    fn builds_set_and_clear_activity_payloads() {
        let set = build_set_activity_payload(42, "https://qualterz.github.io/tiwi/#abc", 1000, 1);
        let parsed: serde_json::Value = serde_json::from_str(&set).unwrap();
        assert_eq!(parsed["cmd"], "SET_ACTIVITY");
        assert_eq!(parsed["args"]["pid"], 42);
        assert_eq!(parsed["args"]["activity"]["details"], "Streaming");
        assert_eq!(
            parsed["args"]["activity"]["buttons"][0]["url"],
            "https://qualterz.github.io/tiwi/#abc"
        );

        let clear = build_clear_activity_payload(42, 2);
        let parsed: serde_json::Value = serde_json::from_str(&clear).unwrap();
        assert!(parsed["args"]["activity"].is_null());
    }
}
