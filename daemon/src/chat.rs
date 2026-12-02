use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tracing::{debug, warn};

pub(crate) const CHAT_CHANNEL_LABEL: &str = "chat";
const MAX_MESSAGE_CHARS: usize = 500;
const MAX_CONSECUTIVE_COMBINING: usize = 2;
const MAX_RAW_PACKET_BYTES: usize = 4096;
const MAX_GUEST_NAME_LEN: usize = 15;
const MESSAGE_COOLDOWN: Duration = Duration::from_secs(2);
const MAX_HISTORY: usize = 50;
const ROSTER_BATCH_INTERVAL: Duration = Duration::from_millis(500);

const DISCORD_USER_ME_URL: &str = "https://discord.com/api/v10/users/@me";
const DISCORD_NEG_CACHE_TTL: Duration = Duration::from_secs(60);
const DISCORD_ERR_CACHE_TTL: Duration = Duration::from_secs(10);
const DISCORD_SESSION_MAX: usize = 1024;
const DISCORD_NEG_CACHE_MAX: usize = 256;
const DISCORD_HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_INFLIGHT_DISCORD_TOKENS: usize = 16;
const MAX_WAITERS_PER_TOKEN: usize = 4;

#[derive(Debug)]
pub(crate) enum ChatEvent {
    Open { viewer_id: String },
    Message { viewer_id: String, data: Vec<u8> },
    Closed { viewer_id: String },
    Reset,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
struct ChatMessage {
    id: u64,
    name: String,
    #[serde(rename = "discordId", skip_serializing_if = "Option::is_none")]
    discord_id: Option<String>,
    text: String,
    ts: i64,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum IncomingPacket {
    #[serde(rename = "identify")]
    Identify {
        guest: Option<String>,
        #[serde(rename = "discordToken")]
        discord_token: Option<String>,
    },
    #[serde(rename = "unidentify")]
    Unidentify,
    #[serde(rename = "msg")]
    Message {
        #[serde(default)]
        text: String,
        guest: Option<String>,
        #[serde(rename = "discordToken")]
        discord_token: Option<String>,
    },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type")]
enum OutgoingPacket<'a> {
    #[serde(rename = "history")]
    History { messages: &'a VecDeque<ChatMessage> },
    #[serde(rename = "msg")]
    Message {
        #[serde(flatten)]
        msg: &'a ChatMessage,
    },
    #[serde(rename = "users")]
    Users { users: Vec<&'a str> },
    #[serde(rename = "users_delta")]
    UsersDelta {
        #[serde(skip_serializing_if = "Vec::is_empty")]
        joined: Vec<String>,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        left: Vec<String>,
    },
    #[serde(rename = "error")]
    Error {
        code: &'static str,
        #[serde(rename = "retryAfterMs", skip_serializing_if = "Option::is_none")]
        retry_after_ms: Option<u64>,
    },
}

#[derive(Debug, Clone)]
struct PeerIdentity {
    name: String,
    name_lower: String,
    discord_id: Option<String>,
}

#[derive(Debug, Clone)]
enum DiscordAuthResult {
    Valid { id: String, name: String },
    Invalid(Duration),
}

#[derive(Debug, Deserialize)]
struct DiscordMeResponse {
    id: String,
    username: String,
}

fn is_valid_guest_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_GUEST_NAME_LEN
        && name.bytes().all(|b| b.is_ascii_alphanumeric())
}

fn is_disallowed_invisible(c: char) -> bool {
    matches!(
        c,
        '\u{034F}'
            | '\u{061C}'
            | '\u{115F}'
            | '\u{1160}'
            | '\u{17B4}'
            | '\u{17B5}'
            | '\u{180E}'
            | '\u{200B}'..='\u{200C}'
            | '\u{200E}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{3164}'
            | '\u{FEFF}'
            | '\u{FFA0}'
            | '\u{E0000}'..='\u{E007F}'
    )
}

fn is_combining_mark(c: char) -> bool {
    matches!(
        c,
        '\u{0300}'..='\u{036F}'
            | '\u{1AB0}'..='\u{1AFF}'
            | '\u{1DC0}'..='\u{1DFF}'
            | '\u{20D0}'..='\u{20FF}'
            | '\u{FE20}'..='\u{FE2F}'
    )
}

/// Sanitizes a chat message using Twitch-style single-line rules:
/// - Strips control, bidi-override, tag, and invisible filler characters.
/// - Caps consecutive combining marks to prevent Zalgo overflow.
/// - Collapses all whitespace (including newlines and tabs) to single ASCII spaces and trims.
fn sanitize_message_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut combining_run = 0usize;
    let mut pending_space = false;

    for c in raw.chars() {
        if matches!(c, '\n' | '\r' | '\t') || (c.is_whitespace() && !c.is_control()) {
            combining_run = 0;
            if !out.is_empty() {
                pending_space = true;
            }
            continue;
        }
        if c.is_control() || is_disallowed_invisible(c) {
            continue;
        }
        if is_combining_mark(c) {
            combining_run += 1;
            if combining_run > MAX_CONSECUTIVE_COMBINING {
                continue;
            }
        } else {
            combining_run = 0;
        }
        if pending_space {
            out.push(' ');
            pending_space = false;
        }
        out.push(c);
    }

    if out
        .chars()
        .all(|c| c.is_whitespace() || c == '\u{200D}' || c == '\u{FE0F}')
    {
        return String::new();
    }
    out
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Debug)]
pub(crate) enum ChatOut {
    Broadcast(Arc<str>),
    Send {
        viewer_id: String,
        payload: Arc<str>,
    },
}

enum MessageOutcome {
    Done(Option<ChatOut>),
    NeedsDiscordVerify {
        viewer_id: String,
        token: String,
        raw: Vec<u8>,
    },
}

enum IdentityResolution {
    Resolved(PeerIdentity),
    Error(&'static str),
    NeedsDiscordVerify(String),
}

struct ChatHub {
    next_id: u64,
    history: VecDeque<ChatMessage>,
    peers: HashMap<String, PeerIdentity>,
    broadcast_users: HashMap<String, String>,
    roster_dirty: bool,
    last_msg_at: HashMap<String, Instant>,
    /// Verified Discord tokens kept in memory for the current stream session.
    discord_sessions: HashMap<String, PeerIdentity>,
    /// Short-lived negative cache for rejected or failed Discord token lookups.
    discord_neg_cache: HashMap<String, Instant>,
}

impl ChatHub {
    fn new() -> Self {
        Self {
            next_id: 1,
            history: VecDeque::with_capacity(MAX_HISTORY),
            peers: HashMap::new(),
            broadcast_users: HashMap::new(),
            roster_dirty: false,
            last_msg_at: HashMap::new(),
            discord_sessions: HashMap::new(),
            discord_neg_cache: HashMap::new(),
        }
    }

    fn reset(&mut self) {
        self.history.clear();
        self.peers.clear();
        self.broadcast_users.clear();
        self.roster_dirty = false;
        self.last_msg_at.clear();
        self.discord_sessions.clear();
        self.discord_neg_cache.clear();
    }

    fn has_pending_roster_delta(&self) -> bool {
        self.roster_dirty
    }

    fn on_open(&self, viewer_id: String) -> Vec<ChatOut> {
        let mut out = Vec::new();
        if !self.history.is_empty() {
            let packet = OutgoingPacket::History {
                messages: &self.history,
            };
            if let Ok(json) = serde_json::to_string(&packet) {
                out.push(ChatOut::Send {
                    viewer_id: viewer_id.clone(),
                    payload: json.into(),
                });
            }
        }
        if !self.broadcast_users.is_empty() {
            let mut users: Vec<&str> = self.broadcast_users.values().map(String::as_str).collect();
            users.sort_unstable();
            let packet = OutgoingPacket::Users { users };
            if let Ok(json) = serde_json::to_string(&packet) {
                out.push(ChatOut::Send {
                    viewer_id,
                    payload: json.into(),
                });
            }
        }
        out
    }

    fn on_closed(&mut self, viewer_id: &str) {
        if self.peers.remove(viewer_id).is_some() {
            self.roster_dirty = true;
        }
        self.last_msg_at.remove(viewer_id);
    }

    fn flush_roster_delta(&mut self) -> Option<ChatOut> {
        if !self.roster_dirty {
            return None;
        }
        self.roster_dirty = false;

        let mut current: HashMap<String, String> = HashMap::with_capacity(self.peers.len());
        for ident in self.peers.values() {
            current
                .entry(ident.name_lower.clone())
                .or_insert_with(|| ident.name.clone());
        }

        let mut joined: Vec<String> = Vec::new();
        let mut left: Vec<String> = Vec::new();

        for (lower, name) in &current {
            match self.broadcast_users.get(lower) {
                Some(prev) if prev == name => {}
                _ => joined.push(name.clone()),
            }
        }
        for (lower, prev) in &self.broadcast_users {
            match current.get(lower) {
                Some(name) if name == prev => {}
                _ => left.push(prev.clone()),
            }
        }

        self.broadcast_users = current;

        if joined.is_empty() && left.is_empty() {
            return None;
        }

        joined.sort_unstable();
        left.sort_unstable();

        let packet = OutgoingPacket::UsersDelta { joined, left };
        let payload: Arc<str> = serde_json::to_string(&packet).ok()?.into();
        Some(ChatOut::Broadcast(payload))
    }

    fn error_out(viewer_id: String, code: &'static str, retry_after_ms: Option<u64>) -> ChatOut {
        let packet = OutgoingPacket::Error {
            code,
            retry_after_ms,
        };
        let payload: Arc<str> = serde_json::to_string(&packet)
            .unwrap_or_else(|_| format!("{{\"type\":\"error\",\"code\":\"{code}\"}}"))
            .into();
        ChatOut::Send { viewer_id, payload }
    }

    fn cache_discord_auth(&mut self, token: String, result: DiscordAuthResult, now: Instant) {
        match result {
            DiscordAuthResult::Valid { id, name } => {
                self.discord_neg_cache.remove(&token);
                if self.discord_sessions.len() >= DISCORD_SESSION_MAX
                    && !self.discord_sessions.contains_key(&token)
                {
                    self.discord_sessions.clear();
                }
                self.discord_sessions.insert(
                    token,
                    PeerIdentity {
                        name_lower: name.to_ascii_lowercase(),
                        name,
                        discord_id: Some(id),
                    },
                );
            }
            DiscordAuthResult::Invalid(ttl) => {
                if self.discord_neg_cache.len() >= DISCORD_NEG_CACHE_MAX {
                    self.discord_neg_cache.retain(|_, exp| now < *exp);
                    if self.discord_neg_cache.len() >= DISCORD_NEG_CACHE_MAX {
                        self.discord_neg_cache.clear();
                    }
                }
                self.discord_neg_cache.insert(token, now + ttl);
            }
        }
    }

    fn resolve_identity(
        &mut self,
        viewer_id: &str,
        guest: Option<&str>,
        discord_token: Option<&str>,
        now: Instant,
    ) -> IdentityResolution {
        if let Some(raw_token) = discord_token {
            let token = raw_token.trim();
            if token.is_empty() || token.len() > 256 {
                return IdentityResolution::Error("discord_auth_failed");
            }
            if let Some(identity) = self.discord_sessions.get(token) {
                return IdentityResolution::Resolved(identity.clone());
            }
            if let Some(&expires_at) = self.discord_neg_cache.get(token) {
                if now < expires_at {
                    return IdentityResolution::Error("discord_auth_failed");
                }
                self.discord_neg_cache.remove(token);
            }
            IdentityResolution::NeedsDiscordVerify(token.to_string())
        } else if let Some(guest) = guest {
            if !is_valid_guest_name(guest) {
                return IdentityResolution::Error("invalid_name");
            }
            let lower = guest.to_ascii_lowercase();
            let taken = self
                .peers
                .iter()
                .any(|(vid, ident)| vid != viewer_id && ident.name_lower == lower);
            if taken {
                return IdentityResolution::Error("name_taken");
            }
            IdentityResolution::Resolved(PeerIdentity {
                name: guest.to_string(),
                name_lower: lower,
                discord_id: None,
            })
        } else {
            IdentityResolution::Error("invalid_name")
        }
    }

    fn set_peer_identity(&mut self, viewer_id: String, identity: PeerIdentity) {
        let changed = self
            .peers
            .get(&viewer_id)
            .map(|prev| prev.name != identity.name)
            .unwrap_or(true);
        self.peers.insert(viewer_id, identity);
        if changed {
            self.roster_dirty = true;
        }
    }

    fn handle_message(&mut self, viewer_id: String, raw: &[u8], now: Instant) -> MessageOutcome {
        if raw.len() > MAX_RAW_PACKET_BYTES {
            return MessageOutcome::Done(Some(Self::error_out(
                viewer_id,
                "message_too_long",
                None,
            )));
        }
        let Ok(packet) = serde_json::from_slice::<IncomingPacket>(raw) else {
            return MessageOutcome::Done(None);
        };

        match packet {
            IncomingPacket::Identify {
                guest,
                discord_token,
            } => match self.resolve_identity(
                &viewer_id,
                guest.as_deref(),
                discord_token.as_deref(),
                now,
            ) {
                IdentityResolution::Resolved(identity) => {
                    self.set_peer_identity(viewer_id, identity);
                    MessageOutcome::Done(None)
                }
                IdentityResolution::Error(code) => {
                    MessageOutcome::Done(Some(Self::error_out(viewer_id, code, None)))
                }
                IdentityResolution::NeedsDiscordVerify(token) => {
                    MessageOutcome::NeedsDiscordVerify {
                        viewer_id,
                        token,
                        raw: raw.to_vec(),
                    }
                }
            },
            IncomingPacket::Unidentify => {
                if self.peers.remove(&viewer_id).is_some() {
                    self.roster_dirty = true;
                }
                MessageOutcome::Done(None)
            }
            IncomingPacket::Message {
                text,
                guest,
                discord_token,
            } => {
                let text = sanitize_message_text(&text);
                if text.is_empty() {
                    return MessageOutcome::Done(Some(Self::error_out(
                        viewer_id,
                        "empty_message",
                        None,
                    )));
                }
                if text.chars().count() > MAX_MESSAGE_CHARS {
                    return MessageOutcome::Done(Some(Self::error_out(
                        viewer_id,
                        "message_too_long",
                        None,
                    )));
                }

                if let Some(&last) = self.last_msg_at.get(&viewer_id) {
                    let elapsed = now.saturating_duration_since(last);
                    if elapsed < MESSAGE_COOLDOWN {
                        let remaining = (MESSAGE_COOLDOWN - elapsed).as_millis() as u64;
                        return MessageOutcome::Done(Some(Self::error_out(
                            viewer_id,
                            "rate_limited",
                            Some(remaining.max(1)),
                        )));
                    }
                }

                let identity = match self.resolve_identity(
                    &viewer_id,
                    guest.as_deref(),
                    discord_token.as_deref(),
                    now,
                ) {
                    IdentityResolution::Resolved(id) => id,
                    IdentityResolution::Error(code) => {
                        return MessageOutcome::Done(Some(Self::error_out(viewer_id, code, None)));
                    }
                    IdentityResolution::NeedsDiscordVerify(token) => {
                        return MessageOutcome::NeedsDiscordVerify {
                            viewer_id,
                            token,
                            raw: raw.to_vec(),
                        };
                    }
                };

                self.last_msg_at.insert(viewer_id.clone(), now);
                self.set_peer_identity(viewer_id, identity.clone());

                let msg = ChatMessage {
                    id: self.next_id,
                    name: identity.name,
                    discord_id: identity.discord_id,
                    text,
                    ts: now_epoch_ms(),
                };
                self.next_id += 1;

                let out_pkt = OutgoingPacket::Message { msg: &msg };
                let Some(json) = serde_json::to_string(&out_pkt).ok() else {
                    return MessageOutcome::Done(None);
                };

                if self.history.len() >= MAX_HISTORY {
                    self.history.pop_front();
                }
                self.history.push_back(msg);

                MessageOutcome::Done(Some(ChatOut::Broadcast(json.into())))
            }
        }
    }
}

async fn fetch_discord_user(http: &reqwest::Client, token: &str) -> DiscordAuthResult {
    let resp = match http
        .get(DISCORD_USER_ME_URL)
        .bearer_auth(token)
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            warn!(err = %e, "Discord token verification request failed");
            return DiscordAuthResult::Invalid(DISCORD_ERR_CACHE_TTL);
        }
    };

    if !resp.status().is_success() {
        debug!(status = %resp.status(), "Discord token rejected");
        let ttl = if resp.status().is_client_error() {
            DISCORD_NEG_CACHE_TTL
        } else {
            DISCORD_ERR_CACHE_TTL
        };
        return DiscordAuthResult::Invalid(ttl);
    }

    let me: DiscordMeResponse = match resp.json().await {
        Ok(m) => m,
        Err(e) => {
            warn!(err = %e, "Failed to parse Discord /users/@me response");
            return DiscordAuthResult::Invalid(DISCORD_ERR_CACHE_TTL);
        }
    };

    let username = me.username.trim().to_string();
    if username.is_empty() || me.id.is_empty() {
        return DiscordAuthResult::Invalid(DISCORD_NEG_CACHE_TTL);
    }

    DiscordAuthResult::Valid {
        id: me.id,
        name: username,
    }
}

pub(crate) async fn run_chat_hub<F>(mut rx: mpsc::Receiver<ChatEvent>, mut dispatch: F)
where
    F: FnMut(ChatOut),
{
    let mut hub = ChatHub::new();
    let http = reqwest::Client::builder()
        .timeout(DISCORD_HTTP_TIMEOUT)
        .user_agent("tiwi-chat")
        .build()
        .expect("failed to build HTTP client");
    let (verify_tx, mut verify_rx) = mpsc::channel::<(u64, String, DiscordAuthResult)>(32);
    let mut in_flight: HashMap<String, Vec<(u64, String, Vec<u8>)>> = HashMap::new();
    let mut in_flight_viewers: HashSet<String> = HashSet::new();
    let mut open_viewers: HashSet<String> = HashSet::new();
    let mut generation: u64 = 0;

    let flush_sleep = tokio::time::sleep(ROSTER_BATCH_INTERVAL);
    tokio::pin!(flush_sleep);
    let mut flush_armed = false;

    loop {
        tokio::select! {
            ev = rx.recv() => {
                let Some(ev) = ev else { break };
                match ev {
                    ChatEvent::Open { viewer_id } => {
                        open_viewers.insert(viewer_id.clone());
                        for msg in hub.on_open(viewer_id) {
                            dispatch(msg);
                        }
                    }
                    ChatEvent::Message { viewer_id, data } => {
                        match hub.handle_message(viewer_id, &data, Instant::now()) {
                            MessageOutcome::Done(Some(msg)) => dispatch(msg),
                            MessageOutcome::Done(None) => {}
                            MessageOutcome::NeedsDiscordVerify { viewer_id, token, raw } => {
                                if let Some(waiters) = in_flight.get_mut(&token) {
                                    if waiters.len() < MAX_WAITERS_PER_TOKEN {
                                        waiters.push((generation, viewer_id, raw));
                                    }
                                } else if in_flight.len() >= MAX_INFLIGHT_DISCORD_TOKENS
                                    || in_flight_viewers.contains(&viewer_id)
                                {
                                    dispatch(ChatHub::error_out(viewer_id, "rate_limited", Some(1000)));
                                } else {
                                    in_flight_viewers.insert(viewer_id.clone());
                                    in_flight.insert(token.clone(), vec![(generation, viewer_id, raw)]);
                                    let http = http.clone();
                                    let tx = verify_tx.clone();
                                    let req_gen = generation;
                                    tokio::spawn(async move {
                                        let result = fetch_discord_user(&http, &token).await;
                                        let _ = tx.send((req_gen, token, result)).await;
                                    });
                                }
                            }
                        }
                    }
                    ChatEvent::Closed { viewer_id } => {
                        open_viewers.remove(&viewer_id);
                        hub.on_closed(&viewer_id);
                    }
                    ChatEvent::Reset => {
                        generation = generation.wrapping_add(1);
                        open_viewers.clear();
                        hub.reset();
                        flush_armed = false;
                    }
                }
                if hub.has_pending_roster_delta() && !flush_armed {
                    flush_sleep.as_mut().reset(tokio::time::Instant::now() + ROSTER_BATCH_INTERVAL);
                    flush_armed = true;
                }
            }
            Some((req_gen, token, result)) = verify_rx.recv() => {
                if req_gen == generation {
                    hub.cache_discord_auth(token.clone(), result, Instant::now());
                }
                if let Some(waiters) = in_flight.remove(&token) {
                    if let Some((_, first_viewer, _)) = waiters.first() {
                        in_flight_viewers.remove(first_viewer);
                    }
                    for (waiter_gen, viewer_id, raw) in waiters {
                        if waiter_gen != generation || !open_viewers.contains(&viewer_id) {
                            continue;
                        }
                        if let MessageOutcome::Done(Some(msg)) =
                            hub.handle_message(viewer_id, &raw, Instant::now())
                        {
                            dispatch(msg);
                        }
                    }
                }
                if hub.has_pending_roster_delta() && !flush_armed {
                    flush_sleep.as_mut().reset(tokio::time::Instant::now() + ROSTER_BATCH_INTERVAL);
                    flush_armed = true;
                }
            }
            _ = &mut flush_sleep, if flush_armed => {
                flush_armed = false;
                if let Some(msg) = hub.flush_roster_delta() {
                    dispatch(msg);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn handle_done(
        hub: &mut ChatHub,
        viewer_id: &str,
        raw: &[u8],
        now: Instant,
    ) -> Option<ChatOut> {
        match hub.handle_message(viewer_id.into(), raw, now) {
            MessageOutcome::Done(out) => out,
            MessageOutcome::NeedsDiscordVerify { .. } => panic!("unexpected discord verify"),
        }
    }

    #[test]
    fn validates_guest_names() {
        assert!(is_valid_guest_name("a"));
        assert!(is_valid_guest_name("Alice123"));
        assert!(is_valid_guest_name("123456789012345"));
        assert!(!is_valid_guest_name(""));
        assert!(!is_valid_guest_name("1234567890123456"));
        assert!(!is_valid_guest_name("bad_name"));
        assert!(!is_valid_guest_name("bad name"));
        assert!(!is_valid_guest_name("имя"));
    }

    #[test]
    fn guest_message_collision_and_cooldown() {
        let mut hub = ChatHub::new();
        let t0 = Instant::now();

        let out = handle_done(
            &mut hub,
            "v1",
            br#"{"type":"msg","text":"  hello\nworld ","guest":"Alice"}"#,
            t0,
        )
        .unwrap();
        let ChatOut::Broadcast(json) = out else {
            panic!("expected broadcast");
        };
        assert!(json.contains("\"type\":\"msg\""));
        assert!(json.contains("\"name\":\"Alice\""));
        assert!(json.contains("\"text\":\"hello world\""));

        // Cooldown blocks immediate second message from v1
        let out = handle_done(
            &mut hub,
            "v1",
            br#"{"type":"msg","text":"spam","guest":"Alice"}"#,
            t0 + Duration::from_millis(500),
        )
        .unwrap();
        let ChatOut::Send { payload, .. } = out else {
            panic!("expected error");
        };
        assert!(payload.contains("\"code\":\"rate_limited\""));

        // Case-insensitive collision blocks v2 from claiming "alice"
        let out = handle_done(
            &mut hub,
            "v2",
            br#"{"type":"msg","text":"hi","guest":"alice"}"#,
            t0 + Duration::from_millis(500),
        )
        .unwrap();
        let ChatOut::Send { payload, .. } = out else {
            panic!("expected error");
        };
        assert!(payload.contains("\"code\":\"name_taken\""));

        // After v1 disconnects, v2 can use "alice"
        hub.on_closed("v1");
        let out = handle_done(
            &mut hub,
            "v2",
            br#"{"type":"msg","text":"hi","guest":"alice"}"#,
            t0 + Duration::from_secs(3),
        )
        .unwrap();
        assert!(matches!(out, ChatOut::Broadcast(_)));

        // History is returned on open
        let open_msgs = hub.on_open("v3".into());
        assert!(!open_msgs.is_empty());
        let ChatOut::Send { payload, .. } = &open_msgs[0] else {
            panic!("expected history send");
        };
        assert!(payload.contains("\"type\":\"history\""));
        assert!(payload.contains("hello world"));
    }

    #[test]
    fn batches_user_join_and_leave_deltas() {
        let mut hub = ChatHub::new();
        let t0 = Instant::now();

        // Two viewers identify before sending any messages
        assert!(
            handle_done(
                &mut hub,
                "v1",
                br#"{"type":"identify","guest":"Alice"}"#,
                t0
            )
            .is_none()
        );
        assert!(handle_done(&mut hub, "v2", br#"{"type":"identify","guest":"Bob"}"#, t0).is_none());

        // Single batched delta contains both joins
        let ChatOut::Broadcast(delta) = hub.flush_roster_delta().unwrap() else {
            panic!("expected users_delta broadcast");
        };
        assert!(delta.contains("\"type\":\"users_delta\""));
        assert!(delta.contains("\"joined\":[\"Alice\",\"Bob\"]"));
        assert!(!delta.contains("\"left\""));

        // New viewer opening channel receives current users snapshot
        let open_msgs = hub.on_open("v3".into());
        assert_eq!(open_msgs.len(), 1);
        let ChatOut::Send { payload, .. } = &open_msgs[0] else {
            panic!("expected users send");
        };
        assert!(payload.contains("\"type\":\"users\""));
        assert!(payload.contains("[\"Alice\",\"Bob\"]"));

        // v1 leaves, v3 joins in same batch window
        hub.on_closed("v1");
        assert!(
            handle_done(&mut hub, "v3", br#"{"type":"identify","guest":"Cara"}"#, t0).is_none()
        );
        let ChatOut::Broadcast(delta) = hub.flush_roster_delta().unwrap() else {
            panic!("expected users_delta broadcast");
        };
        assert!(delta.contains("\"joined\":[\"Cara\"]"));
        assert!(delta.contains("\"left\":[\"Alice\"]"));

        // Unidentify removes user on next flush
        assert!(handle_done(&mut hub, "v2", br#"{"type":"unidentify"}"#, t0).is_none());
        let ChatOut::Broadcast(delta) = hub.flush_roster_delta().unwrap() else {
            panic!("expected users_delta broadcast");
        };
        assert!(delta.contains("\"left\":[\"Bob\"]"));
        assert!(!delta.contains("\"joined\""));
    }

    #[test]
    fn negative_cache_blocks_repeat_discord_auth_lookup() {
        let mut hub = ChatHub::new();
        let t0 = Instant::now();
        let raw = br#"{"type":"identify","discordToken":"bad-token"}"#;

        assert!(matches!(
            hub.handle_message("v1".into(), raw, t0),
            MessageOutcome::NeedsDiscordVerify { ref token, .. } if token == "bad-token"
        ));

        hub.cache_discord_auth(
            "bad-token".into(),
            DiscordAuthResult::Invalid(DISCORD_NEG_CACHE_TTL),
            t0,
        );

        let out = handle_done(&mut hub, "v1", raw, t0 + Duration::from_secs(5)).unwrap();
        let ChatOut::Send { payload, .. } = out else {
            panic!("expected error");
        };
        assert!(payload.contains("\"code\":\"discord_auth_failed\""));
    }

    #[test]
    fn discord_session_persists_until_stream_reset() {
        let mut hub = ChatHub::new();
        let t0 = Instant::now();
        let dev1_msg = br#"{"type":"msg","text":"from dev1","discordToken":"tok-1"}"#;
        let dev2_msg = br#"{"type":"msg","text":"from dev2","discordToken":"tok-2"}"#;

        hub.cache_discord_auth(
            "tok-1".into(),
            DiscordAuthResult::Valid {
                id: "123".into(),
                name: "Alice".into(),
            },
            t0,
        );
        hub.cache_discord_auth(
            "tok-2".into(),
            DiscordAuthResult::Valid {
                id: "123".into(),
                name: "Alice".into(),
            },
            t0,
        );

        // Both devices stay valid for hours without re-verifying against Discord
        let hours_later = t0 + Duration::from_secs(4 * 60 * 60);
        let out1 = handle_done(&mut hub, "v1", dev1_msg, hours_later).unwrap();
        let out2 = handle_done(&mut hub, "v2", dev2_msg, hours_later).unwrap();
        assert!(matches!(out1, ChatOut::Broadcast(ref s) if s.contains("\"discordId\":\"123\"")));
        assert!(matches!(out2, ChatOut::Broadcast(ref s) if s.contains("\"discordId\":\"123\"")));

        // Starting a new stream session clears validated Discord sessions
        hub.reset();
        assert!(matches!(
            hub.handle_message("v1".into(), dev1_msg, hours_later),
            MessageOutcome::NeedsDiscordVerify { ref token, .. } if token == "tok-1"
        ));
    }

    #[test]
    fn sanitizes_twitch_style_message() {
        assert_eq!(
            sanitize_message_text("  hello   world \r\n\r\n\r\n  line\t2  \n\n"),
            "hello world line 2"
        );
        // Invisible filler / bidi spam collapses to empty
        assert_eq!(sanitize_message_text("\u{200B}\u{3164}\u{202E}   "), "");
        // Zalgo combining marks capped at 2
        assert_eq!(
            sanitize_message_text("a\u{0300}\u{0301}\u{0302}\u{0303}b"),
            "a\u{0300}\u{0301}b"
        );
    }

    #[test]
    fn enforces_500_char_limit() {
        let mut hub = ChatHub::new();
        let long_text = "a".repeat(501);
        let raw = format!(r#"{{"type":"msg","text":"{long_text}","guest":"Bob"}}"#);
        let out = handle_done(&mut hub, "v1", raw.as_bytes(), Instant::now()).unwrap();
        let ChatOut::Send { payload, .. } = out else {
            panic!("expected error");
        };
        assert!(payload.contains("\"code\":\"message_too_long\""));
    }
}
