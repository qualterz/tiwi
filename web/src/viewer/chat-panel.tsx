// @ts-expect-error @carbon/icons ships untyped ESM files
import sendFilledIcon from "@carbon/icons/es/send--filled/16.js";
import {
  createEffect,
  createMemo,
  createSignal,
  For,
  onCleanup,
  onMount,
  Show,
} from "solid-js";
import { CarbonIcon } from "../carbon-icon.tsx";
import type { ChatErrorCode, ChatMessage } from "./viewer.ts";

/**
 * Public Discord Application ID (client_id from Discord Developer Portal).
 */
const DISCORD_CLIENT_ID: string =
  (import.meta.env.VITE_DISCORD_CLIENT_ID as string | undefined) ??
  "1577651379533779065";

const IDENTITY_STORAGE_KEY = "tiwi:chat-identity";
const MAX_MESSAGE_CHARS = 500;
const MAX_MESSAGE_LINES = 5;
const MAX_CONSECUTIVE_COMBINING = 2;
const MAX_GUEST_NAME_LEN = 15;
const COOLDOWN_MS = 2000;
const GUEST_NAME_RE = new RegExp(`^[a-zA-Z0-9]{1,${MAX_GUEST_NAME_LEN}}$`);
const TEXT_ENCODER = new TextEncoder();
const HAS_FINE_POINTER = window.matchMedia(
  "(hover: hover) and (pointer: fine)",
).matches;

// Mirrors daemon/src/chat.rs::sanitize_message_text (Twitch-style formatting + multiline).
const DISALLOWED_INVISIBLE_RE =
  /[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F-\u009F\u034F\u061C\u115F\u1160\u17B4\u17B5\u180E\u200B\u200C\u200E\u200F\u202A-\u202E\u2060-\u206F\u3164\uFEFF\uFFA0]|\uDB40[\uDC00-\uDC7F]/g;
const COMBINING_MARK_RE =
  /[\u0300-\u036F\u1AB0-\u1AFF\u1DC0-\u1DFF\u20D0-\u20FF\uFE20-\uFE2F]/;
const HORIZONTAL_SPACE_RE = /[^\S\n]+/g;

function sanitizeMessageText(raw: string): string {
  const normalized = raw
    .replace(/\r\n?/g, "\n")
    .replace(DISALLOWED_INVISIBLE_RE, "");

  let cleaned = "";
  let combiningRun = 0;
  for (const ch of normalized) {
    if (ch === "\n") {
      combiningRun = 0;
      cleaned += "\n";
      continue;
    }
    if (COMBINING_MARK_RE.test(ch)) {
      combiningRun += 1;
      if (combiningRun > MAX_CONSECUTIVE_COMBINING) continue;
    } else {
      combiningRun = 0;
    }
    cleaned += ch;
  }

  const lines: string[] = [];
  let prevEmpty = false;
  for (const rawLine of cleaned.split("\n")) {
    const line = rawLine.replace(HORIZONTAL_SPACE_RE, " ").trim();
    if (!line) {
      if (lines.length > 0 && !prevEmpty) {
        lines.push("");
        prevEmpty = true;
      }
    } else {
      lines.push(line);
      prevEmpty = false;
    }
  }
  while (lines.length > 0 && lines[lines.length - 1] === "") {
    lines.pop();
  }

  const joined = lines.join("\n");
  if (/^[\s\u200D\uFE0F]*$/.test(joined)) return "";
  return joined;
}

// High-visibility toxic neon nickname palette for bg-zinc-950 (#09090b).
const NAME_PALETTE = [
  "#a3ff00", // Acid Lime
  "#00f0ff", // Electric Cyan
  "#ff00a8", // Hot Magenta
  "#ffee00", // Volt Yellow
  "#b74dff", // Hyper Violet
  "#00ff88", // Toxic Mint
  "#ff6b00", // Laser Orange
  "#4da6ff", // Neon Sky
] as const;

function usernameColor(name: string): string {
  const bytes = TEXT_ENCODER.encode(name);
  let hash = 2166136261;
  for (const b of bytes) {
    hash ^= b;
    hash = Math.imul(hash, 16777619);
  }
  return NAME_PALETTE[(hash >>> 0) % NAME_PALETTE.length] ?? NAME_PALETTE[0];
}

type MessageSegment = {
  text: string;
  mention: boolean;
  self: boolean;
};

const MENTION_TOKEN_RE = /@([a-zA-Z0-9._]{1,32})(?![a-zA-Z0-9._])/g;
const MENTION_PREFIX_CHAR_RE = /[a-zA-Z0-9._]/;

function parseMessageSegments(
  text: string,
  selfNameLower: string | null,
): MessageSegment[] {
  const segments: MessageSegment[] = [];
  let lastIndex = 0;

  MENTION_TOKEN_RE.lastIndex = 0;
  let match: RegExpExecArray | null;
  while ((match = MENTION_TOKEN_RE.exec(text)) !== null) {
    const start = match.index;
    if (start > 0 && MENTION_PREFIX_CHAR_RE.test(text[start - 1]!)) {
      continue;
    }
    if (start > lastIndex) {
      segments.push({
        text: text.slice(lastIndex, start),
        mention: false,
        self: false,
      });
    }
    const token = match[0];
    const targetLower = match[1]!.toLowerCase();
    const isSelf = selfNameLower !== null && targetLower === selfNameLower;
    segments.push({ text: token, mention: true, self: isSelf });
    lastIndex = start + token.length;
  }

  if (lastIndex < text.length) {
    segments.push({
      text: text.slice(lastIndex),
      mention: false,
      self: false,
    });
  }

  return segments;
}

type MentionQuery = {
  start: number;
  end: number;
  query: string;
};

function findMentionQuery(text: string, cursor: number): MentionQuery | null {
  const before = text.slice(0, cursor);
  const match = /(?:^|\s)@([a-zA-Z0-9._]{0,32})$/.exec(before);
  if (!match) return null;
  const query = match[1]!;
  const start = cursor - query.length - 1;
  return { start, end: cursor, query };
}

type ChatIdentity =
  | { kind: "guest"; name: string }
  | {
      kind: "discord";
      token: string;
      id: string;
      name: string;
      expiresAt: number;
    };

function loadIdentity(): ChatIdentity | null {
  try {
    const raw = localStorage.getItem(IDENTITY_STORAGE_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<ChatIdentity>;
    if (
      parsed.kind === "guest" &&
      typeof parsed.name === "string" &&
      GUEST_NAME_RE.test(parsed.name)
    ) {
      return { kind: "guest", name: parsed.name };
    }
    if (
      parsed.kind === "discord" &&
      typeof parsed.token === "string" &&
      typeof parsed.id === "string" &&
      typeof parsed.name === "string" &&
      typeof parsed.expiresAt === "number" &&
      Date.now() < parsed.expiresAt
    ) {
      return {
        kind: "discord",
        token: parsed.token,
        id: parsed.id,
        name: parsed.name,
        expiresAt: parsed.expiresAt,
      };
    }
  } catch {}
  return null;
}

function saveIdentity(identity: ChatIdentity | null) {
  try {
    if (!identity) {
      localStorage.removeItem(IDENTITY_STORAGE_KEY);
    } else {
      localStorage.setItem(IDENTITY_STORAGE_KEY, JSON.stringify(identity));
    }
  } catch {}
}

function DiscordGlyph(props: { class?: string }) {
  return (
    <svg
      viewBox="0 0 24 24"
      fill="currentColor"
      aria-hidden="true"
      class={props.class ?? "h-3.5 w-3.5"}
    >
      <path d="M20.317 4.37a19.791 19.791 0 0 0-4.885-1.515.074.074 0 0 0-.079.037c-.21.375-.444.864-.608 1.25a18.27 18.27 0 0 0-5.487 0 12.64 12.64 0 0 0-.617-1.25.077.077 0 0 0-.079-.037A19.736 19.736 0 0 0 3.677 4.37a.07.07 0 0 0-.032.027C.533 9.046-.32 13.58.099 18.057a.082.082 0 0 0 .031.057 19.9 19.9 0 0 0 5.993 3.03.078.078 0 0 0 .084-.028c.462-.63.874-1.295 1.226-1.994a.076.076 0 0 0-.041-.106 13.107 13.107 0 0 1-1.872-.892.077.077 0 0 1-.008-.128 10.2 10.2 0 0 0 .372-.292.074.074 0 0 1 .077-.01c3.928 1.793 8.18 1.793 12.062 0a.074.074 0 0 1 .078.01c.12.098.246.198.373.292a.077.077 0 0 1-.006.127 12.299 12.299 0 0 1-1.873.892.077.077 0 0 0-.041.107c.36.698.772 1.362 1.225 1.993a.076.076 0 0 0 .084.028 19.839 19.839 0 0 0 6.002-3.03.077.077 0 0 0 .032-.054c.5-5.177-.838-9.674-3.549-13.66a.061.061 0 0 0-.031-.028zM8.02 15.33c-1.183 0-2.157-1.085-2.157-2.419 0-1.333.956-2.419 2.157-2.419 1.21 0 2.176 1.096 2.157 2.42 0 1.333-.956 2.418-2.157 2.418zm7.975 0c-1.183 0-2.157-1.085-2.157-2.419 0-1.333.955-2.419 2.157-2.419 1.21 0 2.176 1.096 2.157 2.42 0 1.333-.946 2.418-2.157 2.418z" />
    </svg>
  );
}

function formatError(code: ChatErrorCode, retryAfterMs?: number): string {
  switch (code) {
    case "invalid_name":
      return "Username must be 1–15 letters or digits (a-z, A-Z, 0-9).";
    case "name_taken":
      return "That username is already in use in this chat.";
    case "rate_limited": {
      const sec = Math.max(1, Math.ceil((retryAfterMs ?? COOLDOWN_MS) / 1000));
      return `Slow down — wait ${sec}s before sending again.`;
    }
    case "message_too_long":
      return `Message exceeds ${MAX_MESSAGE_CHARS} characters.`;
    case "too_many_lines":
      return `Message cannot exceed ${MAX_MESSAGE_LINES} lines.`;
    case "empty_message":
      return "Message cannot be empty.";
    case "discord_auth_failed":
      return "Discord session expired or invalid. Please sign in again.";
  }
}

export type ChatPanelProps = {
  connected: boolean;
  messages: ChatMessage[];
  users: string[];
  lastError: { code: ChatErrorCode; retryAfterMs?: number; seq: number } | null;
  onSend: (payload: {
    text: string;
    guest?: string;
    discordToken?: string;
  }) => boolean;
  onIdentify: (
    payload: { guest?: string; discordToken?: string } | null,
  ) => boolean;
};

export function ChatPanel(props: ChatPanelProps) {
  const [identity, setIdentity] = createSignal<ChatIdentity | null>(
    loadIdentity(),
  );
  const [draft, setDraft] = createSignal("");
  const [errorText, setErrorText] = createSignal<string | null>(null);
  const [cooldownLeft, setCooldownLeft] = createSignal(0);
  const [mentionQuery, setMentionQuery] = createSignal<MentionQuery | null>(
    null,
  );
  const [mentionIndex, setMentionIndex] = createSignal(0);

  // Auth dialog state
  const [guestInput, setGuestInput] = createSignal("");
  const [dialogError, setDialogError] = createSignal<string | null>(null);
  const [discordBusy, setDiscordBusy] = createSignal(false);

  let listRef!: HTMLDivElement;
  let dialogRef!: HTMLDialogElement;
  let inputRef: HTMLTextAreaElement | undefined;
  let mirrorRef: HTMLDivElement | undefined;
  let stickToBottom = true;
  let wasIdentified = false;
  let cooldownUntil = 0;
  let cooldownTimer: ReturnType<typeof setInterval> | undefined;
  let errorTimer: ReturnType<typeof setTimeout> | undefined;
  let cancelDiscordAuth: (() => void) | undefined;

  const selfNameLower = createMemo(
    () => identity()?.name.toLowerCase() ?? null,
  );

  // Active signed-in viewers (from daemon roster) plus recent message authors.
  const knownUsers = createMemo(() => {
    const selfLower = selfNameLower();
    const seen = new Map<string, string>();
    for (const u of props.users) {
      const lower = u.toLowerCase();
      if (lower !== selfLower && !seen.has(lower)) seen.set(lower, u);
    }
    for (let i = props.messages.length - 1; i >= 0; i--) {
      const name = props.messages[i]!.name;
      const lower = name.toLowerCase();
      if (lower !== selfLower && !seen.has(lower)) seen.set(lower, name);
    }
    return Array.from(seen.values());
  });

  const mentionSuggestions = createMemo(() => {
    const active = mentionQuery();
    if (!active) return [];
    const q = active.query.toLowerCase();
    const matches: string[] = [];
    for (const name of knownUsers()) {
      if (!q || name.toLowerCase().startsWith(q)) {
        matches.push(name);
      }
    }
    return matches;
  });

  const activeMention = createMemo(() => {
    const active = mentionQuery();
    const list = mentionSuggestions();
    if (!active || list.length === 0) return null;
    const idx = mentionIndex() < list.length ? mentionIndex() : 0;
    const target = list[idx]!;
    if (target.length <= active.query.length) return null;
    return { target, suffix: target.slice(active.query.length) };
  });

  createEffect(() => {
    if (!props.connected) {
      wasIdentified = false;
      return;
    }
    const id = identity();
    if (id) {
      props.onIdentify(
        id.kind === "discord" ? { discordToken: id.token } : { guest: id.name },
      );
      wasIdentified = true;
    } else if (wasIdentified) {
      props.onIdentify(null);
      wasIdentified = false;
    }
  });

  const showTransientError = (msg: string) => {
    setErrorText(msg);
    clearTimeout(errorTimer);
    errorTimer = setTimeout(() => setErrorText(null), 4000);
  };

  const startCooldown = (ms: number) => {
    const until = Date.now() + ms;
    cooldownUntil = until;
    setCooldownLeft(Math.ceil(ms / 1000));
    clearInterval(cooldownTimer);
    cooldownTimer = setInterval(() => {
      const rem = until - Date.now();
      if (rem <= 0) {
        clearInterval(cooldownTimer);
        setCooldownLeft(0);
        cooldownUntil = 0;
      } else {
        setCooldownLeft(Math.ceil(rem / 1000));
      }
    }, 200);
  };

  createEffect(() => {
    const err = props.lastError;
    if (!err) return;
    showTransientError(formatError(err.code, err.retryAfterMs));
    if (err.code === "rate_limited") {
      startCooldown(err.retryAfterMs ?? COOLDOWN_MS);
    } else if (err.code === "discord_auth_failed") {
      setIdentity(null);
      saveIdentity(null);
    }
  });

  createEffect(() => {
    // Track message list length to auto-scroll when pinned to bottom.
    props.messages.length;
    if (stickToBottom && listRef) {
      queueMicrotask(() => {
        if (listRef) listRef.scrollTop = listRef.scrollHeight;
      });
    }
  });

  const onListScroll = () => {
    if (!listRef) return;
    const distance =
      listRef.scrollHeight - listRef.scrollTop - listRef.clientHeight;
    stickToBottom = distance < 32;
  };

  const openAuthDialog = () => {
    const cur = identity();
    setGuestInput(cur?.kind === "guest" ? cur.name : "");
    setDialogError(null);
    setDiscordBusy(false);
    if (!dialogRef.open) {
      dialogRef.showModal();
    }
  };

  const closeAuthDialog = () => {
    if (dialogRef.open) {
      dialogRef.close();
    }
  };

  const submitGuest = (e: SubmitEvent) => {
    e.preventDefault();
    const name = guestInput().trim();
    if (!GUEST_NAME_RE.test(name)) {
      setDialogError("Use 1–15 characters: a-z, A-Z, 0-9 only.");
      return;
    }
    const prev = identity();
    if (prev?.kind === "guest" && prev.name === name) {
      closeAuthDialog();
      return;
    }
    if (prev && wasIdentified && props.connected) {
      props.onIdentify(null);
      wasIdentified = false;
    }
    const next: ChatIdentity = { kind: "guest", name };
    setIdentity(next);
    saveIdentity(next);
    setErrorText(null);
    closeAuthDialog();
  };

  const startDiscordLogin = () => {
    if (!DISCORD_CLIENT_ID) {
      setDialogError(
        "Discord login is not configured yet (missing Application ID).",
      );
      return;
    }
    if (identity()) {
      setIdentity(null);
      saveIdentity(null);
    }
    setDialogError(null);
    setDiscordBusy(true);

    const redirectUri = new URL("./", window.location.href).href;
    const authUrl = new URL("https://discord.com/oauth2/authorize");
    authUrl.searchParams.set("client_id", DISCORD_CLIENT_ID);
    authUrl.searchParams.set("response_type", "token");
    authUrl.searchParams.set("scope", "identify");
    authUrl.searchParams.set("redirect_uri", redirectUri);

    const width = 500;
    const height = 720;
    const left = Math.round(window.screenX + (window.outerWidth - width) / 2);
    const top = Math.round(window.screenY + (window.outerHeight - height) / 2);
    const popup = window.open(
      authUrl.toString(),
      "tiwi-discord-auth",
      `popup=yes,width=${width},height=${height},left=${left},top=${top}`,
    );

    if (!popup) {
      setDiscordBusy(false);
      setDialogError("Popup was blocked. Please allow popups and try again.");
      return;
    }

    cancelDiscordAuth?.();
    let settled = false;
    const cleanup = () => {
      window.removeEventListener("message", onMessage);
      clearInterval(closedPoll);
      if (cancelDiscordAuth === cleanup) cancelDiscordAuth = undefined;
    };
    cancelDiscordAuth = cleanup;

    const closedPoll = setInterval(() => {
      if (popup.closed && !settled) {
        settled = true;
        cleanup();
        setDiscordBusy(false);
      }
    }, 300);

    const onMessage = async (ev: MessageEvent) => {
      if (ev.origin !== window.location.origin) return;
      const data = ev.data as {
        type?: string;
        accessToken?: string | null;
        expiresIn?: number;
        error?: string | null;
      };
      if (!data || data.type !== "tiwi:discord-auth") return;
      settled = true;
      cleanup();

      if (data.error || !data.accessToken) {
        setDiscordBusy(false);
        setDialogError(data.error || "Discord sign-in was cancelled.");
        return;
      }

      try {
        const resp = await fetch("https://discord.com/api/v10/users/@me", {
          headers: { Authorization: `Bearer ${data.accessToken}` },
        });
        if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
        const me = (await resp.json()) as {
          id?: string;
          username?: string;
        };
        const username = me.username?.trim() || "";
        if (!me.id || !username) {
          throw new Error("Incomplete Discord profile");
        }
        const expiresMs =
          (data.expiresIn && data.expiresIn > 0 ? data.expiresIn : 3600) * 1000;
        const next: ChatIdentity = {
          kind: "discord",
          token: data.accessToken,
          id: me.id,
          name: username,
          expiresAt: Date.now() + expiresMs - 30_000,
        };
        setIdentity(next);
        saveIdentity(next);
        setDiscordBusy(false);
        setErrorText(null);
        closeAuthDialog();
      } catch {
        setDiscordBusy(false);
        setDialogError("Could not fetch your Discord profile. Try again.");
      }
    };

    window.addEventListener("message", onMessage);
  };

  const signOut = () => {
    setIdentity(null);
    saveIdentity(null);
    closeAuthDialog();
  };

  const syncInputHeight = (el: HTMLTextAreaElement | undefined) => {
    if (!el) return;
    el.style.height = "auto";
    el.style.height = `${el.scrollHeight}px`;
    if (mirrorRef) mirrorRef.scrollTop = el.scrollTop;
  };

  const updateMentionFromInput = (el: HTMLTextAreaElement | undefined) => {
    if (!el) {
      setMentionQuery(null);
      setMentionIndex(0);
      return;
    }
    if (
      el.selectionStart !== el.selectionEnd ||
      el.selectionStart !== el.value.length
    ) {
      setMentionQuery(null);
      setMentionIndex(0);
      return;
    }
    setMentionQuery(findMentionQuery(el.value, el.value.length));
    setMentionIndex(0);
  };

  const focusInputAt = (cursor: number) => {
    queueMicrotask(() => {
      if (!inputRef) return;
      inputRef.focus();
      inputRef.setSelectionRange(cursor, cursor);
      syncInputHeight(inputRef);
    });
  };

  const applyMention = (username: string) => {
    const active = mentionQuery();
    if (!active) return;
    const current = draft();
    const insert = `@${username} `;
    const next =
      current.slice(0, active.start) + insert + current.slice(active.end);
    if (next.length > MAX_MESSAGE_CHARS) return;
    setDraft(next);
    setMentionQuery(null);
    setMentionIndex(0);
    focusInputAt(active.start + insert.length);
  };

  const mentionAuthor = (username: string) => {
    if (!identity() || !props.connected) return;
    const current = draft();
    const needsSpace = current.length > 0 && !/\s$/.test(current);
    const addition = `${needsSpace ? " " : ""}@${username} `;
    if (current.length + addition.length > MAX_MESSAGE_CHARS) return;
    const next = current + addition;
    setDraft(next);
    setMentionQuery(null);
    focusInputAt(next.length);
  };

  const submitMessage = (e?: SubmitEvent) => {
    e?.preventDefault();
    const id = identity();
    if (!id) {
      openAuthDialog();
      return;
    }
    if (!props.connected) {
      showTransientError("Chat connects once the stream is live.");
      return;
    }
    if (Date.now() < cooldownUntil) {
      return;
    }
    const text = sanitizeMessageText(draft());
    if (!text) return;
    if (text.split("\n").length > MAX_MESSAGE_LINES) {
      showTransientError(formatError("too_many_lines"));
      return;
    }
    if ([...text].length > MAX_MESSAGE_CHARS) {
      showTransientError(formatError("message_too_long"));
      return;
    }
    const ok = props.onSend(
      id.kind === "discord"
        ? { text, discordToken: id.token }
        : { text, guest: id.name },
    );
    if (ok) {
      setDraft("");
      if (inputRef) inputRef.style.height = "";
      setErrorText(null);
      startCooldown(COOLDOWN_MS);
    } else {
      showTransientError("Chat is not connected.");
    }
  };

  onMount(() => {
    const onClose = () => {
      cancelDiscordAuth?.();
      setDiscordBusy(false);
    };
    dialogRef.addEventListener("close", onClose);

    // Fallback for browsers without native <dialog closedby="any"> light dismiss (e.g. Safari).

    let cleanupOutside: (() => void) | undefined;
    if (!("closedBy" in HTMLDialogElement.prototype)) {
      const outside = (e: PointerEvent) => {
        const r = dialogRef.getBoundingClientRect();
        return (
          e.clientX < r.left ||
          e.clientX > r.right ||
          e.clientY < r.top ||
          e.clientY > r.bottom
        );
      };
      let pressedOutside = false;
      const onDown = (e: PointerEvent) => {
        pressedOutside = outside(e);
      };
      const onUp = (e: PointerEvent) => {
        if (pressedOutside && outside(e)) dialogRef.close();
      };
      dialogRef.addEventListener("pointerdown", onDown);
      dialogRef.addEventListener("pointerup", onUp);
      cleanupOutside = () => {
        dialogRef.removeEventListener("pointerdown", onDown);
        dialogRef.removeEventListener("pointerup", onUp);
      };
    }

    const ro = new ResizeObserver(() => {
      if (stickToBottom && listRef) {
        listRef.scrollTop = listRef.scrollHeight;
      }
    });
    ro.observe(listRef);

    onCleanup(() => {
      clearInterval(cooldownTimer);
      clearTimeout(errorTimer);
      cancelDiscordAuth?.();
      ro.disconnect();
      dialogRef.removeEventListener("close", onClose);
      cleanupOutside?.();
    });
  });

  return (
    <div class="relative flex min-h-0 w-full flex-1 border-t border-white/15 bg-zinc-950 lg:w-[var(--chat-width)] lg:flex-none lg:border-t-0 lg:border-l">
      <aside
        aria-label="Stream chat"
        class="flex h-full w-full flex-col font-sans text-white lg:absolute lg:inset-0"
      >
        <div class="flex h-10 shrink-0 items-center justify-between gap-2 border-b border-white/15 px-3.5">
          <span class="inline-flex items-center gap-2 text-[11px] font-medium uppercase tracking-[0.08em] text-white/80">
            <span
              aria-hidden="true"
              class={`h-1.5 w-1.5 shrink-0 ${
                props.connected ? "bg-[#fb2c36]" : "bg-[var(--control-muted)]"
              }`}
            />
            <span class="status-label leading-none">Chat</span>
          </span>
          <div class="flex min-w-0 items-center">
            <Show when={identity()}>
              {(id) => (
                <button
                  type="button"
                  onClick={openAuthDialog}
                  title="Change identity"
                  class="-mr-2 inline-flex h-10 max-w-[180px] cursor-pointer items-center gap-1.5 px-2 text-xs transition-colors hover:bg-[var(--control-muted)] [@media(hover:hover)_and_(pointer:fine)]:h-7"
                >
                  <Show when={id().kind === "discord"}>
                    <DiscordGlyph class="h-3.5 w-3.5 shrink-0 translate-y-px text-white" />
                  </Show>
                  <span
                    class="truncate font-medium"
                    style={{ color: usernameColor(id().name) }}
                  >
                    {id().name}
                  </span>
                </button>
              )}
            </Show>
          </div>
        </div>

        <div
          ref={listRef}
          onScroll={onListScroll}
          class="chat-scroll min-h-0 flex-1 overflow-y-auto text-[13px] leading-[1.45]"
        >
          <Show
            when={props.messages.length > 0}
            fallback={
              <div class="flex h-full items-center justify-center px-4 text-center text-xs text-white/45">
                {props.connected ? "No messages yet." : "Waiting for stream…"}
              </div>
            }
          >
            <div class="py-2">
              <For each={props.messages}>
                {(msg) => (
                  <div class="break-words px-3.5 py-1">
                    <span class="inline-flex items-baseline gap-1 align-baseline">
                      <Show when={msg.discordId}>
                        {(discordId) => (
                          <a
                            href={`https://discord.com/users/${discordId()}`}
                            target="_blank"
                            rel="noopener noreferrer"
                            title={`Open ${msg.name} on Discord`}
                            aria-label={`Open ${msg.name} on Discord`}
                            class="inline-flex self-center items-center text-white transition-opacity hover:opacity-75"
                          >
                            <DiscordGlyph class="h-3.5 w-3.5" />
                          </a>
                        )}
                      </Show>
                      <button
                        type="button"
                        onClick={() => mentionAuthor(msg.name)}
                        title={identity() ? `Mention @${msg.name}` : msg.name}
                        class="cursor-pointer font-semibold hover:underline"
                        style={{ color: usernameColor(msg.name) }}
                      >
                        {msg.name}
                      </button>
                    </span>
                    <span class="text-white/45">: </span>
                    <span class="whitespace-pre-wrap break-words [overflow-wrap:anywhere] text-white/95">
                      <For
                        each={parseMessageSegments(msg.text, selfNameLower())}
                      >
                        {(seg) =>
                          seg.mention ? (
                            <span
                              class={
                                seg.self
                                  ? "bg-white px-1 py-px font-semibold text-black"
                                  : "font-semibold text-white"
                              }
                            >
                              {seg.text}
                            </span>
                          ) : (
                            seg.text
                          )
                        }
                      </For>
                    </span>
                  </div>
                )}
              </For>
            </div>
          </Show>
        </div>

        <div class="chat-composer relative shrink-0 border-t border-white/15">
          <Show when={errorText()}>
            {(err) => (
              <p
                role="alert"
                class="px-3.5 pt-2.5 text-[11px] leading-snug text-[#fb2c36]"
              >
                {err()}
              </p>
            )}
          </Show>

          <Show
            when={identity()}
            fallback={
              <button
                type="button"
                onClick={openAuthDialog}
                class="flex h-[52px] w-full cursor-pointer items-center justify-center px-3.5 text-[11px] font-medium uppercase tracking-[0.08em] text-white transition-colors hover:bg-[var(--control-muted)]"
              >
                Sign in
              </button>
            }
          >
            <form onSubmit={submitMessage} class="flex items-end">
              <div class="relative min-w-0 flex-1">
                <Show when={activeMention()}>
                  {(m) => (
                    <div
                      ref={mirrorRef}
                      aria-hidden="true"
                      class="pointer-events-none absolute inset-0 overflow-hidden whitespace-pre-wrap break-words [overflow-wrap:anywhere] px-3.5 py-[15px] text-base leading-[22px] [@media(hover:hover)_and_(pointer:fine)]:py-4 [@media(hover:hover)_and_(pointer:fine)]:text-[13px] [@media(hover:hover)_and_(pointer:fine)]:leading-[20px]"
                    >
                      <span class="invisible">{draft()}</span>
                      <span class="text-white/55">{m().suffix}</span>
                    </div>
                  )}
                </Show>
                <textarea
                  ref={inputRef}
                  rows={1}
                  enterkeyhint={HAS_FINE_POINTER ? "send" : "enter"}
                  value={draft()}
                  onInput={(e) => {
                    const el = e.currentTarget;
                    setDraft(el.value);
                    syncInputHeight(el);
                    updateMentionFromInput(el);
                  }}
                  onScroll={(e) => {
                    if (mirrorRef)
                      mirrorRef.scrollTop = e.currentTarget.scrollTop;
                  }}
                  onClick={(e) => updateMentionFromInput(e.currentTarget)}
                  onKeyUp={(e) => {
                    if (
                      e.key === "ArrowLeft" ||
                      e.key === "ArrowRight" ||
                      e.key === "Home" ||
                      e.key === "End"
                    ) {
                      updateMentionFromInput(e.currentTarget);
                    }
                  }}
                  onBlur={() => setMentionQuery(null)}
                  onKeyDown={(e) => {
                    const ghost = activeMention();
                    if (ghost && !e.isComposing) {
                      if (e.key === "Tab" || e.key === "ArrowRight") {
                        e.preventDefault();
                        applyMention(ghost.target);
                        return;
                      }
                      const suggestions = mentionSuggestions();
                      if (suggestions.length > 1) {
                        if (e.key === "ArrowDown") {
                          e.preventDefault();
                          setMentionIndex((i) => (i + 1) % suggestions.length);
                          return;
                        }
                        if (e.key === "ArrowUp") {
                          e.preventDefault();
                          setMentionIndex(
                            (i) =>
                              (i - 1 + suggestions.length) % suggestions.length,
                          );
                          return;
                        }
                      }
                      if (e.key === "Escape") {
                        e.preventDefault();
                        setMentionQuery(null);
                        return;
                      }
                    }
                    if (HAS_FINE_POINTER && e.key === "Enter" && !e.shiftKey) {
                      e.preventDefault();
                      if (e.isComposing || e.keyCode === 229) return;
                      setMentionQuery(null);
                      submitMessage();
                    }
                  }}
                  maxLength={MAX_MESSAGE_CHARS}
                  disabled={!props.connected}
                  placeholder={
                    props.connected ? "Send a message" : "Waiting for stream…"
                  }
                  aria-label="Chat message"
                  class="chat-scroll block max-h-[96px] w-full resize-none overflow-y-auto whitespace-pre-wrap break-words [overflow-wrap:anywhere] bg-transparent px-3.5 py-[15px] text-base leading-[22px] text-white placeholder:text-white/45 focus:outline-none disabled:cursor-not-allowed disabled:opacity-50 lg:max-h-[132px] [@media(hover:hover)_and_(pointer:fine)]:py-4 [@media(hover:hover)_and_(pointer:fine)]:text-[13px] [@media(hover:hover)_and_(pointer:fine)]:leading-[20px]"
                />
              </div>
              <Show when={draft().length >= 400}>
                <span
                  class={`flex h-[52px] shrink-0 items-center pr-1.5 font-mono text-[10px] ${
                    draft().length >= MAX_MESSAGE_CHARS
                      ? "text-[#fb2c36]"
                      : "text-white/50"
                  }`}
                >
                  {MAX_MESSAGE_CHARS - draft().length}
                </span>
              </Show>
              <div class="flex h-[52px] shrink-0 items-center pr-1.5 [@media(hover:hover)_and_(pointer:fine)]:pr-2.5">
                <button
                  type="submit"
                  aria-label="Send message"
                  onMouseDown={(e) => e.preventDefault()}
                  disabled={
                    !props.connected || !draft().trim() || cooldownLeft() > 0
                  }
                  class="group/btn relative flex h-11 w-11 cursor-pointer items-center justify-center overflow-hidden rounded-full text-white disabled:cursor-not-allowed disabled:text-white/30 [@media(hover:hover)_and_(pointer:fine)]:h-8 [@media(hover:hover)_and_(pointer:fine)]:w-8"
                >
                  <span
                    aria-hidden="true"
                    class="pointer-events-none absolute inset-0 scale-75 rounded-full bg-[var(--control-muted)] opacity-0 transition duration-75 ease-out group-hover/btn:scale-100 group-hover/btn:opacity-100 group-disabled/btn:opacity-0"
                  />
                  <Show
                    when={cooldownLeft() === 0}
                    fallback={
                      <span class="font-mono text-[11px] tabular-nums">
                        {cooldownLeft()}s
                      </span>
                    }
                  >
                    <CarbonIcon icon={sendFilledIcon} class="h-4 w-4" />
                  </Show>
                </button>
              </div>
            </form>
          </Show>
        </div>

        <dialog
          ref={dialogRef}
          aria-labelledby="chat-auth-title"
          {...({ closedby: "any" } as Record<string, string>)}
          class="chat-auth-dialog m-auto w-[min(340px,calc(100vw-2rem))] border border-white/15 bg-zinc-950 p-0 text-white shadow-2xl"
        >
          <div class="flex h-10 items-center justify-between border-b border-white/15 px-4">
            <h2
              id="chat-auth-title"
              class="status-label text-[11px] font-medium uppercase tracking-[0.08em] text-white/80"
            >
              Sign in
            </h2>
            <button
              type="button"
              onClick={closeAuthDialog}
              aria-label="Close dialog"
              class="-mr-2.5 flex h-10 w-10 cursor-pointer items-center justify-center text-white/60 transition-colors hover:bg-[var(--control-muted)] hover:text-white [@media(hover:hover)_and_(pointer:fine)]:-mr-1.5 [@media(hover:hover)_and_(pointer:fine)]:h-7 [@media(hover:hover)_and_(pointer:fine)]:w-7"
            >
              <svg
                width="14"
                height="14"
                viewBox="0 0 16 16"
                fill="none"
                stroke="currentColor"
                stroke-width="1.5"
                aria-hidden="true"
              >
                <path d="M4 4l8 8M12 4l-8 8" />
              </svg>
            </button>
          </div>

          <div class="flex flex-col gap-3.5 p-4">
            <button
              type="button"
              disabled={discordBusy()}
              onClick={startDiscordLogin}
              class="flex h-11 w-full cursor-pointer items-center justify-center gap-2 border border-white/20 bg-transparent px-3 text-xs font-medium text-white transition-colors hover:border-white/40 hover:bg-[var(--control-muted)] disabled:cursor-not-allowed disabled:opacity-50 [@media(hover:hover)_and_(pointer:fine)]:h-9"
            >
              <DiscordGlyph class="h-4 w-4" />
              <span>
                {discordBusy()
                  ? "Waiting for Discord…"
                  : "Sign in with Discord"}
              </span>
            </button>

            <div class="flex items-center gap-3 text-[11px] uppercase tracking-[0.08em] text-white/45">
              <span class="h-px flex-1 bg-white/15" />
              <span>or</span>
              <span class="h-px flex-1 bg-white/15" />
            </div>

            <form onSubmit={submitGuest} class="flex flex-col gap-2.5">
              <input
                id="chat-guest-name"
                type="text"
                value={guestInput()}
                onInput={(e) => {
                  setGuestInput(e.currentTarget.value);
                  setDialogError(null);
                }}
                maxLength={MAX_GUEST_NAME_LEN}
                placeholder="Guest username"
                aria-label="Guest username"
                autocomplete="off"
                class="h-11 w-full border-b border-white/20 bg-transparent px-0 text-base text-white placeholder:text-white/45 transition-colors focus:border-white focus:outline-none [@media(hover:hover)_and_(pointer:fine)]:h-9 [@media(hover:hover)_and_(pointer:fine)]:text-[13px]"
              />
              <Show when={dialogError()}>
                {(err) => (
                  <p role="alert" class="text-xs text-[#fb2c36]">
                    {err()}
                  </p>
                )}
              </Show>
              <div class="flex items-center justify-between gap-2">
                <Show when={identity()} fallback={<span />}>
                  <button
                    type="button"
                    onClick={signOut}
                    class="flex h-11 cursor-pointer items-center px-1 text-xs text-white/60 transition-colors hover:text-white [@media(hover:hover)_and_(pointer:fine)]:h-9"
                  >
                    Sign out
                  </button>
                </Show>
                <button
                  type="submit"
                  class="flex h-11 cursor-pointer items-center justify-center bg-white px-4 text-xs font-medium text-zinc-950 transition-colors hover:bg-white/90 [@media(hover:hover)_and_(pointer:fine)]:h-9"
                >
                  Continue
                </button>
              </div>
            </form>
          </div>
        </dialog>
      </aside>
    </div>
  );
}
