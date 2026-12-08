// @ts-expect-error @carbon/icons ships untyped ESM files
import playFilledIcon from "@carbon/icons/es/play--filled--alt/16.js";
// @ts-expect-error @carbon/icons ships untyped ESM files
import userMultipleIcon from "@carbon/icons/es/user--multiple/16.js";
import {
  createEffect,
  createMemo,
  createSignal,
  For,
  onCleanup,
  onMount,
} from "solid-js";
import { render } from "solid-js/web";
import "../base.css";
import { CarbonIcon } from "../carbon-icon.tsx";
import { ChatPanel } from "./chat-panel.tsx";
import "./viewer.css";
import {
  startViewer,
  type ChatErrorCode,
  type ChatMessage,
  type StreamStats,
  type ViewerController,
  type ViewerState,
} from "./viewer.ts";

const HAS_FINE_POINTER = window.matchMedia(
  "(hover: hover) and (pointer: fine)",
).matches;
const DEFAULT_VOLUME = HAS_FINE_POINTER ? 0.2 : 1;
const VOLUME_STEP = 0.05;
const VOLUME_STORAGE_KEY = "tiwi:volume";
const MUTED_STORAGE_KEY = "tiwi:muted";
const VOLUME_BARS = Array.from({ length: 16 }, (_, i) => i);

type StatusBadge = {
  label: string;
  tone: string;
  line: string;
  glint: boolean;
};

const ACTIVE_STATUS_STYLE = {
  tone: "text-white/90",
  line: "bg-white/25 text-white",
  glint: true,
};
const ERROR_STATUS_STYLE = {
  tone: "text-white/80",
  line: "bg-white/35",
  glint: false,
};

const STATUS_BY_STATE: Partial<Record<ViewerState, StatusBadge>> = {
  "waiting": {
    label: "Waiting",
    tone: "text-white/70",
    line: "bg-white/25",
    glint: false,
  },
  "connecting": { label: "Connecting", ...ACTIVE_STATUS_STYLE },
  "disconnected": { label: "Reconnecting", ...ACTIVE_STATUS_STYLE },
  "no-internet": { label: "No internet", ...ERROR_STATUS_STYLE },
  "timed-out": { label: "Timed out", ...ERROR_STATUS_STYLE },
  "unreachable": { label: "Unreachable", ...ERROR_STATUS_STYLE },
  "stream-error": { label: "Stream error", ...ERROR_STATUS_STYLE },
  "invalid": { label: "Invalid link", ...ERROR_STATUS_STYLE },
};
const BUFFERING_STATUS: StatusBadge = {
  label: "Buffering",
  ...ACTIVE_STATUS_STYLE,
};

function loadSavedVolume(): number {
  if (!HAS_FINE_POINTER) return 1;
  try {
    const raw = localStorage.getItem(VOLUME_STORAGE_KEY);
    if (raw !== null) {
      const parsed = Number(raw);
      if (Number.isFinite(parsed) && parsed >= 0 && parsed <= 1) {
        return parsed;
      }
    }
  } catch {}
  return DEFAULT_VOLUME;
}

function loadSavedMuted(): { muted: boolean; implicit: boolean } {
  let raw: string | null = null;
  try {
    raw = localStorage.getItem(MUTED_STORAGE_KEY);
  } catch {}
  return raw === null
    ? { muted: true, implicit: true }
    : { muted: raw === "1", implicit: false };
}

function saveAudioPrefs(volume: number, muted: boolean) {
  try {
    localStorage.setItem(VOLUME_STORAGE_KEY, String(volume));
    localStorage.setItem(MUTED_STORAGE_KEY, muted ? "1" : "0");
  } catch {}
}

function formatUptime(ms: number): string {
  const totalSec = Math.max(0, Math.floor(ms / 1000));
  const hours = Math.floor(totalSec / 3600);
  const mins = Math.floor((totalSec % 3600) / 60);
  const secs = totalSec % 60;
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${pad(hours)}:${pad(mins)}:${pad(secs)}`;
}

export default function App() {
  const [viewerState, setViewerState] = createSignal<ViewerState>("connecting");
  const [loading, setLoading] = createSignal(true);
  const [paused, setPaused] = createSignal(false);
  const [chatConnected, setChatConnected] = createSignal(false);
  const [chatMessages, setChatMessages] = createSignal<ChatMessage[]>([]);
  const [chatUsers, setChatUsers] = createSignal<string[]>([]);
  const [streamStats, setStreamStats] = createSignal<StreamStats | null>(null);
  const [uptimeText, setUptimeText] = createSignal("00:00:00");
  const viewers = () => streamStats()?.viewers ?? 0;
  const streamStartedAt = createMemo(() => streamStats()?.startedAtMs ?? null);
  const [chatError, setChatError] = createSignal<{
    code: ChatErrorCode;
    retryAfterMs?: number;
    seq: number;
  } | null>(null);

  createEffect(() => {
    const startedAt = streamStartedAt();
    if (startedAt === null) {
      setUptimeText("00:00:00");
      return;
    }
    const tick = () => setUptimeText(formatUptime(Date.now() - startedAt));
    tick();
    const timer = setInterval(tick, 1000);
    onCleanup(() => clearInterval(timer));
  });
  let chatErrorSeq = 0;
  let wasLoading = false;
  let shownInitialTouchControls = false;

  createEffect(() => {
    const isLivePlaying = viewerState() === "live" && !paused() && !loading();
    const isLoadingState =
      !isLivePlaying && !paused() && viewerState() !== "invalid";

    if (isLoadingState) {
      wasLoading = true;
    } else if (isLivePlaying && wasLoading) {
      wasLoading = false;
      resetIdleTimer();
      if (!HAS_FINE_POINTER && !shownInitialTouchControls) {
        shownInitialTouchControls = true;
        setTouchControls(true);
        scheduleTouchHide();
      }
    }
  });

  const controlsHidden = () => idle() && !paused();
  const controlsVisible = () =>
    Boolean(status()) || (!controlsHidden() && (touchControls() || paused()));

  const status = (): StatusBadge | null => {
    const s = viewerState();
    const mapped = STATUS_BY_STATE[s];
    if (mapped) return mapped;
    if (!paused() && (s === "buffering" || (s === "live" && loading()))) {
      return BUFFERING_STATUS;
    }
    return null;
  };
  const [lastStatus, setLastStatus] = createSignal(status());
  createEffect(() => {
    const current = status();
    if (current) setLastStatus(current);
  });
  const initialVolume = loadSavedVolume();
  const savedMute = loadSavedMuted();
  const initialMuted = savedMute.muted || initialVolume === 0;
  const [muted, setMuted] = createSignal(initialMuted);
  let autoMuted = savedMute.implicit && initialVolume > 0;
  const [volume, setVolume] = createSignal(initialVolume);
  const [fullscreen, setFullscreen] = createSignal(false);
  const [videoAr, setVideoAr] = createSignal(16 / 9);
  const [ambientActive, setAmbientActive] = createSignal(false);
  const [freezeActive, setFreezeActive] = createSignal(false);
  const [idle, setIdle] = createSignal(false);
  const [touchControls, setTouchControls] = createSignal(false);
  const [keyboardOpen, setKeyboardOpen] = createSignal(false);
  let containerRef!: HTMLDivElement;
  let videoRef!: HTMLVideoElement;
  let freezeRef!: HTMLCanvasElement;
  let ambientRef!: HTMLCanvasElement;
  let viewer: ViewerController | undefined;
  let clickTimer: ReturnType<typeof setTimeout> | undefined;
  let idleTimer: ReturnType<typeof setTimeout> | undefined;
  let touchTimer: ReturnType<typeof setTimeout> | undefined;

  const resetIdleTimer = () => {
    setIdle(false);
    clearTimeout(idleTimer);
    idleTimer = setTimeout(() => setIdle(true), 5000);
  };

  const onContainerMouseLeave = () => {
    clearTimeout(idleTimer);
    setIdle(false);
  };

  let lastTouch = 0;

  const scheduleTouchHide = () => {
    clearTimeout(touchTimer);
    touchTimer = setTimeout(() => setTouchControls(false), 3000);
  };

  const onContainerTouchStart = (e: TouchEvent) => {
    lastTouch = Date.now();
    if ((touchControls() || paused()) && e.target !== videoRef) {
      setTouchControls(true);
      scheduleTouchHide();
    }
  };

  const onVideoClick = () => {
    if (Date.now() - lastTouch < 500) {
      if (fullscreen()) resetIdleTimer();
      if (touchControls()) {
        clearTimeout(touchTimer);
        setTouchControls(false);
      } else {
        setTouchControls(true);
        scheduleTouchHide();
      }
      return;
    }
    clearTimeout(clickTimer);
    clickTimer = setTimeout(() => {
      togglePlay();
    }, 200);
  };

  const onVideoDblClick = () => {
    clearTimeout(clickTimer);
    toggleFullscreen();
  };

  const togglePlay = () => {
    if (paused()) {
      if (autoMuted && muted()) {
        toggleMute();
      }
      viewer?.play();
    } else {
      viewer?.pause();
    }
  };

  const applyAudio = (vol: number, nextMuted: boolean) => {
    const wasPlaying = !videoRef.paused;
    videoRef.volume = vol;
    videoRef.muted = nextMuted;
    if (!videoRef.muted && wasPlaying && videoRef.paused) {
      void videoRef.play().catch(() => {});
    }
    setVolume(videoRef.volume);
    setMuted(videoRef.muted);
    autoMuted = false;
    saveAudioPrefs(videoRef.volume, videoRef.muted);
  };

  const toggleMute = () => {
    const nextMuted = !videoRef.muted;
    const nextVol =
      !nextMuted && videoRef.volume === 0 ? DEFAULT_VOLUME : videoRef.volume;
    applyAudio(nextVol, nextMuted);
  };

  const applyVolume = (val: number) => {
    const clamped = Math.round(Math.min(1, Math.max(0, val)) * 100) / 100;
    applyAudio(clamped, clamped === 0);
  };

  const onVolumeInput = (
    e: InputEvent & { currentTarget: HTMLInputElement },
  ) => {
    applyVolume(Number(e.currentTarget.value));
  };

  const adjustVolume = (delta: number) => {
    const current = videoRef.muted ? 0 : videoRef.volume;
    if (current === 0 && delta < 0) return;
    applyVolume(current + delta);
  };

  const toggleFullscreen = () => {
    if (document.fullscreenElement) {
      void document.exitFullscreen();
    } else if (containerRef.requestFullscreen) {
      void containerRef.requestFullscreen();
    } else {
      const webkitVideo = videoRef as HTMLVideoElement & {
        webkitEnterFullscreen?: () => void;
      };
      webkitVideo.webkitEnterFullscreen?.();
    }
  };

  onMount(() => {
    videoRef.volume = initialVolume;
    videoRef.muted = initialMuted;
    viewer = startViewer(videoRef, setViewerState, setPaused, {
      onAutoMuted: () => {
        autoMuted = true;
      },
      onOpen: (open) => {
        setChatConnected(open);
        if (!open) {
          setChatUsers([]);
          setChatMessages([]);
        }
      },
      onHistory: (history) => {
        setChatMessages(history.slice(-200));
      },
      onMessage: (msg) => {
        setChatMessages((prev) => {
          if (prev.some((m) => m.id === msg.id)) return prev;
          const next = [...prev, msg];
          return next.length > 200 ? next.slice(-200) : next;
        });
      },
      onUsers: (users) => {
        setChatUsers(users);
      },
      onUsersDelta: (joined, left) => {
        setChatUsers((prev) => {
          const map = new Map<string, string>();
          for (const u of prev) map.set(u.toLowerCase(), u);
          for (const u of left) map.delete(u.toLowerCase());
          for (const u of joined) map.set(u.toLowerCase(), u);
          return Array.from(map.values()).sort((a, b) =>
            a.localeCompare(b, undefined, { sensitivity: "base" }),
          );
        });
      },
      onError: (code, retryAfterMs) => {
        setChatError({ code, retryAfterMs, seq: ++chatErrorSeq });
      },
      onStats: (stats) => {
        if (!stats) {
          setStreamStats(null);
          return;
        }
        setStreamStats((prev) => {
          let startedAtMs = stats.startedAtMs;
          if (
            prev?.startedAtMs != null &&
            startedAtMs != null &&
            Math.abs(startedAtMs - prev.startedAtMs) < 2000
          ) {
            startedAtMs = prev.startedAtMs;
          }
          return { viewers: stats.viewers, startedAtMs };
        });
      },
    });
    const onFullscreenChange = () => {
      const isFs = Boolean(document.fullscreenElement);
      setFullscreen(isFs);
      if (isFs) {
        resetIdleTimer();
        void (
          screen.orientation as ScreenOrientation & {
            lock?: (orientation: string) => Promise<void>;
          }
        )
          ?.lock?.("landscape")
          .catch(() => {});
      } else {
        clearTimeout(idleTimer);
        setIdle(false);
        screen.orientation?.unlock?.();
      }
    };
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.defaultPrevented || e.ctrlKey || e.metaKey || e.altKey) return;
      if (document.querySelector("dialog[open]")) return;
      const target = e.target;
      if (
        target instanceof HTMLTextAreaElement ||
        target instanceof HTMLSelectElement ||
        (target instanceof HTMLElement && target.isContentEditable) ||
        (target instanceof HTMLInputElement && target.type !== "range")
      ) {
        return;
      }

      const key = e.key.toLowerCase();
      if (e.key === " ") {
        e.preventDefault();
        if (e.repeat) return;
        togglePlay();
        resetIdleTimer();
      } else if (key === "f") {
        if (e.repeat) return;
        e.preventDefault();
        toggleFullscreen();
      } else if (key === "m") {
        if (e.repeat) return;
        e.preventDefault();
        toggleMute();
        resetIdleTimer();
      } else if (e.key === "ArrowUp") {
        e.preventDefault();
        adjustVolume(VOLUME_STEP);
        resetIdleTimer();
      } else if (e.key === "ArrowDown") {
        e.preventDefault();
        adjustVolume(-VOLUME_STEP);
        resetIdleTimer();
      }
    };
    const vv = window.visualViewport;
    const rootStyle = document.documentElement.style;
    const syncViewport = () => {
      if (!vv || vv.scale > 1.01) {
        rootStyle.removeProperty("--vv-height");
        rootStyle.removeProperty("--vv-offset-top");
        setKeyboardOpen(false);
        return;
      }
      const heightDelta = window.innerHeight - vv.height;
      if (heightDelta > 1 || vv.offsetTop > 0) {
        rootStyle.setProperty("--vv-height", `${vv.height}px`);
        rootStyle.setProperty("--vv-offset-top", `${vv.offsetTop}px`);
      } else {
        rootStyle.removeProperty("--vv-height");
        rootStyle.removeProperty("--vv-offset-top");
      }
      setKeyboardOpen(heightDelta > 120);
    };
    syncViewport();
    vv?.addEventListener("resize", syncViewport);
    vv?.addEventListener("scroll", syncViewport);
    document.addEventListener("fullscreenchange", onFullscreenChange);
    document.addEventListener("keydown", onKeyDown);
    onCleanup(() => {
      viewer?.destroy();
      clearTimeout(idleTimer);
      clearTimeout(touchTimer);
      clearTimeout(clickTimer);
      vv?.removeEventListener("resize", syncViewport);
      vv?.removeEventListener("scroll", syncViewport);
      rootStyle.removeProperty("--vv-height");
      rootStyle.removeProperty("--vv-offset-top");
      document.removeEventListener("fullscreenchange", onFullscreenChange);
      document.removeEventListener("keydown", onKeyDown);
    });
  });

  createEffect(() => {
    const state = viewerState();
    const isPaused = paused();

    if (state !== "live" && state !== "buffering") {
      setFreezeActive(false);
      return;
    }

    if (isPaused) {
      if (
        !freezeActive() &&
        videoRef.readyState >= 2 &&
        videoRef.videoWidth > 0 &&
        videoRef.videoHeight > 0
      ) {
        const ctx = freezeRef?.getContext("2d", { alpha: false });
        if (ctx) {
          if (freezeRef.width !== videoRef.videoWidth) {
            freezeRef.width = videoRef.videoWidth;
          }
          if (freezeRef.height !== videoRef.videoHeight) {
            freezeRef.height = videoRef.videoHeight;
          }
          ctx.drawImage(videoRef, 0, 0, freezeRef.width, freezeRef.height);
          setFreezeActive(true);
        }
      }
      return;
    }

    if (state === "live" && freezeActive()) {
      let done = false;
      let frameId: number | undefined;
      let rafId: number | undefined;
      let timer: ReturnType<typeof setTimeout> | undefined;
      const cancelPending = () => {
        clearTimeout(timer);
        if (frameId !== undefined && "cancelVideoFrameCallback" in videoRef) {
          videoRef.cancelVideoFrameCallback(frameId);
        }
        if (rafId !== undefined) {
          cancelAnimationFrame(rafId);
        }
      };
      const clearFreeze = () => {
        if (done) return;
        done = true;
        cancelPending();
        setFreezeActive(false);
      };
      if ("requestVideoFrameCallback" in videoRef) {
        frameId = videoRef.requestVideoFrameCallback(clearFreeze);
      } else {
        rafId = requestAnimationFrame(clearFreeze);
      }
      timer = setTimeout(clearFreeze, 250);
      onCleanup(() => {
        done = true;
        cancelPending();
      });
    }
  });

  let hasAmbientFrame = false;
  createEffect(() => {
    const state = viewerState();
    const isPaused = paused();
    const isFs = fullscreen();

    if (state !== "live" && state !== "buffering") {
      hasAmbientFrame = false;
      setAmbientActive(false);
      return;
    }

    if (isPaused || isFs) return;

    const reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)");
    const desktopMq = window.matchMedia("(min-width: 1024px)");
    const ctx = ambientRef?.getContext("2d", { alpha: false });
    if (!ctx) return;

    let timer: ReturnType<typeof setInterval> | undefined;

    const draw = () => {
      if (
        document.hidden ||
        videoRef.readyState < 2 ||
        videoRef.videoWidth === 0
      ) {
        return;
      }
      ctx.globalAlpha = hasAmbientFrame ? 0.16 : 1;
      ctx.drawImage(videoRef, 0, 0, ambientRef.width, ambientRef.height);
      if (!hasAmbientFrame) {
        hasAmbientFrame = true;
        setAmbientActive(true);
      }
    };

    const sync = () => {
      const allowed = desktopMq.matches && !reducedMotion.matches;
      if (allowed && timer === undefined) {
        draw();
        timer = setInterval(draw, 120);
      } else if (!allowed && timer !== undefined) {
        clearInterval(timer);
        timer = undefined;
      }
    };

    sync();
    reducedMotion.addEventListener("change", sync);
    desktopMq.addEventListener("change", sync);
    onCleanup(() => {
      clearInterval(timer);
      reducedMotion.removeEventListener("change", sync);
      desktopMq.removeEventListener("change", sync);
    });
  });

  const syncVideoAspect = () => {
    if (videoRef.videoWidth > 0 && videoRef.videoHeight > 0) {
      setVideoAr(videoRef.videoWidth / videoRef.videoHeight);
    }
  };

  return (
    <main
      data-keyboard-open={keyboardOpen() ? "" : undefined}
      class="viewer-shell relative flex h-dvh w-full flex-col overflow-hidden bg-black lg:flex-row lg:items-center lg:justify-center lg:p-4"
    >
      <div class="relative z-10 flex h-full w-full flex-col lg:h-auto lg:w-auto lg:flex-row lg:items-stretch lg:border lg:border-white/15">
        <canvas
          ref={ambientRef}
          width={32}
          height={18}
          aria-hidden="true"
          class={`ambient-glow pointer-events-none absolute inset-0 -z-10 hidden h-full w-full transition-opacity duration-1000 ease-out lg:block ${
            ambientActive() ? "opacity-35" : "opacity-0"
          }`}
        />
        <div
          ref={containerRef}
          style={{ "--video-ar": String(videoAr()) }}
          onMouseEnter={resetIdleTimer}
          onMouseMove={resetIdleTimer}
          onMouseLeave={onContainerMouseLeave}
          onTouchStart={onContainerTouchStart}
          class={`player-stage group relative w-full shrink-0 select-none overflow-hidden bg-black ${
            controlsHidden() ? "cursor-none" : ""
          }`}
        >
          <video
            ref={videoRef}
            playsinline
            onLoadedMetadata={syncVideoAspect}
            onResize={syncVideoAspect}
            onClick={onVideoClick}
            onDblClick={onVideoDblClick}
            onPlay={() => setLoading(true)}
            onPlaying={() => setLoading(false)}
            onWaiting={() => setLoading(true)}
            onPause={() => {
              if (!videoRef.paused) return;
              setLoading(false);
            }}
            onVolumeChange={() => {
              setMuted(videoRef.muted);
              setVolume(videoRef.volume);
              if (!videoRef.muted) autoMuted = false;
            }}
            class={`h-full w-full object-contain ${
              controlsHidden() ? "cursor-none" : "cursor-pointer"
            }`}
          />
          <canvas
            ref={freezeRef}
            aria-hidden="true"
            class={`pointer-events-none absolute inset-0 h-full w-full object-contain ${
              freezeActive() ? "" : "hidden"
            }`}
          />

          <button
            type="button"
            onClick={togglePlay}
            aria-label={paused() ? "Play" : "Pause"}
            aria-keyshortcuts="Space"
            class={`absolute top-1/2 left-1/2 z-10 flex h-16 w-16 -translate-x-1/2 -translate-y-1/2 cursor-pointer items-center justify-center rounded-full bg-black/50 text-white transition-opacity duration-200 ease-out fine:hidden ${
              !controlsHidden() && (touchControls() || paused())
                ? "pointer-events-auto opacity-100"
                : "pointer-events-none opacity-0"
            }`}
          >
            {paused() ? (
              <CarbonIcon icon={playFilledIcon} class="h-6 w-6" />
            ) : (
              <svg
                width="24"
                height="24"
                viewBox="0 0 16 16"
                fill="currentColor"
                aria-hidden="true"
              >
                <rect x="3.5" y="3" width="3" height="10" />
                <rect x="9.5" y="3" width="3" height="10" />
              </svg>
            )}
          </button>

          <div
            class={`pointer-events-none absolute inset-x-0 bottom-0 h-32 transition-opacity duration-200 ease-out ${
              controlsVisible()
                ? "opacity-100"
                : controlsHidden()
                  ? "opacity-0"
                  : "opacity-0 group-hover:opacity-100"
            }`}
            style={{
              background:
                "linear-gradient(to top, rgba(0,0,0,0.8) 0%, rgba(0,0,0,0.4) 35%, rgba(0,0,0,0.12) 70%, transparent 100%)",
            }}
          />

          <div
            class={`absolute inset-x-0 bottom-0 flex items-center gap-3 px-3 py-2.5 transition-opacity duration-200 ease-out ${
              controlsVisible()
                ? "pointer-events-auto opacity-100"
                : controlsHidden()
                  ? "pointer-events-none opacity-0"
                  : "pointer-events-none opacity-0 group-hover:pointer-events-auto group-hover:opacity-100"
            }`}
          >
            <div class="flex flex-1 items-center">
              <div class="control-anchor relative hidden fine:flex">
                <button
                  type="button"
                  onClick={togglePlay}
                  aria-label={paused() ? "Play" : "Pause"}
                  aria-describedby="tip-play"
                  aria-keyshortcuts="Space"
                  class="group/btn relative flex h-8 w-8 cursor-pointer items-center justify-center overflow-hidden rounded-full text-white"
                >
                  <span
                    aria-hidden="true"
                    class="pointer-events-none absolute inset-0 scale-75 rounded-full bg-[var(--control-muted)] opacity-0 transition duration-75 ease-out group-hover/btn:scale-100 group-hover/btn:opacity-100"
                  />
                  {paused() ? (
                    <CarbonIcon icon={playFilledIcon} />
                  ) : (
                    <svg
                      width="16"
                      height="16"
                      viewBox="0 0 16 16"
                      fill="currentColor"
                      aria-hidden="true"
                    >
                      <rect x="4" y="3" width="3" height="10" />
                      <rect x="9" y="3" width="3" height="10" />
                    </svg>
                  )}
                </button>
                <div
                  id="tip-play"
                  role="tooltip"
                  class="control-tip control-tip-start"
                >
                  <span>{paused() ? "Play" : "Pause"}</span>
                  <kbd class="control-kbd">Space</kbd>
                </div>
              </div>
              <div class="flex items-center">
                <div class="control-anchor relative flex">
                  <button
                    type="button"
                    onClick={toggleMute}
                    aria-label={muted() ? "Unmute" : "Mute"}
                    aria-describedby="tip-mute"
                    aria-keyshortcuts="m"
                    class="group/btn relative flex h-12 w-12 cursor-pointer items-center justify-center overflow-hidden rounded-full text-white fine:h-8 fine:w-8"
                  >
                    <span
                      aria-hidden="true"
                      class="pointer-events-none absolute inset-0 scale-75 rounded-full bg-[var(--control-muted)] opacity-0 transition duration-75 ease-out group-hover/btn:scale-100 group-hover/btn:opacity-100"
                    />
                    <svg
                      width="16"
                      height="16"
                      viewBox="0 0 16 16"
                      fill="none"
                      aria-hidden="true"
                    >
                      <g transform="translate(-0.55 0)">
                        <path
                          d="M2 6.2c0-.44.36-.8.8-.8h2.4L8.6 2.7a.5.5 0 0 1 .8.4v9.8a.5.5 0 0 1-.8.4L5.2 10.6H2.8a.8.8 0 0 1-.8-.8V6.2z"
                          fill="currentColor"
                        />
                        {muted() || volume() === 0 ? (
                          <path
                            d="M11.5 6.2l3 3.6m0-3.6l-3 3.6"
                            stroke="currentColor"
                            stroke-width="1.5"
                            stroke-linecap="round"
                          />
                        ) : (
                          <>
                            <path
                              d="M11.2 5.7a3.2 3.2 0 0 1 0 4.6"
                              stroke="currentColor"
                              stroke-width="1.5"
                              stroke-linecap="round"
                            />
                            {volume() > 0.5 && (
                              <path
                                d="M13.2 3.8a6 6 0 0 1 0 8.4"
                                stroke="currentColor"
                                stroke-width="1.5"
                                stroke-linecap="round"
                              />
                            )}
                          </>
                        )}
                      </g>
                    </svg>
                  </button>
                  <div id="tip-mute" role="tooltip" class="control-tip">
                    <span>{muted() ? "Unmute" : "Mute"}</span>
                    <kbd class="control-kbd">M</kbd>
                  </div>
                </div>
                <div class="control-anchor relative ml-2 hidden h-8 items-center fine:flex">
                  <svg
                    width="93"
                    height="10"
                    viewBox="0 0 93 10"
                    shape-rendering="geometricPrecision"
                    class="pointer-events-none block"
                    aria-hidden="true"
                  >
                    <For each={VOLUME_BARS}>
                      {(i) => (
                        <rect
                          x={i * 6}
                          y="0"
                          width="3"
                          height="10"
                          fill={
                            i / 15 <= (muted() ? 0 : volume()) &&
                            !(muted() || volume() === 0)
                              ? "var(--control-fg)"
                              : "var(--control-muted)"
                          }
                        />
                      )}
                    </For>
                  </svg>
                  <input
                    type="range"
                    min="0"
                    max="1"
                    step="0.01"
                    value={muted() ? 0 : volume()}
                    onInput={onVolumeInput}
                    aria-label="Volume"
                    aria-describedby="tip-volume"
                    aria-keyshortcuts="ArrowUp ArrowDown"
                    class="absolute inset-y-0 left-0 z-10 h-8 w-[calc(100%+6px)] cursor-pointer appearance-none bg-transparent [&::-moz-range-thumb]:h-5 [&::-moz-range-thumb]:w-1.5 [&::-moz-range-thumb]:rounded-none [&::-moz-range-thumb]:border-0 [&::-moz-range-thumb]:bg-white [&::-moz-range-track]:h-1 [&::-moz-range-track]:bg-transparent [&::-webkit-slider-runnable-track]:h-1 [&::-webkit-slider-runnable-track]:bg-transparent [&::-webkit-slider-thumb]:-mt-2 [&::-webkit-slider-thumb]:h-5 [&::-webkit-slider-thumb]:w-1.5 [&::-webkit-slider-thumb]:appearance-none [&::-webkit-slider-thumb]:rounded-none [&::-webkit-slider-thumb]:bg-white"
                  />
                  <div id="tip-volume" role="tooltip" class="control-tip">
                    <span>Volume</span>
                    <span class="inline-flex items-center gap-1">
                      <kbd class="control-kbd" aria-label="Up arrow">
                        <svg
                          width="10"
                          height="10"
                          viewBox="0 0 10 10"
                          fill="none"
                          stroke="currentColor"
                          stroke-width="1.25"
                          stroke-linecap="square"
                          aria-hidden="true"
                        >
                          <path d="M5 8V2M2.5 4.5L5 2l2.5 2.5" />
                        </svg>
                      </kbd>
                      <kbd class="control-kbd" aria-label="Down arrow">
                        <svg
                          width="10"
                          height="10"
                          viewBox="0 0 10 10"
                          fill="none"
                          stroke="currentColor"
                          stroke-width="1.25"
                          stroke-linecap="square"
                          aria-hidden="true"
                        >
                          <path d="M5 2v6M2.5 5.5L5 8l2.5-2.5" />
                        </svg>
                      </kbd>
                    </span>
                  </div>
                </div>
              </div>
            </div>
            <div class="pointer-events-none grid shrink-0 place-items-center">
              <div
                role="status"
                aria-live="polite"
                aria-hidden={!status() || undefined}
                data-active={status() ? "" : undefined}
                class={`status-badge col-start-1 row-start-1 flex flex-col items-center justify-center gap-[3px] whitespace-nowrap font-sans text-[11px] font-medium uppercase tracking-[0.08em] transition-opacity duration-200 ease-out ${
                  lastStatus()?.tone ?? "text-white/80"
                } ${status() ? "opacity-100" : "opacity-0"}`}
              >
                <span class="status-label leading-none">
                  {lastStatus()?.label ?? ""}
                </span>
                <span
                  aria-hidden="true"
                  data-glint={lastStatus()?.glint ? "" : undefined}
                  class={`status-line relative h-[2px] w-full overflow-hidden ${lastStatus()?.line ?? ""}`}
                />
              </div>
              <div
                aria-hidden={
                  Boolean(status()) || streamStats() === null || undefined
                }
                aria-label={`${viewers()} ${viewers() === 1 ? "viewer" : "viewers"}, live for ${uptimeText()}`}
                class={`col-start-1 row-start-1 flex items-center gap-1.5 whitespace-nowrap font-sans text-xs font-medium leading-none tracking-[0.04em] tabular-nums text-white transition-opacity duration-200 ease-out ${
                  !status() && streamStats() !== null
                    ? "opacity-100"
                    : "opacity-0"
                }`}
              >
                <span class="inline-flex items-center gap-1">
                  <CarbonIcon
                    icon={userMultipleIcon}
                    class="h-3.5 w-3.5 text-[#fb2c36]"
                  />
                  <span>{viewers()}</span>
                </span>
                <span aria-hidden="true" class="text-white/50">
                  ·
                </span>
                <span>{uptimeText()}</span>
              </div>
            </div>
            <div class="flex flex-1 items-center justify-end">
              <div class="control-anchor relative flex">
                <button
                  type="button"
                  onClick={toggleFullscreen}
                  aria-label={fullscreen() ? "Exit fullscreen" : "Fullscreen"}
                  aria-describedby="tip-fullscreen"
                  aria-keyshortcuts="f"
                  class="group/btn relative flex h-12 w-12 cursor-pointer items-center justify-center overflow-hidden rounded-full text-white fine:h-8 fine:w-8"
                >
                  <span
                    aria-hidden="true"
                    class="pointer-events-none absolute inset-0 scale-75 rounded-full bg-[var(--control-muted)] opacity-0 transition duration-75 ease-out group-hover/btn:scale-100 group-hover/btn:opacity-100"
                  />
                  <svg
                    width="16"
                    height="16"
                    viewBox="0 0 16 16"
                    fill="none"
                    stroke="currentColor"
                    stroke-width="1.5"
                    stroke-linecap="square"
                    aria-hidden="true"
                  >
                    {fullscreen() ? (
                      <path d="M6 2v4H2M10 2v4h4M6 14v-4H2M10 14v-4h4" />
                    ) : (
                      <path d="M2 6V2h4M14 6V2h-4M2 10v4h4M14 10v4h-4" />
                    )}
                  </svg>
                </button>
                <div
                  id="tip-fullscreen"
                  role="tooltip"
                  class="control-tip control-tip-end"
                >
                  <span>{fullscreen() ? "Exit fullscreen" : "Fullscreen"}</span>
                  <kbd class="control-kbd">F</kbd>
                </div>
              </div>
            </div>
          </div>
        </div>
        <ChatPanel
          connected={chatConnected()}
          messages={chatMessages()}
          users={chatUsers()}
          lastError={chatError()}
          onSend={(payload) => viewer?.sendChat(payload) ?? false}
          onIdentify={(payload) => viewer?.identifyChat(payload) ?? false}
        />
      </div>
    </main>
  );
}

if (
  !(window as Window & { __TIWI_AUTH_POPUP__?: boolean }).__TIWI_AUTH_POPUP__
) {
  render(() => <App />, document.getElementById("root")!);
}
