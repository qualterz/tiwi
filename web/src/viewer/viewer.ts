import mqtt from "mqtt";

export type ViewerState =
  | "invalid"
  | "waiting"
  | "connecting"
  | "buffering"
  | "live"
  | "disconnected"
  | "no-internet"
  | "timed-out"
  | "unreachable"
  | "stream-error";

type StandbyState =
  "waiting" | "no-internet" | "timed-out" | "unreachable" | "stream-error";

const isStandby = (s: ViewerState | null): s is StandbyState =>
  s === "waiting" ||
  s === "no-internet" ||
  s === "timed-out" ||
  s === "unreachable" ||
  s === "stream-error";

const MQTT_URL = "wss://broker.emqx.io:8084/mqtt";
const VIEWER_ID_STORAGE_KEY = "tiwi:viewer-id";
const METRICS_INTERVAL_MS = 5000;
const ICE_GATHER_TIMEOUT_MS = 5000;
const OFFER_TIMEOUT_MS = 10_000;
const HANDSHAKE_TIMEOUT_MS = 15_000;
const DISCONNECT_UI_DELAY_MS = 1500;
const DISCONNECT_GRACE_MS = 5000;
const BACKGROUND_VIDEO_PAUSE_MS = 15_000;
const RESUME_FRAME_TIMEOUT_MS = 350;

const nextMetricsDelay = () => {
  const rem = METRICS_INTERVAL_MS - (Date.now() % METRICS_INTERVAL_MS);
  return rem < 1000 ? rem + METRICS_INTERVAL_MS : rem;
};

const toBase64Url = (buf: Uint8Array) =>
  btoa(String.fromCharCode(...buf))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");

const fromBase64Url = (str: string) => {
  const b64 = str.replace(/-/g, "+").replace(/_/g, "/");
  const padded = b64.padEnd(b64.length + ((4 - (b64.length % 4)) % 4), "=");
  return Uint8Array.from(atob(padded), (c) => c.charCodeAt(0));
};

const getOrCreateViewerId = (): string => {
  try {
    const existing = localStorage.getItem(VIEWER_ID_STORAGE_KEY);
    if (existing) return existing;
    const id = crypto.randomUUID();
    localStorage.setItem(VIEWER_ID_STORAGE_KEY, id);
    return id;
  } catch {
    return crypto.randomUUID();
  }
};

type PrevRtp = {
  ts: number;
  bytes: number;
  packets: number;
  jbDelay: number;
  jbTarget: number;
  jbEmitted: number;
  decodeTime: number;
  processingDelay: number;
  framesDecoded: number;
  assemblyTime: number;
  framesAssembled: number;
  playoutDelay: number;
  playoutSamples: number;
};

export type ChatMessage = {
  id: number;
  name: string;
  discordId?: string;
  text: string;
  ts: number;
};

export type ChatErrorCode =
  | "invalid_name"
  | "name_taken"
  | "rate_limited"
  | "message_too_long"
  | "empty_message"
  | "discord_auth_failed";

export type StreamStats = {
  viewers: number;
  startedAtMs: number | null;
};

export type ViewerCallbacks = {
  onAutoMuted?: () => void;
  onOpen?: (open: boolean) => void;
  onHistory?: (messages: ChatMessage[]) => void;
  onMessage?: (msg: ChatMessage) => void;
  onUsers?: (users: string[]) => void;
  onUsersDelta?: (joined: string[], left: string[]) => void;
  onError?: (code: ChatErrorCode, retryAfterMs?: number) => void;
  onStats?: (stats: StreamStats | null) => void;
};

export type ViewerController = {
  play: () => void;
  pause: () => void;
  sendChat: (payload: {
    text: string;
    guest?: string;
    discordToken?: string;
  }) => boolean;
  identifyChat: (
    payload: { guest?: string; discordToken?: string } | null,
  ) => boolean;
  destroy: () => void;
};

export function startViewer(
  videoEl: HTMLVideoElement,
  setState: (state: ViewerState) => void,
  setPaused: (paused: boolean) => void,
  callbacks?: ViewerCallbacks,
): ViewerController {
  const onHashChange = () => location.reload();
  const onVideoError = () =>
    console.error("[Video] Playback error:", videoEl.error);

  window.addEventListener("hashchange", onHashChange);
  videoEl.addEventListener("error", onVideoError);

  const token = location.hash.slice(1);
  if (!token) {
    console.warn("[State] init -> invalid (missing #<token>)");
    setState("invalid");
    return {
      play: () => {},
      pause: () => {},
      sendChat: () => false,
      identifyChat: () => false,
      destroy: () => {
        window.removeEventListener("hashchange", onHashChange);
        videoEl.removeEventListener("error", onVideoError);
      },
    };
  }

  const isBackgroundHidden = () =>
    document.hidden && document.pictureInPictureElement !== videoEl;
  const viewerId = getOrCreateViewerId();
  let destroyed = false;
  let state: ViewerState | null = null;
  let userPaused = false;
  let bgVideoPaused = isBackgroundHidden();
  let relayVideo = false;
  let bgTimer: ReturnType<typeof setTimeout> | undefined;
  let playAttempt = 0;
  let gen = 0;
  let activePc: RTCPeerConnection | null = null;
  let activeChatDc: RTCDataChannel | null = null;
  let activePlayerDc: RTCDataChannel | null = null;
  let streamStartedAtMs: number | null = null;
  let mqttClient: mqtt.MqttClient | null = null;
  let activeAnswerTopic: string | null = null;
  let onMqttConnected: (() => void) | null = null;
  let onAnswerMessage: ((topic: string, payload: Buffer) => void) | null = null;
  let statsTimer: ReturnType<typeof setTimeout> | undefined;
  let phaseTimer: ReturnType<typeof setTimeout> | undefined;
  let cancelGather: (() => void) | null = null;
  let cancelResumeWait: (() => void) | null = null;

  const MAX_SEEN_EVENT_IVS = 512;
  const seenEventIvs = new Set<string>();
  let streamId = "";
  let eventsTopic = "";
  let aesKey: CryptoKey | null = null;

  const transition = (next: ViewerState, reason?: string) => {
    const prev = state ?? "init";
    console.info(`[State] ${prev} -> ${next}${reason ? ` (${reason})` : ""}`);
    state = next;
    setState(next);
  };

  const transportInfo = (pc: RTCPeerConnection) => {
    const dtls =
      pc.getTransceivers()[0]?.receiver?.transport?.state ?? "unknown";
    return `ice=${pc.iceConnectionState}, dtls=${dtls}, online=${navigator.onLine}`;
  };

  const clearBgTimer = () => {
    clearTimeout(bgTimer);
    bgTimer = undefined;
  };

  const clearResumeWait = () => {
    cancelResumeWait?.();
    cancelResumeWait = null;
  };

  const waitForResumeFrame = (myGen: number) => {
    const finish = () => {
      clearResumeWait();
      if (gen !== myGen || destroyed || state !== "buffering" || userPaused) {
        return;
      }
      transition("live");
      tryPlay();
    };
    if (
      document.hidden ||
      videoEl.paused ||
      !("requestVideoFrameCallback" in videoEl)
    ) {
      finish();
      return;
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    let frameId: number | undefined;
    const cancel = () => {
      clearTimeout(timer);
      if (frameId !== undefined) {
        videoEl.cancelVideoFrameCallback(frameId);
      }
      if (cancelResumeWait === cancel) cancelResumeWait = null;
    };
    clearResumeWait();
    cancelResumeWait = cancel;
    timer = setTimeout(finish, RESUME_FRAME_TIMEOUT_MS);
    frameId = videoEl.requestVideoFrameCallback(finish);
  };

  const clearTimers = () => {
    clearTimeout(statsTimer);
    statsTimer = undefined;
    clearTimeout(phaseTimer);
    phaseTimer = undefined;
    cancelGather?.();
    cancelGather = null;
    clearResumeWait();
  };

  const clearSignalingHooks = () => {
    onMqttConnected = null;
    onAnswerMessage = null;
    if (mqttClient && activeAnswerTopic) {
      const topic = activeAnswerTopic;
      activeAnswerTopic = null;
      mqttClient.unsubscribe(topic);
    }
  };

  const closeMqtt = () => {
    clearSignalingHooks();
    if (!mqttClient) return;
    const c = mqttClient;
    mqttClient = null;
    c.removeAllListeners();
    c.on("error", () => {});
    c.end(true);
  };

  const ensureMqtt = () => {
    if (mqttClient) return mqttClient;
    const c = mqtt.connect(MQTT_URL, { reconnectPeriod: 2000 });
    mqttClient = c;
    c.on("connect", () => {
      if (mqttClient !== c || destroyed) return;
      c.subscribe(eventsTopic, (err) => {
        if (mqttClient !== c || destroyed) return;
        if (err) {
          console.warn("[MQTT] Events subscribe failed:", err.message);
        } else {
          console.info("[MQTT] Connected");
        }
      });
      if (isStandby(state)) {
        void connect("mqtt-reconnect");
        return;
      }
      onMqttConnected?.();
    });
    c.on("message", async (topic, payload) => {
      if (mqttClient !== c || destroyed) return;
      if (topic === eventsTopic) {
        if (!aesKey) return;
        try {
          const { iv, data } = JSON.parse(payload.toString()) as {
            iv?: string;
            data?: string;
          };
          if (!iv || !data || seenEventIvs.has(iv)) return;
          const decrypted = await crypto.subtle.decrypt(
            { name: "AES-GCM", iv: fromBase64Url(iv) },
            aesKey,
            fromBase64Url(data),
          );
          if (mqttClient !== c || destroyed) return;
          if (seenEventIvs.size >= MAX_SEEN_EVENT_IVS) {
            const oldest = seenEventIvs.values().next().value;
            if (oldest !== undefined) seenEventIvs.delete(oldest);
          }
          seenEventIvs.add(iv);
          const { type } = JSON.parse(new TextDecoder().decode(decrypted)) as {
            type?: string;
          };
          if (type === "start") {
            void connect("event:start");
          } else if (type === "stop") {
            waitForStream("event:stop");
          }
        } catch {
          console.warn("[MQTT] Ignored invalid event");
        }
        return;
      }
      onAnswerMessage?.(topic, payload);
    });
    c.on("error", (err) => {
      if (mqttClient !== c || destroyed) return;
      console.warn("[MQTT] Error:", err.message);
    });
    c.on("offline", () => {
      if (mqttClient !== c || destroyed) return;
      console.warn("[MQTT] Offline");
    });
    return c;
  };

  const closePc = () => {
    playAttempt++;
    relayVideo = false;
    clearResumeWait();
    if (activePlayerDc) {
      const dc = activePlayerDc;
      activePlayerDc = null;
      dc.onopen = null;
      dc.onclose = null;
      dc.onmessage = null;
      dc.close();
      streamStartedAtMs = null;
      callbacks?.onStats?.(null);
    }
    if (activeChatDc) {
      const dc = activeChatDc;
      activeChatDc = null;
      dc.onopen = null;
      dc.onclose = null;
      dc.onmessage = null;
      dc.close();
      callbacks?.onOpen?.(false);
    }
    const stream = videoEl.srcObject as MediaStream | null;
    if (stream) {
      for (const track of stream.getTracks()) {
        track.stop();
      }
    }
    if (!activePc) return;
    const pc = activePc;
    activePc = null;
    pc.onconnectionstatechange = null;
    pc.oniceconnectionstatechange = null;
    pc.onicegatheringstatechange = null;
    pc.onicecandidateerror = null;
    pc.ontrack = null;
    pc.close();
  };

  const setUserPaused = (next: boolean) => {
    if (userPaused === next) return;
    userPaused = next;
    setPaused(next);
  };

  const desiredMedia = () => ({
    video: !userPaused && !bgVideoPaused,
    audio: !userPaused,
  });

  const sendMediaState = () => {
    if (!activePlayerDc || activePlayerDc.readyState !== "open") return;
    const media = desiredMedia();
    try {
      activePlayerDc.send(JSON.stringify(media));
    } catch {
      return;
    }
    if (
      media.video &&
      !relayVideo &&
      state === "live" &&
      activePc?.connectionState === "connected"
    ) {
      transition("buffering", "resume");
    }
    relayVideo = media.video;
  };

  const playVideo = async () => {
    const attempt = ++playAttempt;
    try {
      await videoEl.play();
    } catch (err: unknown) {
      if (attempt !== playAttempt || destroyed) return;
      if (
        err instanceof DOMException &&
        err.name === "NotAllowedError" &&
        !videoEl.muted
      ) {
        videoEl.muted = true;
        try {
          await videoEl.play();
          if (attempt === playAttempt && !destroyed) {
            callbacks?.onAutoMuted?.();
          }
          return;
        } catch (retryErr: unknown) {
          if (attempt !== playAttempt || destroyed) return;
          videoEl.muted = false;
          err = retryErr;
        }
      }
      console.warn("[Video] Play failed:", err);
      if (videoEl.paused && !userPaused && !isBackgroundHidden()) pause();
    }
  };

  const tryPlay = () => {
    if (
      userPaused ||
      state === "buffering" ||
      !videoEl.paused ||
      !videoEl.srcObject ||
      activePc?.connectionState !== "connected"
    ) {
      return;
    }
    void playVideo();
  };

  const pause = () => {
    if (destroyed || state === "invalid" || userPaused) return;
    clearBgTimer();
    clearResumeWait();
    playAttempt++;
    setUserPaused(true);
    videoEl.pause();
    sendMediaState();
    if (state === "buffering") {
      transition("live", "paused");
    }
  };

  const play = () => {
    if (destroyed || state === "invalid") return;
    const wasUserPaused = userPaused;
    clearBgTimer();
    bgVideoPaused = isBackgroundHidden();
    if (isStandby(state)) {
      setUserPaused(false);
      void connect("play");
      return;
    }
    const connected = activePc?.connectionState === "connected";
    userPaused = false;
    sendMediaState();
    if (wasUserPaused) {
      setPaused(false);
    }
    if ((wasUserPaused || connected) && videoEl.paused && videoEl.srcObject) {
      void playVideo();
    }
  };

  const waitForStream = (
    reason: string,
    nextState: StandbyState = "waiting",
  ) => {
    if (destroyed || !aesKey) return;
    gen++;
    clearTimers();
    clearSignalingHooks();
    closePc();
    transition(nextState, reason);
    ensureMqtt();
  };

  const connect = async (reason?: string) => {
    if (destroyed || !aesKey) return;
    if (navigator.onLine === false) {
      gen++;
      clearTimers();
      clearSignalingHooks();
      closePc();
      transition("no-internet", reason ?? "network-offline");
      ensureMqtt();
      return;
    }
    const key = aesKey;
    const myGen = ++gen;
    clearTimers();
    clearSignalingHooks();
    closePc();
    transition("connecting", reason);

    const pc = new RTCPeerConnection({
      iceServers: [{ urls: "stun:stun.l.google.com:19302" }],
    });
    activePc = pc;
    const mediaStream = new MediaStream();

    pc.ontrack = (e) => {
      if (gen !== myGen) return;
      mediaStream.addTrack(e.track);
      if (videoEl.srcObject !== mediaStream) {
        videoEl.srcObject = mediaStream;
        tryPlay();
      }
    };

    const startedAtMs = performance.now();
    const prevRtp = new Map<string, PrevRtp>();
    const startRtp = new Map<string, { ts: number; bytes: number }>();
    let videoPeakKbps = 0;
    let rttSumMs = 0;
    let rttSamples = 0;
    let videoCodec: string | null = null;
    let audioCodec: string | null = null;
    let playoutDelayMs: number | null = null;

    const logMetrics = async (label = "[Metrics]") => {
      const report = await pc.getStats();
      const uptimeSec = Math.round((performance.now() - startedAtMs) / 1000);

      let selectedPairId: string | undefined;
      let fallbackPair:
        (RTCIceCandidatePairStats & Record<string, unknown>) | undefined;
      for (const s of report.values()) {
        if (s.type === "transport") {
          const id = (s as { selectedCandidatePairId?: string })
            .selectedCandidatePairId;
          if (id) selectedPairId = id;
        } else if (s.type === "candidate-pair") {
          const cp = s as RTCIceCandidatePairStats & Record<string, unknown>;
          const isSelected = Boolean(cp.selected || cp.nominated);
          const prevSelected = Boolean(
            fallbackPair?.selected || fallbackPair?.nominated,
          );
          if (
            !prevSelected &&
            (isSelected || (!fallbackPair && cp.state === "succeeded"))
          ) {
            fallbackPair = cp;
          }
        }
      }

      const pair =
        (selectedPairId
          ? (report.get(selectedPairId) as
              (RTCIceCandidatePairStats & Record<string, unknown>) | undefined)
          : undefined) ?? fallbackPair;

      let localCandidate = "-";
      let remoteCandidate = "-";
      let protocol = "-";
      let currentRttMs: number | null = null;
      let avgRttMs: number | null = null;
      let oneWayPingMs: number | null = null;

      if (pair) {
        const local = report.get(pair.localCandidateId) as
          Record<string, unknown> | undefined;
        const remote = report.get(pair.remoteCandidateId) as
          Record<string, unknown> | undefined;
        if (local) {
          localCandidate = `${local.address ?? local.ip}:${local.port} (${local.candidateType})`;
          protocol = (local.protocol as string | undefined) ?? "-";
        }
        if (remote) {
          remoteCandidate = `${remote.address ?? remote.ip}:${remote.port} (${remote.candidateType})`;
        }
        currentRttMs =
          pair.currentRoundTripTime != null
            ? Math.round(pair.currentRoundTripTime * 1000)
            : null;
        if (currentRttMs != null) {
          rttSumMs += currentRttMs;
          rttSamples++;
        }
        const rttMeasurements =
          (pair.roundTripTimeMeasurements as number | undefined) ?? 0;
        const totalRttSec =
          (pair.totalRoundTripTime as number | undefined) ?? 0;
        avgRttMs =
          rttMeasurements > 0
            ? Math.round((totalRttSec / rttMeasurements) * 1000)
            : rttSamples > 0
              ? Math.round(rttSumMs / rttSamples)
              : currentRttMs;
        oneWayPingMs =
          currentRttMs != null ? Math.round(currentRttMs / 2) : null;
      }

      const oneWayMs = oneWayPingMs ?? 0;
      let videoLine = "  video -";
      let audioLine = "  audio -";

      for (const s of report.values()) {
        if (s.type === "media-playout") {
          const p = s as unknown as Record<string, unknown>;
          const totalDelay = (p.totalPlayoutDelay as number | undefined) ?? 0;
          const totalSamples = (p.totalSamplesCount as number | undefined) ?? 0;
          const prev = prevRtp.get(s.id);
          const dSamples = prev
            ? totalSamples - prev.playoutSamples
            : totalSamples;
          const dDelay = prev ? totalDelay - prev.playoutDelay : totalDelay;
          playoutDelayMs =
            dSamples > 0 ? Math.round((dDelay / dSamples) * 1000) : null;
          prevRtp.set(s.id, {
            ts: s.timestamp,
            bytes: 0,
            packets: 0,
            jbDelay: 0,
            jbTarget: 0,
            jbEmitted: 0,
            decodeTime: 0,
            processingDelay: 0,
            framesDecoded: 0,
            assemblyTime: 0,
            framesAssembled: 0,
            playoutDelay: totalDelay,
            playoutSamples: totalSamples,
          });
        } else if (s.type === "inbound-rtp") {
          const r = s as RTCInboundRtpStreamStats & Record<string, unknown>;
          const bytes = r.bytesReceived ?? 0;
          const packets = r.packetsReceived ?? 0;
          const prev = prevRtp.get(r.id);
          const first = startRtp.get(r.id) ?? { ts: r.timestamp, bytes };
          if (!startRtp.has(r.id)) startRtp.set(r.id, first);

          const dtSec = prev ? (r.timestamp - prev.ts) / 1000 : 0;
          const totalSec = (r.timestamp - first.ts) / 1000;
          const kbps =
            dtSec > 0
              ? Math.round(((bytes - prev!.bytes) * 8) / dtSec / 1000)
              : 0;
          const pps =
            dtSec > 0 ? Math.round((packets - prev!.packets) / dtSec) : 0;
          const avgKbps =
            totalSec > 0
              ? Math.round(((bytes - first.bytes) * 8) / totalSec / 1000)
              : kbps;

          const jbDelay = (r.jitterBufferDelay as number | undefined) ?? 0;
          const jbTarget =
            (r.jitterBufferTargetDelay as number | undefined) ?? 0;
          const jbEmitted =
            (r.jitterBufferEmittedCount as number | undefined) ?? 0;
          const decodeTime = (r.totalDecodeTime as number | undefined) ?? 0;
          const processingDelay =
            (r.totalProcessingDelay as number | undefined) ?? 0;
          const framesDecoded = r.framesDecoded ?? 0;
          const assemblyTime = (r.totalAssemblyTime as number | undefined) ?? 0;
          const framesAssembled =
            (r.framesAssembledFromMultiplePackets as number | undefined) ?? 0;

          const dEmitted = prev ? jbEmitted - prev.jbEmitted : jbEmitted;
          const dDecoded = prev
            ? framesDecoded - prev.framesDecoded
            : framesDecoded;
          const dAssembled = prev
            ? framesAssembled - prev.framesAssembled
            : framesAssembled;

          const jitterMs = Math.round((r.jitter ?? 0) * 1000);
          const jitterBufferMs =
            dEmitted > 0
              ? Math.round(((jbDelay - (prev?.jbDelay ?? 0)) / dEmitted) * 1000)
              : jbEmitted > 0
                ? Math.round((jbDelay / jbEmitted) * 1000)
                : 0;
          const jitterBufferTargetMs =
            dEmitted > 0
              ? Math.round(
                  ((jbTarget - (prev?.jbTarget ?? 0)) / dEmitted) * 1000,
                )
              : jbEmitted > 0
                ? Math.round((jbTarget / jbEmitted) * 1000)
                : 0;

          prevRtp.set(r.id, {
            ts: r.timestamp,
            bytes,
            packets,
            jbDelay,
            jbTarget,
            jbEmitted,
            decodeTime,
            processingDelay,
            framesDecoded,
            assemblyTime,
            framesAssembled,
            playoutDelay: 0,
            playoutSamples: 0,
          });

          const codecStat = r.codecId
            ? (report.get(r.codecId) as { mimeType?: string } | undefined)
            : undefined;

          if (r.kind === "video") {
            const decodeMs =
              dDecoded > 0
                ? Math.round(
                    ((decodeTime - (prev?.decodeTime ?? 0)) / dDecoded) * 1000,
                  )
                : framesDecoded > 0
                  ? Math.round((decodeTime / framesDecoded) * 1000)
                  : 0;
            const processingMs =
              dDecoded > 0
                ? Math.round(
                    ((processingDelay - (prev?.processingDelay ?? 0)) /
                      dDecoded) *
                      1000,
                  )
                : framesDecoded > 0
                  ? Math.round((processingDelay / framesDecoded) * 1000)
                  : 0;
            const assemblyMs =
              dAssembled > 0
                ? Math.round(
                    ((assemblyTime - (prev?.assemblyTime ?? 0)) / dAssembled) *
                      1000,
                  )
                : framesAssembled > 0
                  ? Math.round((assemblyTime / framesAssembled) * 1000)
                  : 0;
            const pipelineMs =
              processingMs > 0
                ? processingMs
                : jitterBufferMs + assemblyMs + decodeMs;

            videoCodec = codecStat?.mimeType ?? videoCodec;
            videoPeakKbps = Math.max(videoPeakKbps, kbps);
            const width = r.frameWidth ?? videoEl.videoWidth;
            const height = r.frameHeight ?? videoEl.videoHeight;
            const fps =
              r.framesPerSecond != null
                ? Math.round(r.framesPerSecond)
                : dtSec > 0
                  ? Math.round(dDecoded / dtSec)
                  : 0;
            const decoder =
              (r.decoderImplementation as string | undefined) ?? "-";
            const hw = r.powerEfficientDecoder as boolean | undefined;
            const freezeSec = Number(
              ((r.totalFreezesDuration as number | undefined) ?? 0).toFixed(2),
            );

            videoLine = `  video ${videoCodec ?? "-"} (${decoder}${hw != null ? ` hw=${hw}` : ""}) ${width}x${height}@${fps}fps | rate=${kbps}kbps (avg=${avgKbps} peak=${videoPeakKbps}) ${pps}pps | e2e=${oneWayMs + pipelineMs}ms (jb=${jitterBufferMs}ms target=${jitterBufferTargetMs}ms dec=${decodeMs}ms proc=${processingMs}ms jitter=${jitterMs}ms) | dec=${framesDecoded} key=${r.keyFramesDecoded ?? 0} drop=${r.framesDropped ?? 0} lost=${r.packetsLost ?? 0} rtx=${(r.retransmittedPacketsReceived as number | undefined) ?? 0} freeze=${(r.freezeCount as number | undefined) ?? 0} (${freezeSec}s) nack=${r.nackCount ?? 0} pli=${r.pliCount ?? 0}`;
          } else if (r.kind === "audio") {
            audioCodec = codecStat?.mimeType ?? audioCodec;
            const e2e = oneWayMs + jitterBufferMs + (playoutDelayMs ?? 0);
            audioLine = `  audio ${audioCodec ?? "-"} | rate=${kbps}kbps ${pps}pps | e2e=${e2e}ms (jb=${jitterBufferMs}ms jitter=${jitterMs}ms) | lost=${r.packetsLost ?? 0}`;
          }
        }
      }

      console.info(
        [
          `${label} up=${uptimeSec}s [${pc.connectionState}/${pc.iceConnectionState}] rtt=${currentRttMs ?? "-"}ms (avg=${avgRttMs ?? "-"}ms ping=${oneWayPingMs ?? "-"}ms) ${protocol} ${localCandidate} -> ${remoteCandidate}`,
          videoLine,
          audioLine,
        ].join("\n"),
      );
    };

    const scheduleStats = () => {
      statsTimer = setTimeout(async () => {
        if (gen !== myGen || pc.connectionState !== "connected") return;
        await logMetrics("[Metrics]");
        if (gen === myGen && pc.connectionState === "connected") {
          scheduleStats();
        }
      }, nextMetricsDelay());
    };

    let wasLive = false;
    let failing = false;
    const handleConnectionLost = async (trigger: string) => {
      if (gen !== myGen || failing) return;
      failing = true;
      const reason = `${trigger}; ${transportInfo(pc)}`;
      clearTimeout(statsTimer);
      statsTimer = undefined;
      try {
        await logMetrics("[Metrics] Final");
      } catch {}
      if (gen !== myGen) return;
      if (wasLive && navigator.onLine !== false) {
        void connect(reason);
      } else {
        waitForStream(
          reason,
          navigator.onLine === false ? "no-internet" : "unreachable",
        );
      }
    };

    pc.onicecandidateerror = (e) => {
      if (gen !== myGen) return;
      const err = e as RTCPeerConnectionIceErrorEvent;
      console.warn(
        "[ICE] Candidate error:",
        err.url,
        err.errorCode,
        err.errorText,
      );
    };

    pc.oniceconnectionstatechange = () => {
      if (gen !== myGen) return;
      if (pc.iceConnectionState === "failed") {
        void handleConnectionLost("ice-failed");
      }
    };

    pc.onconnectionstatechange = () => {
      if (gen !== myGen) return;
      const s = pc.connectionState;

      if (s === "connected") {
        wasLive = true;
        clearTimeout(phaseTimer);
        phaseTimer = undefined;
        if (state !== "live" && state !== "buffering") {
          transition("live");
        }
        tryPlay();
        if (!statsTimer) scheduleStats();
      } else if (s === "disconnected") {
        clearTimeout(phaseTimer);
        phaseTimer = setTimeout(() => {
          if (gen !== myGen || pc.connectionState !== "disconnected") return;
          clearTimeout(statsTimer);
          statsTimer = undefined;
          transition("disconnected", transportInfo(pc));
          phaseTimer = setTimeout(() => {
            if (gen !== myGen || pc.connectionState !== "disconnected") return;
            void handleConnectionLost("disconnected-timeout");
          }, DISCONNECT_GRACE_MS - DISCONNECT_UI_DELAY_MS);
        }, DISCONNECT_UI_DELAY_MS);
      } else if (s === "failed" || s === "closed") {
        void handleConnectionLost(`connection-${s}`);
      }
    };

    try {
      pc.addTransceiver("video", { direction: "recvonly" });
      pc.addTransceiver("audio", { direction: "recvonly" });
      const playerDc = pc.createDataChannel("player");
      activePlayerDc = playerDc;
      playerDc.onopen = () => {
        if (gen !== myGen || activePlayerDc !== playerDc) return;
        sendMediaState();
      };
      playerDc.onclose = () => {
        if (activePlayerDc === playerDc) {
          activePlayerDc = null;
          streamStartedAtMs = null;
          callbacks?.onStats?.(null);
          if (state === "buffering") {
            transition("live", "channel-closed");
          }
        }
      };
      playerDc.onmessage = (ev) => {
        if (gen !== myGen || typeof ev.data !== "string") return;
        try {
          const pkt = JSON.parse(ev.data) as {
            resumed?: boolean;
            viewers?: number;
            uptimeMs?: number;
          };
          if (pkt.resumed && state === "buffering" && !userPaused) {
            waitForResumeFrame(myGen);
          }
          if (typeof pkt.viewers === "number") {
            if (
              typeof pkt.uptimeMs === "number" &&
              Number.isFinite(pkt.uptimeMs)
            ) {
              const candidate = Date.now() - Math.max(0, pkt.uptimeMs);
              if (
                streamStartedAtMs === null ||
                Math.abs(candidate - streamStartedAtMs) > 2000
              ) {
                streamStartedAtMs = candidate;
              }
            } else {
              streamStartedAtMs = null;
            }
            callbacks?.onStats?.({
              viewers: pkt.viewers,
              startedAtMs: streamStartedAtMs,
            });
          }
        } catch {}
      };
      const dc = pc.createDataChannel("chat");
      activeChatDc = dc;
      dc.onopen = () => {
        if (gen !== myGen || activeChatDc !== dc) return;
        callbacks?.onOpen?.(true);
      };
      dc.onclose = () => {
        if (activeChatDc === dc) {
          activeChatDc = null;
          callbacks?.onOpen?.(false);
        }
      };
      dc.onmessage = (ev) => {
        if (gen !== myGen || typeof ev.data !== "string") return;
        try {
          const pkt = JSON.parse(ev.data) as {
            type?: string;
            messages?: ChatMessage[];
            users?: unknown[];
            joined?: unknown[];
            left?: unknown[];
            id?: number;
            name?: string;
            discordId?: string;
            text?: string;
            ts?: number;
            code?: ChatErrorCode;
            retryAfterMs?: number;
          };
          if (pkt.type === "history" && Array.isArray(pkt.messages)) {
            callbacks?.onHistory?.(pkt.messages);
          } else if (
            pkt.type === "msg" &&
            typeof pkt.id === "number" &&
            typeof pkt.name === "string" &&
            typeof pkt.text === "string" &&
            typeof pkt.ts === "number"
          ) {
            callbacks?.onMessage?.({
              id: pkt.id,
              name: pkt.name,
              discordId: pkt.discordId,
              text: pkt.text,
              ts: pkt.ts,
            });
          } else if (pkt.type === "users" && Array.isArray(pkt.users)) {
            callbacks?.onUsers?.(
              pkt.users.filter((u): u is string => typeof u === "string"),
            );
          } else if (pkt.type === "users_delta") {
            const joined = Array.isArray(pkt.joined)
              ? pkt.joined.filter((u): u is string => typeof u === "string")
              : [];
            const left = Array.isArray(pkt.left)
              ? pkt.left.filter((u): u is string => typeof u === "string")
              : [];
            if (joined.length > 0 || left.length > 0) {
              callbacks?.onUsersDelta?.(joined, left);
            }
          } else if (pkt.type === "error" && pkt.code) {
            callbacks?.onError?.(pkt.code, pkt.retryAfterMs);
          }
        } catch {}
      };
      const gatherStartMs = performance.now();
      await pc.setLocalDescription(await pc.createOffer());
      if (gen !== myGen) return;

      let gatherTimedOut = false;
      if (pc.iceGatheringState !== "complete") {
        await new Promise<void>((resolve) => {
          const finish = () => {
            clearTimeout(timer);
            pc.onicegatheringstatechange = null;
            if (cancelGather === finish) cancelGather = null;
            resolve();
          };
          const timer = setTimeout(() => {
            gatherTimedOut = true;
            finish();
          }, ICE_GATHER_TIMEOUT_MS);
          cancelGather = finish;
          pc.onicegatheringstatechange = () => {
            if (pc.iceGatheringState === "complete" || gen !== myGen) {
              finish();
            }
          };
        });
        if (gen !== myGen) return;
      }
      console.info(
        `[ICE] Gathered in ${Math.round(performance.now() - gatherStartMs)}ms (${gatherTimedOut ? "timeout" : pc.iceGatheringState})`,
      );
    } catch (err) {
      if (gen !== myGen) return;
      waitForStream(
        `offer-failed: ${err instanceof Error ? err.message : String(err)}`,
        "stream-error",
      );
      return;
    }

    const client = ensureMqtt();
    const answerTopic = `stream/${streamId}/answer/${viewerId}`;
    let offerSent = false;
    let offerPublishedAtMs: number | null = null;
    let answerApplied = false;

    phaseTimer = setTimeout(() => {
      if (gen !== myGen) return;
      waitForStream(
        `signaling-timeout; mqtt=${client.connected}, offerSent=${offerPublishedAtMs != null}, online=${navigator.onLine}`,
        navigator.onLine === false
          ? "no-internet"
          : !client.connected
            ? "unreachable"
            : "waiting",
      );
    }, OFFER_TIMEOUT_MS);

    onAnswerMessage = async (topic, payload) => {
      if (topic !== answerTopic || gen !== myGen || answerApplied) return;
      try {
        const { iv, data } = JSON.parse(payload.toString());
        const decrypted = await crypto.subtle.decrypt(
          { name: "AES-GCM", iv: fromBase64Url(iv) },
          key,
          fromBase64Url(data),
        );
        if (gen !== myGen || answerApplied) return;
        const { sdp: answerSdp } = JSON.parse(
          new TextDecoder().decode(decrypted),
        );

        answerApplied = true;
        clearSignalingHooks();
        clearTimeout(phaseTimer);
        phaseTimer = setTimeout(() => {
          if (gen !== myGen || pc.connectionState === "connected") return;
          waitForStream(
            `handshake-timeout; ${transportInfo(pc)}`,
            navigator.onLine === false ? "no-internet" : "timed-out",
          );
        }, HANDSHAKE_TIMEOUT_MS);

        const rttNote =
          offerPublishedAtMs != null
            ? ` in ${Math.round(performance.now() - offerPublishedAtMs)}ms`
            : "";
        console.info(`[MQTT] Answer received${rttNote}`);
        await pc.setRemoteDescription({ type: "answer", sdp: answerSdp });
      } catch (err) {
        if (gen !== myGen) return;
        if (answerApplied) {
          waitForStream(
            `answer-failed: ${err instanceof Error ? err.message : String(err)}`,
            "stream-error",
          );
        } else {
          console.warn("[MQTT] Ignored invalid answer:", err);
        }
      }
    };

    const sendOffer = () => {
      if (gen !== myGen || offerSent) return;
      offerSent = true;
      activeAnswerTopic = answerTopic;
      client.subscribe(answerTopic, async (err) => {
        if (gen !== myGen) return;
        if (err) {
          waitForStream(
            `subscribe-failed: ${err.message}`,
            navigator.onLine === false ? "no-internet" : "unreachable",
          );
          return;
        }
        try {
          const iv = crypto.getRandomValues(new Uint8Array(12));
          const media = desiredMedia();
          relayVideo = media.video;
          const cipher = await crypto.subtle.encrypt(
            { name: "AES-GCM", iv },
            key,
            new TextEncoder().encode(
              JSON.stringify({
                ts: Date.now(),
                sdp: pc.localDescription!.sdp,
                ...media,
              }),
            ),
          );
          if (gen !== myGen) return;
          offerPublishedAtMs = performance.now();
          client.publish(
            `stream/${streamId}/offer`,
            JSON.stringify({
              viewerId,
              iv: toBase64Url(iv),
              data: toBase64Url(new Uint8Array(cipher)),
            }),
          );
          console.info(`[MQTT] Offer published (${viewerId.slice(0, 6)})`);
        } catch (encErr) {
          if (gen !== myGen) return;
          waitForStream(
            `publish-failed: ${encErr instanceof Error ? encErr.message : String(encErr)}`,
            navigator.onLine === false ? "no-internet" : "unreachable",
          );
        }
      });
    };

    if (client.connected) {
      sendOffer();
    } else {
      onMqttConnected = sendOffer;
    }
  };

  const onPause = () => {
    if (
      !videoEl.paused ||
      userPaused ||
      (state !== "live" && state !== "buffering")
    ) {
      return;
    }
    const stream = videoEl.srcObject as MediaStream | null;
    if (!stream?.getTracks().some((t) => t.readyState === "live")) return;
    pause();
  };

  const onPlay = () => {
    if (userPaused) {
      play();
    }
  };

  const onOnline = () => {
    if (isStandby(state)) {
      void connect("online");
    } else {
      console.info(`[Network] Online (state=${state})`);
    }
  };

  const onOffline = () => {
    console.warn(`[Network] Offline (state=${state})`);
    if (state === "connecting" || state === "disconnected") {
      waitForStream("network-offline", "no-internet");
    } else if (isStandby(state) && state !== "no-internet") {
      transition("no-internet", "network-offline");
    }
  };

  const onPageHide = () => {
    gen++;
    clearTimers();
    clearBgTimer();
    closeMqtt();
    closePc();
  };

  const onPageShow = (e: PageTransitionEvent) => {
    if (e.persisted) {
      clearBgTimer();
      bgVideoPaused = isBackgroundHidden();
      void connect("bfcache");
    }
  };

  const onVisibilityChange = () => {
    if (destroyed || state === "invalid") return;
    if (isBackgroundHidden()) {
      if (!bgVideoPaused && !userPaused && bgTimer === undefined) {
        bgTimer = setTimeout(() => {
          bgTimer = undefined;
          if (
            destroyed ||
            state === "invalid" ||
            userPaused ||
            !isBackgroundHidden()
          ) {
            return;
          }
          clearResumeWait();
          bgVideoPaused = true;
          sendMediaState();
          if (state === "buffering") {
            transition("live", "background-paused");
          }
        }, BACKGROUND_VIDEO_PAUSE_MS);
      }
      return;
    }

    clearBgTimer();
    if (bgVideoPaused) {
      bgVideoPaused = false;
      if (!userPaused) {
        sendMediaState();
      }
    }
    tryPlay();
  };

  videoEl.addEventListener("pause", onPause);
  videoEl.addEventListener("play", onPlay);
  videoEl.addEventListener("leavepictureinpicture", onVisibilityChange);
  window.addEventListener("online", onOnline);
  window.addEventListener("offline", onOffline);
  window.addEventListener("pagehide", onPageHide);
  window.addEventListener("pageshow", onPageShow);
  document.addEventListener("visibilitychange", onVisibilityChange);

  const initGen = gen;
  void (async () => {
    const tokenBytes = new TextEncoder().encode(token);
    const hmacKey = await crypto.subtle.importKey(
      "raw",
      tokenBytes,
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["sign"],
    );
    streamId = toBase64Url(
      new Uint8Array(
        await crypto.subtle.sign(
          "HMAC",
          hmacKey,
          new TextEncoder().encode("stream-id"),
        ),
      ),
    );
    eventsTopic = `stream/${streamId}/events`;
    aesKey = await crypto.subtle.importKey(
      "raw",
      await crypto.subtle.digest("SHA-256", tokenBytes),
      { name: "AES-GCM" },
      false,
      ["encrypt", "decrypt"],
    );
    if (gen !== initGen) return;
    void connect();
  })();

  const sendChatPacket = (
    packet: Record<string, unknown>,
    identity?: { guest?: string; discordToken?: string },
  ): boolean => {
    if (!activeChatDc || activeChatDc.readyState !== "open") return false;
    try {
      activeChatDc.send(
        JSON.stringify({
          ...packet,
          ...(identity?.guest ? { guest: identity.guest } : {}),
          ...(identity?.discordToken
            ? { discordToken: identity.discordToken }
            : {}),
        }),
      );
      return true;
    } catch {
      return false;
    }
  };

  const sendChat: ViewerController["sendChat"] = (payload) =>
    sendChatPacket({ type: "msg", text: payload.text }, payload);

  const identifyChat: ViewerController["identifyChat"] = (payload) =>
    payload
      ? sendChatPacket({ type: "identify" }, payload)
      : sendChatPacket({ type: "unidentify" });

  return {
    play,
    pause,
    sendChat,
    identifyChat,
    destroy: () => {
      destroyed = true;
      gen++;
      clearTimers();
      clearBgTimer();
      closeMqtt();
      closePc();
      videoEl.srcObject = null;
      videoEl.removeEventListener("error", onVideoError);
      videoEl.removeEventListener("pause", onPause);
      videoEl.removeEventListener("play", onPlay);
      videoEl.removeEventListener("leavepictureinpicture", onVisibilityChange);
      window.removeEventListener("hashchange", onHashChange);
      window.removeEventListener("online", onOnline);
      window.removeEventListener("offline", onOffline);
      window.removeEventListener("pagehide", onPageHide);
      window.removeEventListener("pageshow", onPageShow);
      document.removeEventListener("visibilitychange", onVisibilityChange);
    },
  };
}
