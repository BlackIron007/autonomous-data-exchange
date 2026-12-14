"use client";

import { useEffect, useRef, useState } from "react";
import { getErrorStatus, LiveEngineTransport } from "@/lib/transport/liveClient";
import { RunEvent, RunProgress, StudioTransport } from "@/types/studio";

export interface RunEventStreamOptions {
  onRunExpired?: () => void;
  onAuthError?: (status: 401 | 403) => void;
}

export function useRunEventStream(
  runId: string,
  transport: StudioTransport,
  options?: RunEventStreamOptions
) {
  const [events, setEvents] = useState<RunEvent[]>([]);
  const [liveProgress, setLiveProgress] = useState<RunProgress | null>(null);
  const [wsStatus, setWsStatus] = useState<"idle" | "connected" | "reconnecting">(
    "idle"
  );
  const lastSeqRef = useRef<number>(0);
  const seenSeqsRef = useRef<Set<number>>(new Set());
  const onRunExpiredRef = useRef(options?.onRunExpired);
  const onAuthErrorRef = useRef(options?.onAuthError);
  onRunExpiredRef.current = options?.onRunExpired;
  onAuthErrorRef.current = options?.onAuthError;

  useEffect(() => {
    let cancelled = false;
    let terminalStopped = false;
    lastSeqRef.current = 0;
    seenSeqsRef.current = new Set();
    setEvents([]);
    setLiveProgress(null);
    if (!runId) {
      setWsStatus("idle");
      return;
    }

    let socket: WebSocket | null = null;
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    let pollTimer: ReturnType<typeof setInterval> | null = null;
    let attempt = 0;

    const stopPolling = () => {
      if (pollTimer) {
        clearInterval(pollTimer);
        pollTimer = null;
      }
    };

    const haltStream = () => {
      terminalStopped = true;
      cancelled = true;
      stopPolling();
      if (reconnectTimer) {
        clearTimeout(reconnectTimer);
        reconnectTimer = null;
      }
      if (socket) {
        const s = socket;
        socket = null;
        s.onclose = null;
        s.close();
      }
      setWsStatus("idle");
    };

    const handleTerminalError = (err: unknown): boolean => {
      const status = getErrorStatus(err);
      if (status === 404) {
        if (!terminalStopped) {
          haltStream();
          onRunExpiredRef.current?.();
        }
        return true;
      }
      if (status === 401 || status === 403) {
        if (!terminalStopped) {
          haltStream();
          onAuthErrorRef.current?.(status);
        }
        return true;
      }
      return false;
    };

    const appendDeduped = (incoming: RunEvent[]) => {
      if (cancelled || terminalStopped || incoming.length === 0) return;
      const fresh: RunEvent[] = [];
      for (const ev of incoming) {
        if (ev.event_type === "PROGRESS_UPDATED") {
          setLiveProgress(ev.payload as unknown as RunProgress);
          continue;
        }
        if (!seenSeqsRef.current.has(ev.seq_no)) {
          seenSeqsRef.current.add(ev.seq_no);
          if (ev.seq_no > lastSeqRef.current) {
            lastSeqRef.current = ev.seq_no;
          }
          fresh.push(ev);
        }
      }
      if (fresh.length > 0) {
        setEvents((prev) => [...prev, ...fresh].sort((a, b) => a.seq_no - b.seq_no));
      }
    };

    if (typeof transport.subscribeEvents === "function") {
      setWsStatus("connected");
      void transport
        .getRunEvents(runId, 0)
        .then(appendDeduped)
        .catch((err) => {
          handleTerminalError(err);
        });
      const unsub = transport.subscribeEvents(runId, (ev) => {
        if (!terminalStopped && ev.run_id === runId) {
          appendDeduped([ev]);
        }
      });
      return () => {
        cancelled = true;
        unsub();
      };
    }

    if (!(transport instanceof LiveEngineTransport) || typeof WebSocket === "undefined") {
      void transport
        .getRunEvents(runId, 0)
        .then(appendDeduped)
        .catch((err) => {
          handleTerminalError(err);
        });
      return () => {
        cancelled = true;
      };
    }

    const startPolling = () => {
      if (pollTimer || cancelled || terminalStopped) return;
      pollTimer = setInterval(() => {
        if (!cancelled && !terminalStopped) {
          void transport
            .getRunEvents(runId, lastSeqRef.current)
            .then(appendDeduped)
            .catch((err) => {
              handleTerminalError(err);
            });
        }
      }, 2500);
    };

    const scheduleReconnect = () => {
      if (cancelled || terminalStopped) return;
      setWsStatus("reconnecting");
      startPolling();
      const delayMs = Math.min(5000, 300 * 2 ** attempt);
      attempt += 1;
      reconnectTimer = setTimeout(() => {
        void connect();
      }, delayMs);
    };

    const connect = async () => {
      if (cancelled || terminalStopped) return;
      const qs = new URLSearchParams({ since_seq: String(lastSeqRef.current) });
      try {
        if (typeof transport.issueWsTicket === "function") {
          const ticket = await transport.issueWsTicket(runId);
          if (cancelled || terminalStopped) return;
          qs.set("ticket", ticket);
        } else {
          if (transport.sessionId) {
            qs.set("session_id", transport.sessionId);
          }
          if (transport.token) {
            qs.set("token", transport.token);
          }
        }
      } catch (err) {
        if (handleTerminalError(err)) {
          return;
        }
        scheduleReconnect();
        return;
      }

      if (cancelled || terminalStopped) return;
      const wsUrl = `${transport.wsBaseUrl}/ws/runs/${encodeURIComponent(runId)}?${qs.toString()}`;
      socket = new WebSocket(wsUrl);

      socket.onopen = () => {
        if (cancelled || terminalStopped) return;
        attempt = 0;
        stopPolling();
        setWsStatus("connected");
      };

      socket.onmessage = (msg) => {
        try {
          const ev = JSON.parse(String(msg.data)) as RunEvent;
          appendDeduped([ev]);
        } catch {
          // ignore malformed frames
        }
      };

      socket.onclose = (ev) => {
        if (cancelled || terminalStopped) return;
        if (ev?.code === 4404) {
          haltStream();
          onRunExpiredRef.current?.();
          return;
        }
        if (ev?.code === 4401) {
          haltStream();
          onAuthErrorRef.current?.(401);
          return;
        }
        scheduleReconnect();
      };
    };

    // Fetch initial history once before opening WebSocket so 404/401/403 halts immediately.
    void transport
      .getRunEvents(runId, 0)
      .then((initial) => {
        appendDeduped(initial);
        if (!cancelled && !terminalStopped) {
          void connect();
        }
      })
      .catch((err) => {
        handleTerminalError(err);
      });

    return () => {
      cancelled = true;
      terminalStopped = true;
      stopPolling();
      if (reconnectTimer) clearTimeout(reconnectTimer);
      if (socket) {
        socket.onclose = null;
        socket.close();
      }
    };
  }, [runId, transport]);

  return { events, wsStatus, liveProgress, lastSeq: lastSeqRef.current };
}
