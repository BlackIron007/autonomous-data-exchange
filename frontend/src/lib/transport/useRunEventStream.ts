"use client";

import { useEffect, useRef, useState } from "react";
import { LiveEngineTransport } from "@/lib/transport/liveClient";
import { RunEvent, StudioTransport } from "@/types/studio";

export function useRunEventStream(runId: string, transport: StudioTransport) {
  const [events, setEvents] = useState<RunEvent[]>([]);
  const [wsStatus, setWsStatus] = useState<"idle" | "connected" | "reconnecting">(
    "idle"
  );
  const lastSeqRef = useRef<number>(0);
  const seenSeqsRef = useRef<Set<number>>(new Set());

  useEffect(() => {
    let cancelled = false;
    lastSeqRef.current = 0;
    seenSeqsRef.current = new Set();
    setEvents([]);
    if (!runId) {
      setWsStatus("idle");
      return;
    }

    const appendDeduped = (incoming: RunEvent[]) => {
      if (cancelled || incoming.length === 0) return;
      const fresh: RunEvent[] = [];
      for (const ev of incoming) {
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
      void transport.getRunEvents(runId, 0).then(appendDeduped).catch(() => {});
      const unsub = transport.subscribeEvents(runId, (ev) => {
        if (ev.run_id === runId) {
          appendDeduped([ev]);
        }
      });
      return () => {
        cancelled = true;
        unsub();
      };
    }

    void transport.getRunEvents(runId, 0).then(appendDeduped).catch(() => {});

    if (!(transport instanceof LiveEngineTransport) || typeof WebSocket === "undefined") {
      return () => {
        cancelled = true;
      };
    }

    let socket: WebSocket | null = null;
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    let pollTimer: ReturnType<typeof setInterval> | null = null;
    let attempt = 0;

    const startPolling = () => {
      if (pollTimer || cancelled) return;
      pollTimer = setInterval(() => {
        if (!cancelled) {
          void transport.getRunEvents(runId, lastSeqRef.current).then(appendDeduped).catch(() => {});
        }
      }, 2500);
    };

    const stopPolling = () => {
      if (pollTimer) {
        clearInterval(pollTimer);
        pollTimer = null;
      }
    };

    const scheduleReconnect = () => {
      if (cancelled) return;
      setWsStatus("reconnecting");
      startPolling();
      const delayMs = Math.min(5000, 300 * 2 ** attempt);
      attempt += 1;
      reconnectTimer = setTimeout(() => {
        void connect();
      }, delayMs);
    };

    const connect = async () => {
      if (cancelled) return;
      const qs = new URLSearchParams({ since_seq: String(lastSeqRef.current) });
      try {
        if (typeof transport.issueWsTicket === "function") {
          const ticket = await transport.issueWsTicket(runId);
          if (cancelled) return;
          qs.set("ticket", ticket);
        } else {
          if (transport.sessionId) {
            qs.set("session_id", transport.sessionId);
          }
          if (transport.token) {
            qs.set("token", transport.token);
          }
        }
      } catch {
        scheduleReconnect();
        return;
      }

      if (cancelled) return;
      const wsUrl = `${transport.wsBaseUrl}/ws/runs/${encodeURIComponent(runId)}?${qs.toString()}`;
      socket = new WebSocket(wsUrl);

      socket.onopen = () => {
        if (cancelled) return;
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

      socket.onclose = () => {
        scheduleReconnect();
      };
    };

    void connect();

    return () => {
      cancelled = true;
      stopPolling();
      if (reconnectTimer) clearTimeout(reconnectTimer);
      if (socket) socket.close();
    };
  }, [runId, transport]);

  return { events, wsStatus, lastSeq: lastSeqRef.current };
}
