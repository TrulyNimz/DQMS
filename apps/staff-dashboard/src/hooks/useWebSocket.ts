import { useEffect, useRef, useCallback } from "react";
import type { WebSocketMessage, WebSocketEventType } from "@dqms/shared-types";
import { useAuthStore } from "./useAuthStore";

type MessageHandler = (msg: WebSocketMessage) => void;

const WS_BASE = import.meta.env.VITE_WS_URL ?? "ws://localhost:8000";

export function useWebSocket(onMessage: MessageHandler) {
  const wsRef = useRef<WebSocket | null>(null);
  const reconnectTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const tokens = useAuthStore((s) => s.tokens);

  const connect = useCallback(() => {
    if (!tokens?.accessToken) return;

    const ws = new WebSocket(`${WS_BASE}/ws/staff?token=${tokens.accessToken}`);
    wsRef.current = ws;

    ws.onopen = () => {
      console.log("[WS] Connected");
      if (reconnectTimer.current) clearTimeout(reconnectTimer.current);
    };

    ws.onmessage = (event) => {
      try {
        const msg: WebSocketMessage = JSON.parse(event.data);
        onMessage(msg);
      } catch {
        console.warn("[WS] Failed to parse message", event.data);
      }
    };

    ws.onclose = () => {
      console.log("[WS] Disconnected — reconnecting in 3s");
      reconnectTimer.current = setTimeout(connect, 3000);
    };

    ws.onerror = (err) => {
      console.error("[WS] Error", err);
      ws.close();
    };
  }, [tokens?.accessToken, onMessage]);

  useEffect(() => {
    connect();
    return () => {
      wsRef.current?.close();
      if (reconnectTimer.current) clearTimeout(reconnectTimer.current);
    };
  }, [connect]);

  const send = useCallback((type: WebSocketEventType, payload: unknown) => {
    if (wsRef.current?.readyState === WebSocket.OPEN) {
      wsRef.current.send(JSON.stringify({ type, payload }));
    }
  }, []);

  return { send };
}
