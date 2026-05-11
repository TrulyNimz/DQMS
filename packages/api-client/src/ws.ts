export type WSEventType =
  | 'TOKEN_ISSUED'
  | 'TOKEN_POSITION'
  | 'TOKEN_ALMOST_READY'
  | 'TOKEN_CALLED'
  | 'TOKEN_NO_SHOW'
  | 'TOKEN_CANCELLED'
  | 'QUEUE_STATUS'
  | 'COUNTER_STATUS'
  | 'BROADCAST'

export interface WSMessage {
  type: WSEventType
  payload: Record<string, unknown>
  traceId?: string
}

export type WSHandler = (msg: WSMessage) => void

const WS_BASE = (typeof import.meta !== 'undefined' && (import.meta as any).env?.VITE_WS_BASE) ?? 'ws://localhost:8092/v1'

export function createStaffWS(onMessage: WSHandler): () => void {
  const token = localStorage.getItem('accessToken')
  return createWS(`${WS_BASE}/ws/staff?token=${token}`, onMessage)
}

export function createCustomerWS(
  params: { jwt?: string; tokenId?: string },
  onMessage: WSHandler
): () => void {
  const query = params.jwt ? `token=${params.jwt}` : `tokenId=${params.tokenId}`
  return createWS(`${WS_BASE}/ws/customer?${query}`, onMessage)
}

function createWS(url: string, onMessage: WSHandler): () => void {
  let ws: WebSocket | null = null
  let retryDelay = 1000
  let stopped = false

  function connect() {
    if (stopped) return
    ws = new WebSocket(url)

    ws.onmessage = (e) => {
      try {
        const msg: WSMessage = JSON.parse(e.data)
        onMessage(msg)
      } catch {
        // ignore malformed messages
      }
    }

    ws.onopen = () => { retryDelay = 1000 }

    ws.onclose = () => {
      if (!stopped) {
        setTimeout(connect, retryDelay)
        retryDelay = Math.min(retryDelay * 2, 30000)
      }
    }

    ws.onerror = () => ws?.close()
  }

  connect()
  return () => { stopped = true; ws?.close() }
}
