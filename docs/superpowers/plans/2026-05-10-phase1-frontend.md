# Phase 1-D: Frontend Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Wire the Staff Agent Dashboard to real backend APIs, build the Customer Web App as a PWA, and extract shared packages (api-client, ui-components) used by both apps.

**Architecture:** `packages/api-client` is generated from `openapi.yaml` and imported by both apps. `packages/ui-components` holds shared React components. Staff Dashboard replaces mock data with live WebSocket + REST. Customer Web App is a new React 18 PWA with anonymous and OTP join flows.

**Tech Stack:** React 18, TypeScript, Vite, Tailwind CSS, Zustand, vite-plugin-pwa, openapi-typescript, Playwright (E2E)

**Prerequisite:** Plans A–C complete with all backend services running. `make dev-infra && make dev-backend` produces a working end-to-end system.

---

## File Map

```
packages/
├── api-client/
│   ├── package.json                  CREATE
│   ├── tsconfig.json                 CREATE
│   └── src/
│       ├── index.ts                  CREATE — generated types + typed fetch wrappers
│       └── ws.ts                     CREATE — typed WebSocket client
├── ui-components/
│   ├── package.json                  CREATE
│   ├── tsconfig.json                 CREATE
│   └── src/
│       ├── index.ts                  CREATE — barrel export
│       ├── TokenCard.tsx             CREATE
│       ├── QueueStatusBadge.tsx      CREATE
│       ├── EWTCountdown.tsx          CREATE
│       └── PriorityBadge.tsx         CREATE

apps/
├── staff-dashboard/                  EXISTS — wire up
│   └── src/
│       ├── hooks/useQueueStore.ts    MODIFY — replace mock with live data
│       ├── hooks/useCounterStore.ts  CREATE
│       ├── hooks/useWebSocket.ts     MODIFY — wire to real WS gateway
│       ├── utils/api.ts              MODIFY — add typed queue/token calls
│       └── pages/QueuePage.tsx       MODIFY — add priority badge, transfer modal
├── customer-web/                     CREATE — new PWA
│   ├── package.json
│   ├── vite.config.ts
│   ├── index.html
│   └── src/
│       ├── main.tsx
│       ├── App.tsx
│       ├── stores/
│       │   ├── useTokenStore.ts
│       │   ├── useQueueStore.ts
│       │   └── useAuthStore.ts
│       ├── pages/
│       │   ├── HomePage.tsx
│       │   ├── QueuePage.tsx
│       │   ├── TrackingPage.tsx
│       │   ├── VerifyPage.tsx
│       │   └── CancelledPage.tsx
│       └── hooks/
│           └── useWebSocket.ts
```

---

## Task 1: packages/api-client

**Files:**
- Create: `packages/api-client/package.json`
- Create: `packages/api-client/tsconfig.json`
- Create: `packages/api-client/src/index.ts`
- Create: `packages/api-client/src/ws.ts`

- [ ] **Create package.json**

Create `packages/api-client/package.json`:

```json
{
  "name": "@dqms/api-client",
  "version": "0.1.0",
  "type": "module",
  "main": "./src/index.ts",
  "exports": {
    ".": "./src/index.ts",
    "./ws": "./src/ws.ts"
  },
  "scripts": {
    "generate": "openapi-typescript ../../docs/api/openapi.yaml -o src/schema.d.ts"
  },
  "devDependencies": {
    "openapi-typescript": "^6.7.6",
    "typescript": "^5.4.5"
  }
}
```

- [ ] **Generate types from OpenAPI spec**

```bash
cd packages/api-client
pnpm install
pnpm generate
```

Expected: `src/schema.d.ts` created with typed paths from `openapi.yaml`.

- [ ] **Write typed API client**

Create `packages/api-client/src/index.ts`:

```typescript
const API_BASE = import.meta.env?.VITE_API_BASE ?? 'http://localhost:8000/v1'

interface ApiResponse<T> {
  success: boolean
  data: T
  meta?: { requestId: string; timestamp: string }
}

interface ApiError {
  success: false
  error: { code: string; message: string }
}

async function request<T>(
  path: string,
  options: RequestInit = {},
  retryOn401 = true
): Promise<T> {
  const token = localStorage.getItem('accessToken')
  const tenantId = localStorage.getItem('tenantId')
  const branchId = localStorage.getItem('branchId')

  const headers: HeadersInit = {
    'Content-Type': 'application/json',
    ...(token ? { Authorization: `Bearer ${token}` } : {}),
    ...(tenantId ? { 'X-Tenant-ID': tenantId } : {}),
    ...(branchId ? { 'X-Branch-ID': branchId } : {}),
    ...(options.headers ?? {}),
  }

  const res = await fetch(`${API_BASE}${path}`, { ...options, headers })

  if (res.status === 401 && retryOn401) {
    const refreshed = await refreshToken()
    if (refreshed) return request<T>(path, options, false)
    throw new Error('SESSION_EXPIRED')
  }

  const body: ApiResponse<T> | ApiError = await res.json()
  if (!body.success) throw new Error((body as ApiError).error.code)
  return (body as ApiResponse<T>).data
}

async function refreshToken(): Promise<boolean> {
  const rt = localStorage.getItem('refreshToken')
  if (!rt) return false
  try {
    const res = await fetch(`${API_BASE}/auth/refresh`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ refreshToken: rt }),
    })
    if (!res.ok) return false
    const { data } = await res.json()
    localStorage.setItem('accessToken', data.accessToken)
    localStorage.setItem('refreshToken', data.refreshToken)
    return true
  } catch {
    return false
  }
}

// ── Auth ────────────────────────────────────────────────────────────────────

export interface LoginResponse {
  accessToken: string
  refreshToken: string
  expiresIn: number
}

export const auth = {
  login: (email: string, password: string) =>
    request<LoginResponse>('/auth/login', {
      method: 'POST',
      body: JSON.stringify({ email, password }),
    }),

  sendOTP: (phone: string) =>
    request<{ message: string }>('/auth/otp/send', {
      method: 'POST',
      body: JSON.stringify({ phone }),
    }),

  verifyOTP: (phone: string, code: string) =>
    request<LoginResponse>('/auth/otp/verify', {
      method: 'POST',
      body: JSON.stringify({ phone, code }),
    }),
}

// ── Queue ────────────────────────────────────────────────────────────────────

export interface Token {
  id: string
  queueId: string
  branchId: string
  tenantId: string
  tokenNumber: string
  channel: string
  status: 'WAITING' | 'CALLED' | 'SERVING' | 'SERVED' | 'NO_SHOW' | 'CANCELLED'
  priorityScore: number
  customerRef?: string
  metadata?: Record<string, unknown>
  joinedAt: string
  calledAt?: string
  position?: number
  estimatedWaitMinutes?: number
}

export interface QueueStatus {
  waitingCount: number
  estimatedWaitMinutes: number
  isOpen: boolean
}

export const queues = {
  join: (queueId: string, channel: string, metadata?: Record<string, unknown>) =>
    request<Token>(`/queues/${queueId}/join`, {
      method: 'POST',
      body: JSON.stringify({ channel, metadata: metadata ?? {} }),
    }),

  callNext: (queueId: string, counterId: string, agentId?: string) =>
    request<Token>(`/queues/${queueId}/next`, {
      method: 'POST',
      body: JSON.stringify({ counterId, agentId }),
    }),

  getStatus: (queueId: string) =>
    request<QueueStatus>(`/queues/${queueId}/status`),
}

export const tokens = {
  get: (tokenId: string) => request<Token>(`/tokens/${tokenId}`),

  updateStatus: (tokenId: string, status: Token['status']) =>
    request<Token>(`/tokens/${tokenId}`, {
      method: 'PATCH',
      body: JSON.stringify({ status }),
    }),

  cancel: (tokenId: string) =>
    fetch(`${API_BASE}/tokens/${tokenId}`, {
      method: 'DELETE',
      headers: {
        Authorization: `Bearer ${localStorage.getItem('accessToken')}`,
        'X-Tenant-ID': localStorage.getItem('tenantId') ?? '',
      },
    }),

  transfer: (tokenId: string, targetQueueId: string, reason: string) =>
    request<Token>(`/tokens/${tokenId}/transfer`, {
      method: 'POST',
      body: JSON.stringify({ targetQueueId, reason }),
    }),
}
```

- [ ] **Write WebSocket client**

Create `packages/api-client/src/ws.ts`:

```typescript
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

const WS_BASE = import.meta.env?.VITE_WS_BASE ?? 'ws://localhost:8082/v1'

export function createStaffWS(onMessage: WSHandler): () => void {
  const token = localStorage.getItem('accessToken')
  return createWS(`${WS_BASE}/ws/staff?token=${token}`, onMessage)
}

export function createCustomerWS(params: { jwt?: string; tokenId?: string }, onMessage: WSHandler): () => void {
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
```

- [ ] **Add to workspace**

In `package.json` (root), add `"@dqms/api-client": "workspace:*"` to shared dependencies.

- [ ] **Commit**

```bash
git add packages/api-client/
git commit -m "feat(api-client): typed fetch wrappers and WebSocket client generated from openapi.yaml"
```

---

## Task 2: packages/ui-components

**Files:**
- Create: `packages/ui-components/package.json`
- Create: `packages/ui-components/src/index.ts`
- Create: `packages/ui-components/src/TokenCard.tsx`
- Create: `packages/ui-components/src/EWTCountdown.tsx`
- Create: `packages/ui-components/src/PriorityBadge.tsx`
- Create: `packages/ui-components/src/QueueStatusBadge.tsx`

- [ ] **Create package.json**

Create `packages/ui-components/package.json`:

```json
{
  "name": "@dqms/ui-components",
  "version": "0.1.0",
  "type": "module",
  "main": "./src/index.ts",
  "peerDependencies": {
    "react": "^18.0.0"
  },
  "devDependencies": {
    "typescript": "^5.4.5"
  }
}
```

- [ ] **Write shared components**

Create `packages/ui-components/src/PriorityBadge.tsx`:

```tsx
import React from 'react'

interface Props { score: number }

export function PriorityBadge({ score }: Props) {
  const colour =
    score >= 5000 ? 'bg-red-600 text-white' :
    score >= 1000 ? 'bg-amber-500 text-white' :
                    'bg-green-600 text-white'
  return (
    <span className={`inline-flex items-center px-2 py-0.5 rounded text-xs font-medium ${colour}`}>
      {score.toFixed(0)}
    </span>
  )
}
```

Create `packages/ui-components/src/EWTCountdown.tsx`:

```tsx
import React, { useEffect, useState } from 'react'

interface Props { initialMinutes: number }

export function EWTCountdown({ initialMinutes }: Props) {
  const [minutes, setMinutes] = useState(initialMinutes)

  useEffect(() => {
    setMinutes(initialMinutes)
    const id = setInterval(() => setMinutes(m => Math.max(0, m - 1)), 60000)
    return () => clearInterval(id)
  }, [initialMinutes])

  return (
    <span className="text-2xl font-bold text-blue-600">
      {minutes === 0 ? 'Any moment now' : `~${minutes} min`}
    </span>
  )
}
```

Create `packages/ui-components/src/QueueStatusBadge.tsx`:

```tsx
import React from 'react'

interface Props { isOpen: boolean; depth: number }

export function QueueStatusBadge({ isOpen, depth }: Props) {
  return (
    <div className="flex items-center gap-2">
      <span className={`w-2 h-2 rounded-full ${isOpen ? 'bg-green-500' : 'bg-red-500'}`} />
      <span className="text-sm text-gray-600">{isOpen ? `${depth} waiting` : 'Closed'}</span>
    </div>
  )
}
```

Create `packages/ui-components/src/TokenCard.tsx`:

```tsx
import React from 'react'
import { PriorityBadge } from './PriorityBadge'
import type { Token } from '@dqms/api-client'

interface Props {
  token: Token
  onCallNext?: () => void
  onNoShow?: () => void
  onTransfer?: () => void
}

export function TokenCard({ token, onCallNext, onNoShow, onTransfer }: Props) {
  return (
    <div className="bg-white border border-gray-200 rounded-lg p-4 flex items-center justify-between gap-4">
      <div className="flex items-center gap-3">
        <span className="text-2xl font-bold text-gray-900">{token.tokenNumber}</span>
        <PriorityBadge score={token.priorityScore} />
        <span className="text-xs text-gray-500 capitalize">{token.channel.toLowerCase()}</span>
      </div>
      <div className="flex gap-2">
        {onCallNext && (
          <button onClick={onCallNext}
            className="px-3 py-1 bg-blue-600 text-white text-sm rounded hover:bg-blue-700">
            Call
          </button>
        )}
        {onNoShow && (
          <button onClick={onNoShow}
            className="px-3 py-1 bg-amber-500 text-white text-sm rounded hover:bg-amber-600">
            No Show
          </button>
        )}
        {onTransfer && (
          <button onClick={onTransfer}
            className="px-3 py-1 bg-gray-500 text-white text-sm rounded hover:bg-gray-600">
            Transfer
          </button>
        )}
      </div>
    </div>
  )
}
```

Create `packages/ui-components/src/index.ts`:

```typescript
export { TokenCard } from './TokenCard'
export { PriorityBadge } from './PriorityBadge'
export { EWTCountdown } from './EWTCountdown'
export { QueueStatusBadge } from './QueueStatusBadge'
```

- [ ] **Commit**

```bash
git add packages/ui-components/
git commit -m "feat(ui-components): shared TokenCard, PriorityBadge, EWTCountdown, QueueStatusBadge"
```

---

## Task 3: Staff Dashboard — wire-up

**Files:**
- Modify: `apps/staff-dashboard/src/hooks/useWebSocket.ts`
- Create: `apps/staff-dashboard/src/hooks/useCounterStore.ts`
- Modify: `apps/staff-dashboard/src/hooks/useAuthStore.ts`
- Modify: `apps/staff-dashboard/src/utils/api.ts`
- Modify: `apps/staff-dashboard/src/pages/QueuePage.tsx`

- [ ] **Add api-client dependency**

In `apps/staff-dashboard/package.json`, add:

```json
{
  "dependencies": {
    "@dqms/api-client": "workspace:*",
    "@dqms/ui-components": "workspace:*"
  }
}
```

```bash
cd apps/staff-dashboard && pnpm install
```

- [ ] **Wire useWebSocket.ts to real gateway**

Replace the entire content of `apps/staff-dashboard/src/hooks/useWebSocket.ts`:

```typescript
import { useEffect, useRef } from 'react'
import { createStaffWS, type WSMessage } from '@dqms/api-client/ws'

export function useWebSocket(onMessage: (msg: WSMessage) => void) {
  const handlerRef = useRef(onMessage)
  handlerRef.current = onMessage

  useEffect(() => {
    const token = localStorage.getItem('accessToken')
    if (!token) return

    const disconnect = createStaffWS((msg) => handlerRef.current(msg))
    return disconnect
  }, [])
}
```

- [ ] **Create useCounterStore.ts**

Create `apps/staff-dashboard/src/hooks/useCounterStore.ts`:

```typescript
import { create } from 'zustand'
import type { Token } from '@dqms/api-client'

interface CounterState {
  counterId: string | null
  servingToken: Token | null
  isOpen: boolean
  setCounterId: (id: string) => void
  setServingToken: (token: Token | null) => void
  setOpen: (open: boolean) => void
}

export const useCounterStore = create<CounterState>((set) => ({
  counterId: null,
  servingToken: null,
  isOpen: false,
  setCounterId: (counterId) => set({ counterId }),
  setServingToken: (servingToken) => set({ servingToken }),
  setOpen: (isOpen) => set({ isOpen }),
}))
```

- [ ] **Update useAuthStore to persist tenantId and branchId**

In `apps/staff-dashboard/src/hooks/useAuthStore.ts`, update the `login` action to also store `tenantId` and `branchId` from the JWT claims in localStorage:

```typescript
// After successful login, decode JWT payload and store claims:
const payload = JSON.parse(atob(data.accessToken.split('.')[1]))
localStorage.setItem('accessToken', data.accessToken)
localStorage.setItem('refreshToken', data.refreshToken)
localStorage.setItem('tenantId', payload.tenantId ?? '')
localStorage.setItem('branchId', payload.branchId ?? '')
```

- [ ] **Wire QueuePage.tsx to live data**

Replace the mock queue data in `apps/staff-dashboard/src/pages/QueuePage.tsx` with real API calls:

```typescript
import { useEffect, useState } from 'react'
import { queues, tokens, type Token } from '@dqms/api-client'
import { TokenCard } from '@dqms/ui-components'
import { useWebSocket } from '../hooks/useWebSocket'
import { useCounterStore } from '../hooks/useCounterStore'
import type { WSMessage } from '@dqms/api-client/ws'

export function QueuePage() {
  const [waitingTokens, setWaitingTokens] = useState<Token[]>([])
  const [transferTarget, setTransferTarget] = useState<string | null>(null)
  const { counterId } = useCounterStore()

  // The queueId would come from the user's assigned queue — for now read from URL or store
  const queueId = localStorage.getItem('queueId') ?? ''

  // Initial load
  useEffect(() => {
    if (!queueId) return
    queues.getStatus(queueId).catch(console.error)
  }, [queueId])

  // WebSocket updates
  useWebSocket((msg: WSMessage) => {
    if (msg.type === 'TOKEN_CALLED') {
      // Remove the called token from the waiting list
      setWaitingTokens(prev => prev.filter(t => t.id !== (msg.payload.tokenId as string)))
    }
    if (msg.type === 'TOKEN_ISSUED') {
      // Refresh the queue status (simple approach — fetch new token)
      const tid = msg.payload.tokenId as string
      tokens.get(tid).then(token => {
        setWaitingTokens(prev => [...prev, token].sort((a, b) => b.priorityScore - a.priorityScore))
      }).catch(console.error)
    }
  })

  const handleCallNext = async () => {
    if (!queueId || !counterId) return
    try {
      await queues.callNext(queueId, counterId)
    } catch (err) {
      console.error('call next failed:', err)
    }
  }

  const handleNoShow = async (tokenId: string) => {
    if (!window.confirm('Mark as no-show?')) return
    await tokens.updateStatus(tokenId, 'NO_SHOW')
    setWaitingTokens(prev => prev.filter(t => t.id !== tokenId))
  }

  const handleTransfer = async (tokenId: string) => {
    const targetQueue = window.prompt('Enter target queue ID:')
    if (!targetQueue) return
    await tokens.transfer(tokenId, targetQueue, 'Staff transfer')
    setWaitingTokens(prev => prev.filter(t => t.id !== tokenId))
  }

  return (
    <div className="p-6 space-y-4">
      <div className="flex items-center justify-between">
        <h1 className="text-xl font-bold">Queue — {waitingTokens.length} waiting</h1>
        <button
          onClick={handleCallNext}
          className="px-4 py-2 bg-blue-600 text-white rounded-lg hover:bg-blue-700 font-medium"
        >
          Call Next
        </button>
      </div>

      <div className="space-y-2">
        {waitingTokens.map(token => (
          <TokenCard
            key={token.id}
            token={token}
            onNoShow={() => handleNoShow(token.id)}
            onTransfer={() => handleTransfer(token.id)}
          />
        ))}
        {waitingTokens.length === 0 && (
          <p className="text-gray-400 text-center py-8">Queue is empty</p>
        )}
      </div>
    </div>
  )
}
```

- [ ] **Start dev server and verify**

```bash
cd apps/staff-dashboard
pnpm dev
```

Open `http://localhost:5173`. Log in with a seeded staff account. Verify:
- Login works and JWT is stored
- QueuePage loads without errors
- Calling next from another terminal (`curl POST /v1/queues/{id}/next`) causes the token to disappear from the list in real time

- [ ] **Commit**

```bash
git add apps/staff-dashboard/src/
git commit -m "feat(staff-dashboard): wire WebSocket, queue store, and QueuePage to live backend"
```

---

## Task 4: Customer Web App — scaffold + join flows

**Files:**
- Create: all files under `apps/customer-web/`

- [ ] **Scaffold the app**

```bash
cd apps
pnpm create vite customer-web --template react-ts
cd customer-web
pnpm add zustand react-router-dom @dqms/api-client @dqms/ui-components
pnpm add -D vite-plugin-pwa tailwindcss postcss autoprefixer
npx tailwindcss init -p
```

- [ ] **Configure vite.config.ts**

Replace `apps/customer-web/vite.config.ts`:

```typescript
import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import { VitePWA } from 'vite-plugin-pwa'

export default defineConfig({
  plugins: [
    react(),
    VitePWA({
      registerType: 'autoUpdate',
      workbox: {
        runtimeCaching: [
          {
            urlPattern: /\/v1\//,
            handler: 'NetworkFirst',
            options: { cacheName: 'api-cache', networkTimeoutSeconds: 3 },
          },
        ],
      },
      manifest: {
        name: 'DQMS Queue Tracker',
        short_name: 'Queue',
        theme_color: '#2563eb',
        icons: [{ src: '/icon-192.png', sizes: '192x192', type: 'image/png' }],
      },
    }),
  ],
  server: { port: 5174 },
})
```

- [ ] **Write Zustand stores**

Create `apps/customer-web/src/stores/useTokenStore.ts`:

```typescript
import { create } from 'zustand'
import { persist } from 'zustand/middleware'
import type { Token } from '@dqms/api-client'

interface TokenState {
  token: Token | null
  setToken: (t: Token | null) => void
  clearToken: () => void
}

export const useTokenStore = create<TokenState>()(
  persist(
    (set) => ({
      token: null,
      setToken: (token) => set({ token }),
      clearToken: () => set({ token: null }),
    }),
    { name: 'dqms-token' } // persists to localStorage
  )
)
```

Create `apps/customer-web/src/stores/useAuthStore.ts`:

```typescript
import { create } from 'zustand'

interface AuthState {
  phone: string | null
  jwt: string | null
  otpSent: boolean
  setPhone: (phone: string) => void
  setOTPSent: (sent: boolean) => void
  setJWT: (jwt: string) => void
  clear: () => void
}

export const useAuthStore = create<AuthState>((set) => ({
  phone: null,
  jwt: null,
  otpSent: false,
  setPhone: (phone) => set({ phone }),
  setOTPSent: (otpSent) => set({ otpSent }),
  setJWT: (jwt) => { localStorage.setItem('customerToken', jwt); set({ jwt }) },
  clear: () => { localStorage.removeItem('customerToken'); set({ phone: null, jwt: null, otpSent: false }) },
}))
```

- [ ] **Write pages**

Create `apps/customer-web/src/pages/HomePage.tsx`:

```tsx
import { useEffect } from 'react'
import { useNavigate } from 'react-router-dom'
import { useTokenStore } from '../stores/useTokenStore'

export function HomePage() {
  const navigate = useNavigate()
  const { token } = useTokenStore()

  useEffect(() => {
    if (token && token.status === 'WAITING') {
      navigate(`/token/${token.id}`)
    }
  }, [token, navigate])

  return (
    <div className="min-h-screen flex flex-col items-center justify-center p-6 bg-gray-50">
      <h1 className="text-3xl font-bold text-gray-900 mb-2">Queue Tracker</h1>
      <p className="text-gray-500 mb-8">Join a queue or check your token status</p>
      {token ? (
        <button
          onClick={() => navigate(`/token/${token.id}`)}
          className="px-6 py-3 bg-blue-600 text-white rounded-xl font-semibold"
        >
          View My Token — {token.tokenNumber}
        </button>
      ) : (
        <p className="text-gray-400">No active token. Scan a QR code or visit a service point.</p>
      )}
    </div>
  )
}
```

Create `apps/customer-web/src/pages/QueuePage.tsx`:

```tsx
import { useState } from 'react'
import { useParams, useNavigate } from 'react-router-dom'
import { queues } from '@dqms/api-client'
import { useTokenStore } from '../stores/useTokenStore'
import { useAuthStore } from '../stores/useAuthStore'
import { auth } from '@dqms/api-client'

export function QueuePage() {
  const { queueId } = useParams<{ queueId: string }>()
  const navigate = useNavigate()
  const { setToken } = useTokenStore()
  const { jwt } = useAuthStore()
  const [phone, setPhone] = useState('')
  const [useOTP, setUseOTP] = useState(false)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')

  const joinAnonymous = async () => {
    if (!queueId) return
    setLoading(true)
    try {
      const token = await queues.join(queueId, 'WEB')
      setToken(token)
      navigate(`/token/${token.id}`)
    } catch (e: any) {
      setError(e.message)
    } finally {
      setLoading(false)
    }
  }

  const startOTP = async () => {
    if (!phone) return
    setLoading(true)
    try {
      await auth.sendOTP(phone)
      navigate('/verify', { state: { queueId, phone } })
    } catch (e: any) {
      setError(e.message)
    } finally {
      setLoading(false)
    }
  }

  return (
    <div className="min-h-screen flex flex-col items-center justify-center p-6 bg-gray-50">
      <div className="bg-white rounded-2xl shadow p-8 w-full max-w-sm">
        <h2 className="text-xl font-bold mb-6 text-center">Join Queue</h2>

        {error && <p className="text-red-600 text-sm mb-4">{error}</p>}

        {!useOTP ? (
          <>
            <button
              onClick={joinAnonymous}
              disabled={loading}
              className="w-full py-3 bg-blue-600 text-white rounded-xl font-semibold mb-3 disabled:opacity-50"
            >
              {loading ? 'Joining...' : 'Join Now (Anonymous)'}
            </button>
            <button
              onClick={() => setUseOTP(true)}
              className="w-full py-3 border border-gray-300 rounded-xl text-gray-700"
            >
              Join with Phone (get SMS updates)
            </button>
          </>
        ) : (
          <>
            <input
              type="tel"
              placeholder="+254712345678"
              value={phone}
              onChange={e => setPhone(e.target.value)}
              className="w-full border border-gray-300 rounded-lg px-4 py-2 mb-3 text-sm"
            />
            <button
              onClick={startOTP}
              disabled={loading || !phone}
              className="w-full py-3 bg-blue-600 text-white rounded-xl font-semibold disabled:opacity-50"
            >
              {loading ? 'Sending...' : 'Send OTP'}
            </button>
            <button onClick={() => setUseOTP(false)} className="w-full mt-2 text-sm text-gray-500">
              Back
            </button>
          </>
        )}
      </div>
    </div>
  )
}
```

Create `apps/customer-web/src/pages/VerifyPage.tsx`:

```tsx
import { useState } from 'react'
import { useNavigate, useLocation } from 'react-router-dom'
import { auth, queues } from '@dqms/api-client'
import { useTokenStore } from '../stores/useTokenStore'
import { useAuthStore } from '../stores/useAuthStore'

export function VerifyPage() {
  const navigate = useNavigate()
  const location = useLocation()
  const { queueId, phone } = location.state as { queueId: string; phone: string }
  const { setToken } = useTokenStore()
  const { setJWT } = useAuthStore()
  const [code, setCode] = useState('')
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(false)

  const verify = async () => {
    setLoading(true)
    try {
      const loginResp = await auth.verifyOTP(phone, code)
      setJWT(loginResp.accessToken)
      localStorage.setItem('accessToken', loginResp.accessToken)
      localStorage.setItem('refreshToken', loginResp.refreshToken)

      const token = await queues.join(queueId, 'WEB')
      setToken(token)
      navigate(`/token/${token.id}`)
    } catch (e: any) {
      setError(e.message === 'OTP_EXPIRED' ? 'Code expired. Please request a new one.' : 'Invalid code.')
    } finally {
      setLoading(false)
    }
  }

  return (
    <div className="min-h-screen flex flex-col items-center justify-center p-6 bg-gray-50">
      <div className="bg-white rounded-2xl shadow p-8 w-full max-w-sm">
        <h2 className="text-xl font-bold mb-2 text-center">Verify Phone</h2>
        <p className="text-sm text-gray-500 mb-6 text-center">Enter the code sent to {phone}</p>
        {error && <p className="text-red-600 text-sm mb-3">{error}</p>}
        <input
          type="text"
          placeholder="123456"
          maxLength={6}
          value={code}
          onChange={e => setCode(e.target.value)}
          className="w-full border border-gray-300 rounded-lg px-4 py-2 mb-4 text-center text-2xl tracking-widest"
        />
        <button
          onClick={verify}
          disabled={loading || code.length < 4}
          className="w-full py-3 bg-blue-600 text-white rounded-xl font-semibold disabled:opacity-50"
        >
          {loading ? 'Verifying...' : 'Verify & Join'}
        </button>
      </div>
    </div>
  )
}
```

Create `apps/customer-web/src/pages/TrackingPage.tsx`:

```tsx
import { useEffect, useState } from 'react'
import { useParams, useNavigate } from 'react-router-dom'
import { tokens, type Token } from '@dqms/api-client'
import { EWTCountdown, QueueStatusBadge } from '@dqms/ui-components'
import { createCustomerWS, type WSMessage } from '@dqms/api-client/ws'
import { useAuthStore } from '../stores/useAuthStore'
import { useTokenStore } from '../stores/useTokenStore'

export function TrackingPage() {
  const { tokenId } = useParams<{ tokenId: string }>()
  const navigate = useNavigate()
  const { jwt } = useAuthStore()
  const { clearToken } = useTokenStore()
  const [token, setToken] = useState<Token | null>(null)
  const [offline, setOffline] = useState(false)
  const [cancelPending, setCancelPending] = useState(false)

  useEffect(() => {
    if (!tokenId) return
    tokens.get(tokenId).then(setToken).catch(() => setOffline(true))
  }, [tokenId])

  useEffect(() => {
    if (!tokenId) return

    const params = jwt ? { jwt } : { tokenId }
    const disconnect = createCustomerWS(params, (msg: WSMessage) => {
      if (msg.type === 'TOKEN_CALLED') {
        setToken(prev => prev ? { ...prev, status: 'CALLED' } : prev)
      }
      if (msg.type === 'TOKEN_POSITION' && msg.payload.position) {
        setToken(prev => prev
          ? { ...prev, position: msg.payload.position as number, estimatedWaitMinutes: msg.payload.ewt as number }
          : prev)
      }
      if (msg.type === 'TOKEN_ALMOST_READY') {
        setToken(prev => prev ? { ...prev, position: 2 } : prev)
      }
    })

    return disconnect
  }, [tokenId, jwt])

  const handleCancel = async () => {
    if (!tokenId || !window.confirm('Cancel your place in the queue?')) return
    setCancelPending(true)
    await tokens.cancel(tokenId)
    clearToken()
    navigate('/cancelled')
  }

  if (!token) return <div className="p-8 text-center text-gray-400">{offline ? 'Offline — showing last known status' : 'Loading...'}</div>

  const isCalled = token.status === 'CALLED'

  return (
    <div className="min-h-screen flex flex-col items-center justify-center p-6 bg-gray-50">
      {offline && <div className="mb-4 px-4 py-2 bg-amber-100 text-amber-700 rounded-lg text-sm">Offline — showing last known status</div>}

      <div className="bg-white rounded-2xl shadow p-8 w-full max-w-sm text-center">
        {isCalled ? (
          <>
            <div className="text-5xl mb-2">🔔</div>
            <h2 className="text-2xl font-bold text-green-600 mb-2">Your turn!</h2>
            <p className="text-gray-600">Please proceed to the service counter.</p>
          </>
        ) : (
          <>
            <p className="text-sm text-gray-500 mb-1">Your token</p>
            <h1 className="text-6xl font-bold text-gray-900 mb-4">{token.tokenNumber}</h1>
            <p className="text-sm text-gray-500 mb-2">Position in queue</p>
            <p className="text-4xl font-semibold text-blue-600 mb-4">{token.position ?? '—'}</p>
            <p className="text-sm text-gray-500 mb-2">Estimated wait</p>
            <EWTCountdown initialMinutes={token.estimatedWaitMinutes ?? 0} />
          </>
        )}

        {/* QR code linking to this page */}
        <div className="mt-6 pt-4 border-t border-gray-100">
          <p className="text-xs text-gray-400">Share this page</p>
          <p className="text-xs text-gray-400 mt-1 break-all">{window.location.href}</p>
        </div>

        {token.status === 'WAITING' && (
          <button
            onClick={handleCancel}
            disabled={cancelPending}
            className="mt-6 text-sm text-red-500 hover:text-red-700"
          >
            Cancel my place
          </button>
        )}
      </div>
    </div>
  )
}
```

Create `apps/customer-web/src/pages/CancelledPage.tsx`:

```tsx
import { useNavigate } from 'react-router-dom'

export function CancelledPage() {
  const navigate = useNavigate()
  return (
    <div className="min-h-screen flex flex-col items-center justify-center p-6 bg-gray-50">
      <div className="text-5xl mb-4">✓</div>
      <h1 className="text-2xl font-bold text-gray-900 mb-2">Token Cancelled</h1>
      <p className="text-gray-500 mb-8">You've been removed from the queue.</p>
      <button onClick={() => navigate('/')} className="px-6 py-3 bg-blue-600 text-white rounded-xl">
        Done
      </button>
    </div>
  )
}
```

- [ ] **Write App.tsx + main.tsx**

Create `apps/customer-web/src/App.tsx`:

```tsx
import { BrowserRouter, Routes, Route } from 'react-router-dom'
import { HomePage } from './pages/HomePage'
import { QueuePage } from './pages/QueuePage'
import { TrackingPage } from './pages/TrackingPage'
import { VerifyPage } from './pages/VerifyPage'
import { CancelledPage } from './pages/CancelledPage'

export function App() {
  return (
    <BrowserRouter>
      <Routes>
        <Route path="/" element={<HomePage />} />
        <Route path="/queue/:queueId" element={<QueuePage />} />
        <Route path="/token/:tokenId" element={<TrackingPage />} />
        <Route path="/verify" element={<VerifyPage />} />
        <Route path="/cancelled" element={<CancelledPage />} />
      </Routes>
    </BrowserRouter>
  )
}
```

Replace `apps/customer-web/src/main.tsx`:

```tsx
import React from 'react'
import ReactDOM from 'react-dom/client'
import { App } from './App'
import './index.css'

ReactDOM.createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>
)
```

- [ ] **Add to Makefile**

In `Makefile`, add:

```makefile
dev-customer: ## Start customer web app
	cd apps/customer-web && pnpm dev
```

- [ ] **Start dev server and verify join flow**

```bash
cd apps/customer-web
pnpm dev
```

Open `http://localhost:5174`. Navigate to `/queue/{a-real-queue-id-from-seed}`. Verify:
- Anonymous join: click "Join Now" → redirected to `/token/{id}` with token number displayed
- OTP join: click "Join with Phone" → enter phone → navigated to `/verify` → enter code → token displayed
- WebSocket: open staff dashboard, call next → customer tracking page shows "Your turn!" immediately

- [ ] **Commit**

```bash
git add apps/customer-web/
git commit -m "feat(customer-web): PWA with anonymous + OTP join, live WebSocket tracking"
```

---

## Task 5: E2E tests (Playwright)

**Files:**
- Create: `e2e/package.json`
- Create: `e2e/tests/queue-flow.spec.ts`
- Create: `e2e/tests/otp-join.spec.ts`

- [ ] **Setup Playwright**

```bash
mkdir e2e && cd e2e
pnpm init
pnpm add -D @playwright/test
npx playwright install chromium
```

- [ ] **Write E2E test: customer joins, staff calls next**

Create `e2e/tests/queue-flow.spec.ts`:

```typescript
import { test, expect } from '@playwright/test'

const STAFF_URL = 'http://localhost:5173'
const CUSTOMER_URL = 'http://localhost:5174'

// These must match seeded data from make seed
const STAFF_EMAIL = 'agent@hospital.demo'
const STAFF_PASSWORD = 'demo'
const QUEUE_ID = process.env.TEST_QUEUE_ID ?? '' // set via env before running

test('customer joins queue → staff calls next → customer sees TOKEN_CALLED', async ({ browser }) => {
  test.skip(!QUEUE_ID, 'TEST_QUEUE_ID not set')

  const staffCtx = await browser.newContext()
  const customerCtx = await browser.newContext()

  const staffPage = await staffCtx.newPage()
  const customerPage = await customerCtx.newPage()

  // Staff logs in
  await staffPage.goto(`${STAFF_URL}/login`)
  await staffPage.fill('input[type="email"]', STAFF_EMAIL)
  await staffPage.fill('input[type="password"]', STAFF_PASSWORD)
  await staffPage.click('button[type="submit"]')
  await staffPage.waitForURL(`${STAFF_URL}/dashboard`)

  // Customer joins anonymously
  await customerPage.goto(`${CUSTOMER_URL}/queue/${QUEUE_ID}`)
  await customerPage.click('text=Join Now (Anonymous)')
  await customerPage.waitForURL(/\/token\//)

  const tokenNumber = await customerPage.locator('h1').first().textContent()
  expect(tokenNumber).toMatch(/T-\d+/)

  // Staff clicks Call Next
  await staffPage.click('button:has-text("Call Next")')

  // Customer sees "Your turn!" within 3 seconds
  await expect(customerPage.locator('text=Your turn!')).toBeVisible({ timeout: 3000 })

  await staffCtx.close()
  await customerCtx.close()
})
```

- [ ] **Write E2E test: anonymous cancel**

Create `e2e/tests/cancel-flow.spec.ts`:

```typescript
import { test, expect } from '@playwright/test'

const CUSTOMER_URL = 'http://localhost:5174'
const QUEUE_ID = process.env.TEST_QUEUE_ID ?? ''

test('anonymous customer cancels token', async ({ page }) => {
  test.skip(!QUEUE_ID, 'TEST_QUEUE_ID not set')

  await page.goto(`${CUSTOMER_URL}/queue/${QUEUE_ID}`)
  await page.click('text=Join Now (Anonymous)')
  await page.waitForURL(/\/token\//)

  // Accept the confirm dialog
  page.on('dialog', dialog => dialog.accept())
  await page.click('text=Cancel my place')
  await page.waitForURL(`${CUSTOMER_URL}/cancelled`)
  await expect(page.locator('text=Token Cancelled')).toBeVisible()
})
```

- [ ] **Run E2E tests**

```bash
# Start all services first:
make dev-infra
make dev-backend    # starts all Go services
make dev-frontend   # starts all React apps

# In a new terminal:
export TEST_QUEUE_ID=$(curl -s http://localhost:8081/v1/queues | jq -r '.data[0].id')
cd e2e && npx playwright test --reporter=list
```

Expected: 2 tests PASS.

- [ ] **Add to package.json scripts**

In `package.json` (root), add:

```json
"scripts": {
  "test:e2e": "cd e2e && npx playwright test"
}
```

- [ ] **Commit**

```bash
git add e2e/
git commit -m "test(e2e): Playwright tests for full queue flow and cancel"
```

---

**Frontend complete. Phase 1 milestone achieved: Staff can call tokens; customers can join and track via web.**

All four plans together constitute the complete Phase 1 implementation. Execution order:
1. `2026-05-10-phase1-priority-engine.md`
2. `2026-05-10-phase1-queue-engine.md`
3. `2026-05-10-phase1-realtime-layer.md`
4. `2026-05-10-phase1-frontend.md`
