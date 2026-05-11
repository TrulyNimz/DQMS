const API_BASE = (typeof import.meta !== 'undefined' && (import.meta as any).env?.VITE_API_BASE) ?? 'http://localhost:8000/v1'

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

  const headers: Record<string, string> = {
    'Content-Type': 'application/json',
    ...(token ? { Authorization: `Bearer ${token}` } : {}),
    ...(tenantId ? { 'X-Tenant-ID': tenantId } : {}),
    ...(branchId ? { 'X-Branch-ID': branchId } : {}),
    ...(options.headers as Record<string, string> ?? {}),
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
        Authorization: `Bearer ${localStorage.getItem('accessToken') ?? ''}`,
        'X-Tenant-ID': localStorage.getItem('tenantId') ?? '',
      },
    }),

  transfer: (tokenId: string, targetQueueId: string, reason: string) =>
    request<Token>(`/tokens/${tokenId}/transfer`, {
      method: 'POST',
      body: JSON.stringify({ targetQueueId, reason }),
    }),
}
