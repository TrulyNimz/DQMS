// ─── Enums ───────────────────────────────────────────────────────────────────

export type VerticalType = "HOSPITAL" | "AIRPORT" | "BANK";

export type TokenChannel = "KIOSK" | "WEB" | "MOBILE" | "WHATSAPP" | "SMS";

export type TokenStatus =
  | "WAITING"
  | "CALLED"
  | "SERVING"
  | "SERVED"
  | "NO_SHOW"
  | "CANCELLED";

export type UserRole =
  | "SUPER_ADMIN"
  | "TENANT_ADMIN"
  | "BRANCH_MANAGER"
  | "SUPERVISOR"
  | "AGENT"
  | "KIOSK"
  | "DISPLAY"
  | "CUSTOMER";

export type DeviceStatus =
  | "REGISTERED"
  | "ONLINE"
  | "IDLE"
  | "PRINTING"
  | "OFFLINE"
  | "MAINTENANCE";

// ─── Core Entities ────────────────────────────────────────────────────────────

export interface Tenant {
  id: string;
  name: string;
  vertical: VerticalType;
  config: Record<string, unknown>;
  isActive: boolean;
  createdAt: string;
  updatedAt: string;
}

export interface Branch {
  id: string;
  tenantId: string;
  name: string;
  timezone: string;
  address: string;
  config: Record<string, unknown>;
  isActive: boolean;
  createdAt: string;
  updatedAt: string;
}

export interface Queue {
  id: string;
  branchId: string;
  tenantId: string;
  name: string;
  serviceTypes: string[];
  counterCount: number;
  priorityRuleId: string;
  isActive: boolean;
  // Real-time fields (populated from Redis)
  waitingCount?: number;
  estimatedWaitMinutes?: number;
  isOpen?: boolean;
}

export interface Counter {
  id: string;
  queueId: string;
  branchId: string;
  tenantId: string;
  name: string;
  type: string;
  isActive: boolean;
  // Real-time fields
  currentToken?: Token;
  agentId?: string;
  status?: "IDLE" | "SERVING" | "PAUSED" | "OFFLINE";
}

export interface Token {
  id: string;
  queueId: string;
  branchId: string;
  tenantId: string;
  tokenNumber: string;
  channel: TokenChannel;
  status: TokenStatus;
  priorityScore: number;
  customerRef?: string;
  metadata: Record<string, unknown>;
  joinedAt: string;
  calledAt?: string;
  serveStartAt?: string;
  serveEndAt?: string;
  counterId?: string;
  agentId?: string;
  // Computed
  position?: number;
  estimatedWaitMinutes?: number;
}

export interface User {
  id: string;
  tenantId?: string;
  branchId?: string;
  email?: string;
  phone?: string;
  role: UserRole;
  displayName: string;
  isActive: boolean;
  createdAt: string;
  updatedAt: string;
}

// ─── API ─────────────────────────────────────────────────────────────────────

export interface ApiResponse<T> {
  success: boolean;
  data: T;
  meta?: {
    requestId: string;
    timestamp: string;
  };
}

export interface ApiError {
  success: false;
  error: {
    code: string;
    message: string;
    details?: Record<string, unknown>;
  };
  meta?: {
    requestId: string;
    timestamp: string;
  };
}

export interface TokenPair {
  accessToken: string;
  refreshToken: string;
  expiresIn: number;
  tokenType: string;
}

export interface AuthClaims {
  userId: string;
  tenantId?: string;
  branchId?: string;
  role: UserRole;
  email?: string;
}

// ─── WebSocket Messages ───────────────────────────────────────────────────────

export type WebSocketEventType =
  | "TOKEN_ISSUED"
  | "TOKEN_POSITION"
  | "TOKEN_ALMOST_READY"
  | "TOKEN_CALLED"
  | "TOKEN_NO_SHOW"
  | "QUEUE_STATUS"
  | "DISPLAY_UPDATE"
  | "COUNTER_STATUS"
  | "BROADCAST";

export interface WebSocketMessage<T = unknown> {
  type: WebSocketEventType;
  payload: T;
}

export interface TokenCalledPayload {
  tokenId: string;
  tokenNumber: string;
  counterId: string;
  counterName: string;
  timestamp: string;
}

export interface TokenPositionPayload {
  tokenId: string;
  tokenNumber: string;
  position: number;
  estimatedWaitMinutes: number;
  timestamp: string;
}

export interface QueueStatusPayload {
  queueId: string;
  isOpen: boolean;
  waitingCount: number;
  estimatedWaitMinutes: number;
}

export interface DisplayUpdatePayload {
  counters: Array<{
    id: string;
    name: string;
    currentToken?: string;
    status: string;
  }>;
}

// ─── Priority Scoring ─────────────────────────────────────────────────────────

export interface PriorityRule {
  field: string;
  value?: string | number | boolean;
  bonus?: number;
  threshold?: number;
  multiplier?: number;
}

export interface PriorityRuleSet {
  id: string;
  vertical: VerticalType;
  rules: PriorityRule[];
}

// ─── Analytics ────────────────────────────────────────────────────────────────

export interface QueueAnalyticsSummary {
  branchId: string;
  date: string;
  totalTokens: number;
  servedTokens: number;
  noShowTokens: number;
  cancelledTokens: number;
  avgWaitSeconds: number;
  avgServiceSeconds: number;
  slaBreaches: number;
  slaCompliancePercent: number;
  throughputPerHour: number;
}

export interface HourlyTrend {
  hour: number;
  tokenCount: number;
  avgWaitSeconds: number;
  avgServiceSeconds: number;
}
