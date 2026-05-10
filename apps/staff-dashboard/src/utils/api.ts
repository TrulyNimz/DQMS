import type { ApiResponse, ApiError } from "@dqms/shared-types";
import { useAuthStore } from "../hooks/useAuthStore";

const API_BASE = import.meta.env.VITE_API_URL ?? "http://localhost:8000/v1";

async function request<T>(
  path: string,
  options: RequestInit = {}
): Promise<T> {
  const { tokens } = useAuthStore.getState();

  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    ...(options.headers as Record<string, string>),
  };

  if (tokens?.accessToken) {
    headers["Authorization"] = `Bearer ${tokens.accessToken}`;
  }

  const res = await fetch(`${API_BASE}${path}`, { ...options, headers });

  const body: ApiResponse<T> | ApiError = await res.json();

  if (!body.success) {
    const err = body as ApiError;
    throw new Error(err.error?.message ?? "Request failed");
  }

  return (body as ApiResponse<T>).data;
}

export const api = {
  get: <T>(path: string) => request<T>(path),
  post: <T>(path: string, data: unknown) =>
    request<T>(path, { method: "POST", body: JSON.stringify(data) }),
  put: <T>(path: string, data: unknown) =>
    request<T>(path, { method: "PUT", body: JSON.stringify(data) }),
  patch: <T>(path: string, data: unknown) =>
    request<T>(path, { method: "PATCH", body: JSON.stringify(data) }),
  delete: <T>(path: string) => request<T>(path, { method: "DELETE" }),
};
