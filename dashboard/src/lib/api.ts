import type { ZonesResponse } from "./types";

export async function request<T>(
  path: string,
  signal?: AbortSignal,
  body?: unknown,
): Promise<T> {
  const response = await fetch("/api" + path, {
    signal,
    method: body === undefined ? "GET" : "POST",
    headers: {
      Accept: "application/json",
      ...(body === undefined ? {} : { "Content-Type": "application/json" }),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  if (!response.ok) {
    const detail = await response.json().catch(() => null);
    throw new Error(
      typeof detail?.detail === "string"
        ? detail.detail
        : "Le service a rencontré une erreur (" + response.status + ").",
    );
  }
  return response.json() as Promise<T>;
}

export const api = {
  zones: (signal?: AbortSignal) => request<ZonesResponse>("/zones", signal),
  startSimulation: (body: { start: string; end: string; speed: number }) =>
    request("/simulation/start", undefined, body),
  controlSimulation: (
    action: "pause" | "resume" | "stop" | "speed",
    speed?: number,
  ) => request("/simulation/control", undefined, { action, speed }),
};
