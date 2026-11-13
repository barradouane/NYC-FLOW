import type { SimulationRun } from "./types";
import { request } from "./api";

export interface ZoneActivity {
  location_id: number;
  trips: number;
  mean_daily: number;
  median_daily: number;
  zero_days: number;
  population: number | null;
  per_1000_residents: number | null;
}
export interface Activity {
  status: string;
  coverage?: { start: string; end: string; days: number };
  trips?: number;
  zone?: number;
  zones?: ZoneActivity[];
  heatmap?: {
    weekday: number;
    hour: number;
    mean_trips: number | null;
    trips: number;
    days: number;
  }[];
  population?: {
    year: number;
    method: string;
    source: string;
    unmatched_population: number;
    nyc_population: number;
  };
  medians?: { population: number; daily_trips: number };
}
export interface Flows {
  status: string;
  counts: number[];
  total: number;
  months?: number;
  expected_months?: number;
}
export interface Recent extends Flows {
  run: SimulationRun | null;
  window_minutes: number;
}
export interface ActivityCalendar {
  status: string;
  known_through: string | null;
  holiday_source: string;
  method: string;
  days: {
    date: string;
    holiday: string | null;
    estimate: number | null;
    baseline: number | null;
    factor: number | null;
    q1: number | null;
    q3: number | null;
    sample_days: number;
    holiday_editions: number;
    analogues: { date: string; ratio: number }[];
    status: string;
  }[];
}

export const count = (value: number | null | undefined, digits = 0) =>
  value == null
    ? "—"
    : value.toLocaleString("fr-FR", { maximumFractionDigits: digits });
export const dayLabel = (value: string) =>
  new Date(value + "T12:00:00").toLocaleDateString("fr-FR", {
    day: "numeric",
    month: "short",
    year: "numeric",
  });

export async function mobility<T>(
  resource: string,
  params: Record<string, string | number | undefined> = {},
  signal?: AbortSignal,
): Promise<T> {
  const query = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => {
    if (value !== undefined && value !== "") query.set(key, String(value));
  });
  return request<T>("/mobility/" + resource + "?" + query, signal);
}
