import type { ZoneActivity } from "./mobility";

export function rankZones(rows: ZoneActivity[], direction: "asc" | "desc") {
  const sign = direction === "desc" ? -1 : 1;
  return [...rows].sort(
    (a, b) =>
      sign * (a.median_daily - b.median_daily || a.trips - b.trips) ||
      a.location_id - b.location_id,
  );
}
