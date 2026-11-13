export interface BusynessProfile {
  status: string;
  zone: number;
  date: string;
  reference_days: string[];
  minutes: (number | null)[];
}

export interface BusynessSnapshot {
  status: string;
  zone: number;
  source: "replay" | "snapshot";
  run_status: string | null;
  date: string | null;
  clock: string | null;
  replay_clock?: string;
  window_start: string | null;
  window_end: string | null;
  minutes: number[];
}

const localFormatter = new Intl.DateTimeFormat("en-CA", {
  timeZone: "America/New_York",
  hourCycle: "h23",
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
});

export function nyTime(value: string) {
  const parts = Object.fromEntries(
    localFormatter
      .formatToParts(new Date(value))
      .map((part) => [part.type, part.value]),
  );
  return {
    date: `${parts.year}-${parts.month}-${parts.day}`,
    hour: Number(parts.hour),
    minute: Number(parts.minute),
    input: `${parts.year}-${parts.month}-${parts.day}T${parts.hour}:${parts.minute}`,
    label: `${parts.hour} h ${parts.minute}`,
  };
}

export function busynessBars(
  profile: BusynessProfile | null,
  snapshot: BusynessSnapshot | null,
) {
  const current = snapshot?.clock ? nyTime(snapshot.clock) : null;
  const start = snapshot?.window_start ? nyTime(snapshot.window_start) : null;
  const end = snapshot?.window_end ? nyTime(snapshot.window_end) : null;
  const comparable =
    profile?.status === "ready" &&
    profile.zone === snapshot?.zone &&
    profile.date === snapshot.date;
  return Array.from({ length: 24 }, (_, hour) => {
    const live =
      snapshot?.status === "ready" &&
      current?.hour === hour &&
      start &&
      end &&
      end.minute > start.minute;
    const from = live ? start.minute : 0;
    const until = live ? end.minute : 60;
    const typical = comparable
      ? profile!.minutes
          .slice(hour * 60 + from, hour * 60 + until)
          .reduce<number>((sum, value) => sum + (value ?? 0), 0)
      : null;
    const actual = live
      ? snapshot!.minutes
          .slice(from, until)
          .reduce((sum, value) => sum + value, 0)
      : null;
    return { hour, typical, actual, partial: !!live, from, until };
  });
}
