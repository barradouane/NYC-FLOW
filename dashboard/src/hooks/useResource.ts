import { useCallback, useEffect, useRef, useState } from "react";

type Cached = { value: unknown; time: number };
const snapshots = new Map<string, Cached>();
interface CacheOptions {
  key: string;
  ttl?: number;
}

export function useResource<T>(
  load: (signal: AbortSignal) => Promise<T>,
  dependencies: unknown[] = [],
  interval = 0,
  cache?: CacheOptions,
) {
  const [data, setData] = useState<T | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [revision, setRevision] = useState(0);
  const [updatedAt, setUpdatedAt] = useState<Date | null>(null);
  const loader = useRef(load);
  const force = useRef(false);
  loader.current = load;
  const refresh = useCallback(() => {
    force.current = true;
    setRevision((value) => value + 1);
  }, []);
  const cacheKey = cache?.key;
  const ttl = cache?.ttl ?? 300000;

  useEffect(() => {
    let disposed = false;
    let controller: AbortController | null = null;
    let inFlight = false;
    let retry: number | undefined;
    const stored =
      cacheKey && !force.current ? snapshots.get(cacheKey) : undefined;
    force.current = false;
    const fresh = stored && Date.now() - stored.time < ttl;
    const run = async () => {
      if (inFlight) return;
      inFlight = true;
      controller = new AbortController();
      try {
        const result = await loader.current(controller.signal);
        const pending =
          result != null &&
          typeof result === "object" &&
          "status" in result &&
          ["warming", "building"].includes(String(result.status));
        if (!disposed) {
          const time = Date.now();
          setData(result);
          setError(null);
          setUpdatedAt(new Date(time));
          if (cacheKey && result != null && !pending) {
            snapshots.delete(cacheKey);
            snapshots.set(cacheKey, { value: result, time });
            if (snapshots.size > 48)
              snapshots.delete(snapshots.keys().next().value!);
          }
          if (pending && !interval)
            retry = window.setTimeout(() => void run(), 2500);
        }
      } catch (failure) {
        if (
          !disposed &&
          !(failure instanceof DOMException && failure.name === "AbortError")
        ) {
          setError(
            failure instanceof Error
              ? failure.message
              : "Connexion au service impossible.",
          );
        }
      } finally {
        inFlight = false;
        if (!disposed) setLoading(false);
      }
    };
    if (fresh) {
      setData(stored.value as T);
      setError(null);
      setUpdatedAt(new Date(stored.time));
      setLoading(false);
    } else {
      setLoading(true);
      setError(null);
      void run();
    }
    const timer = interval
      ? window.setInterval(() => void run(), interval)
      : undefined;
    return () => {
      disposed = true;
      controller?.abort();
      window.clearInterval(timer);
      window.clearTimeout(retry);
    };
  }, [...dependencies, revision, interval, cacheKey, ttl]);

  return { data, loading, error, refresh, updatedAt };
}
