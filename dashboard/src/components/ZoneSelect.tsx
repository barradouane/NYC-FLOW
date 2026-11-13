import type { ZonesResponse } from "../lib/types";

export function ZoneSelect({
  zones,
  value,
  onChange,
  label,
  all = false,
}: {
  zones?: ZonesResponse | null;
  value?: number;
  onChange: (value?: number) => void;
  label: string;
  all?: boolean;
}) {
  return (
    <label>
      {label}
      <select
        value={value ?? ""}
        onChange={(event) =>
          onChange(event.target.value ? Number(event.target.value) : undefined)
        }
      >
        {all && <option value="">Toutes les zones</option>}
        {zones?.zones.map((zone) => (
          <option key={zone.location_id} value={zone.location_id}>
            {zone.location_id} · {zone.zone}
          </option>
        ))}
      </select>
    </label>
  );
}

export function ResourceState({
  loading,
  error,
  empty,
  onRetry,
}: {
  loading?: boolean;
  error?: string | null;
  empty?: boolean;
  onRetry: () => void;
}) {
  if (loading)
    return (
      <p className="notice" role="status">
        Calcul en cours dans Spark…
      </p>
    );
  if (error)
    return (
      <div className="notice error" role="alert">
        {error} <button onClick={onRetry}>Réessayer</button>
      </div>
    );
  if (empty)
    return (
      <p className="notice">Aucune journée couverte pour cette sélection.</p>
    );
  return null;
}
