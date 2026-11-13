import { useMemo, useState } from "react";
import type { ZoneActivity } from "../lib/mobility";
import { count } from "../lib/mobility";
import { axisNumber, linearScale } from "../lib/scales";
import { rankZones } from "../lib/ranking";
import type { ZonesResponse } from "../lib/types";

export function ZoneRanking({
  rows,
  zones,
  onSelect,
}: {
  rows: ZoneActivity[];
  zones?: ZonesResponse | null;
  onSelect: (id: number) => void;
}) {
  const [limit, setLimit] = useState(12);
  const [direction, setDirection] = useState<"asc" | "desc">("desc");
  const visible = useMemo(
    () => rankZones(rows, direction).slice(0, limit),
    [rows, direction, limit],
  );
  const scale = linearScale(
    Math.max(0, ...visible.map((row) => row.median_daily)),
  );
  const names = new Map(
    zones?.zones.map((zone) => [zone.location_id, zone.zone]),
  );
  return (
    <>
      <div className="section-title">
        <div>
          <h2>Départs par zone</h2>
          <p>Médiane quotidienne sur la période choisie.</p>
        </div>
        <div className="toolbar">
          <label>
            Trier
            <select
              value={direction}
              onChange={(event) =>
                setDirection(event.target.value as "asc" | "desc")
              }
            >
              <option value="desc">Du plus grand au plus petit</option>
              <option value="asc">Du plus petit au plus grand</option>
            </select>
          </label>
          <label>
            Afficher
            <select
              value={limit}
              onChange={(event) => setLimit(Number(event.target.value))}
            >
              <option value={12}>12 zones</option>
              <option value={50}>50 zones</option>
              <option value={263}>Toutes les zones</option>
            </select>
          </label>
        </div>
      </div>
      <div className="bar-axis">
        <strong>Zone de départ · code TLC</strong>
        <div className="bar-axis-ticks">
          {scale.ticks.map((tick) => (
            <span key={tick} style={{ left: `${scale.fraction(tick) * 100}%` }}>
              {axisNumber(tick)}
            </span>
          ))}
        </div>
        <span>courses/jour</span>
      </div>
      <div className="bar-list">
        {visible.map((row) => (
          <button
            className="bar-row"
            key={row.location_id}
            onClick={() => onSelect(row.location_id)}
            title={`${row.location_id} · ${names.get(row.location_id)} : ${count(row.median_daily, 1)} départs/jour`}
          >
            <span>
              {row.location_id} · {names.get(row.location_id)}
            </span>
            <span className="bar-track">
              <i
                style={{ width: `${scale.fraction(row.median_daily) * 100}%` }}
              />
              {row.median_daily === 0 && <em className="zero-point" />}
            </span>
            <b>{count(row.median_daily, 1)}</b>
          </button>
        ))}
      </div>
      <p className="chart-axis-title">
        Départs quotidiens médians (courses/jour) →
      </p>
    </>
  );
}
