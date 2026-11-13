import { useState } from "react";
import { useResource } from "../hooks/useResource";
import { busynessBars, nyTime } from "../lib/busyness";
import type { BusynessProfile, BusynessSnapshot } from "../lib/busyness";
import { count, dayLabel, mobility } from "../lib/mobility";
import { axisNumber, linearScale } from "../lib/scales";
import type { ZonesResponse } from "../lib/types";
import { ResourceState, ZoneSelect } from "./ZoneSelect";

export function BusynessPanel({
  zones,
  zone,
  onSelectZone,
  initialAt = "2026-09-01T09:00",
}: {
  zones?: ZonesResponse | null;
  zone?: number;
  onSelectZone?: (id: number) => void;
  initialAt?: string;
}) {
  const [localZone, setLocalZone] = useState(161);
  const selectedZone = zone ?? localZone;
  const [mode, setMode] = useState("live");
  const [draftAt, setDraftAt] = useState(initialAt);
  const [at, setAt] = useState(initialAt);
  const [fromHour, setFromHour] = useState(0);
  const [toHour, setToHour] = useState(24);
  const [selectedHour, setSelectedHour] = useState<number | null>(null);
  const snapshot = useResource(
    (signal) =>
      mobility<BusynessSnapshot>(
        mode === "live" ? "busyness/live" : "busyness/snapshot",
        { zone: selectedZone, ...(mode === "snapshot" ? { at } : {}) },
        signal,
      ),
    [mode, at, selectedZone],
    mode === "live" ? 3000 : 0,
    mode === "snapshot" ? { key: `busy:${selectedZone}:${at}` } : undefined,
  );
  const current = snapshot.data?.zone === selectedZone ? snapshot.data : null;
  const day = current?.date;
  const profile = useResource(
    (signal) =>
      day
        ? mobility<BusynessProfile>(
            "busyness/profile",
            { zone: selectedZone, day },
            signal,
          )
        : Promise.resolve(null),
    [selectedZone, day],
    0,
    day ? { key: `busy-profile:${selectedZone}:${day}` } : undefined,
  );
  const reference =
    profile.data?.zone === selectedZone && profile.data.date === day
      ? profile.data
      : null;
  const rows = busynessBars(reference, current);
  const visible = rows.filter(
    (row) => row.hour >= fromHour && row.hour < toHour,
  );
  const currentHour = current?.clock ? nyTime(current.clock).hour : null;
  const inspected =
    visible.find((row) => row.hour === (selectedHour ?? currentHour)) ??
    visible[0];
  const scale = linearScale(
    Math.max(
      1,
      ...visible.flatMap((row) => [row.typical ?? 0, row.actual ?? 0]),
    ),
  );
  const x = (index: number) => 100 + ((index + 0.5) * 720) / visible.length;
  const y = (value: number) => 270 - scale.fraction(value) * 215;
  const width = Math.min(24, (720 / visible.length) * 0.68);
  const windowStart = current?.window_start
    ? nyTime(current.window_start)
    : null;
  const windowEnd = current?.window_end ? nyTime(current.window_end) : null;
  const activeRow = currentHour == null ? null : rows[currentHour];
  const hasCurrent = current?.status === "ready" && currentHour != null;
  const catchingUp =
    !!current?.replay_clock &&
    !!current.clock &&
    Date.parse(current.replay_clock) - Date.parse(current.clock) > 300000;
  const status =
    mode === "snapshot"
      ? "Instant historique"
      : current?.run_status === "paused"
        ? "Rejeu en pause"
        : current?.run_status === "completed"
          ? "Rejeu terminé"
          : catchingUp
            ? "Rejeu · en traitement"
            : "Rejeu en direct";
  return (
    <section className="panel busyness-panel">
      <div className="section-title">
        <div>
          <h2>Affluence par zone</h2>
          <p>Arrivées de taxis jaunes · heure de New York.</p>
        </div>
        <span
          className={
            "badge busyness-badge " +
            (mode === "live" && current?.run_status === "running"
              ? "is-live"
              : "")
          }
        >
          {status}
        </span>
      </div>
      <div className="toolbar busyness-controls">
        <ZoneSelect
          label="Zone d’arrivée"
          zones={zones}
          value={selectedZone}
          onChange={(value) => {
            if (value) {
              setLocalZone(value);
              onSelectZone?.(value);
              setSelectedHour(null);
            }
          }}
        />
        <label>
          Instant
          <select
            value={mode}
            onChange={(event) => {
              if (event.target.value === "snapshot" && current?.clock) {
                const value = nyTime(current.clock).input;
                setDraftAt(value);
                setAt(value);
              }
              setMode(event.target.value);
              setSelectedHour(null);
            }}
          >
            <option value="live">Suivre le rejeu</option>
            <option value="snapshot">Choisir une date et une heure</option>
          </select>
        </label>
        <label>
          De
          <select
            value={fromHour}
            onChange={(event) => {
              setFromHour(Number(event.target.value));
              setSelectedHour(null);
            }}
          >
            {Array.from({ length: toHour }, (_, hour) => (
              <option key={hour} value={hour}>
                {String(hour).padStart(2, "0")} h
              </option>
            ))}
          </select>
        </label>
        <label>
          À
          <select
            value={toHour}
            onChange={(event) => {
              setToHour(Number(event.target.value));
              setSelectedHour(null);
            }}
          >
            {Array.from(
              { length: 24 - fromHour },
              (_, index) => fromHour + index + 1,
            ).map((hour) => (
              <option key={hour} value={hour}>
                {String(hour).padStart(2, "0")} h
              </option>
            ))}
          </select>
        </label>
      </div>
      {mode === "snapshot" && (
        <form
          className="busyness-instant"
          onSubmit={(event) => {
            event.preventDefault();
            setAt(draftAt);
            setSelectedHour(null);
          }}
        >
          <label>
            Date et heure à observer
            <input
              type="datetime-local"
              min="2017-01-01T00:00"
              max="2026-09-30T23:59"
              value={draftAt}
              onChange={(event) => setDraftAt(event.target.value)}
              required
            />
          </label>
          <button className="primary" type="submit">
            Afficher
          </button>
        </form>
      )}
      <ResourceState
        loading={snapshot.loading}
        error={snapshot.error}
        onRetry={snapshot.refresh}
      />
      {!snapshot.loading && current?.status === "waiting" && (
        <p className="notice">
          {current.run_status
            ? "En attente des courses traitées du rejeu."
            : "Démarrez un rejeu dans Temps réel simulé, ou choisissez un instant historique."}
        </p>
      )}
      {day && (
        <>
          <div className="busyness-summary">
            <div>
              <strong>{dayLabel(day)}</strong>
              {windowStart && windowEnd && (
                <span>
                  {windowStart.label} – {windowEnd.label}
                </span>
              )}
            </div>
            {activeRow?.actual != null && (
              <div className="busyness-current">
                <strong>{count(activeRow.actual)} arrivées</strong>
                <span>Habituellement : {count(activeRow.typical, 1)}</span>
              </div>
            )}
          </div>
          <ResourceState
            loading={profile.loading}
            error={profile.error}
            onRetry={profile.refresh}
          />
          {!profile.loading && !profile.error && (
            <>
              <div className="chart-scroll">
                <svg
                  className="busyness-chart"
                  viewBox="0 0 900 355"
                  role="img"
                  aria-label="Affluence habituelle par heure et arrivées observées pendant le créneau choisi"
                >
                  {scale.ticks.map((tick) => (
                    <g key={tick}>
                      <line
                        x1={100}
                        x2={820}
                        y1={y(tick)}
                        y2={y(tick)}
                        className="grid-line"
                      />
                      <text x={83} y={y(tick) + 4} textAnchor="end">
                        {axisNumber(tick)}
                      </text>
                    </g>
                  ))}
                  <line x1={100} x2={820} y1={270} y2={270} className="axis" />
                  {visible.map((row, index) => (
                    <g
                      key={row.hour}
                      tabIndex={0}
                      role="button"
                      aria-label={`${row.hour} heures : ${row.actual != null ? count(row.actual) + " arrivées observées ; " : ""}${row.typical == null ? "référence insuffisante" : count(row.typical, 1) + " habituellement"}`}
                      onClick={() => setSelectedHour(row.hour)}
                      onFocus={() => setSelectedHour(row.hour)}
                      onKeyDown={(event) => {
                        if (event.key === "Enter" || event.key === " ") {
                          event.preventDefault();
                          setSelectedHour(row.hour);
                        }
                      }}
                      className="busyness-column"
                    >
                      {row.typical != null && (
                        <rect
                          x={x(index) - width / 2}
                          y={y(row.typical)}
                          width={width}
                          height={Math.max(1, 270 - y(row.typical))}
                          rx={4}
                          className="usual-bar"
                        />
                      )}
                      {row.actual != null && (
                        <rect
                          x={x(index) - width / 2}
                          y={y(row.actual)}
                          width={width}
                          height={Math.max(2, 270 - y(row.actual))}
                          rx={4}
                          className="live-bar"
                        />
                      )}
                      {row.hour === currentHour && hasCurrent && (
                        <circle
                          cx={x(index)}
                          cy={288}
                          r={3}
                          className="live-dot"
                        />
                      )}
                      {(visible.length <= 12 ||
                        index % 3 === 0 ||
                        index === visible.length - 1) && (
                        <text x={x(index)} y={309} textAnchor="middle">
                          {String(row.hour).padStart(2, "0")} h
                        </text>
                      )}
                      <title>{`${row.hour} h : ${count(row.typical, 1)} arrivées habituelles${row.actual != null ? ", " + count(row.actual) + " observées sur le créneau partiel" : ""}`}</title>
                    </g>
                  ))}
                  <text
                    transform="translate(25 160) rotate(-90)"
                    textAnchor="middle"
                    className="axis-title"
                  >
                    Arrivées de taxis (courses)
                  </text>
                  <text
                    x={460}
                    y={344}
                    textAnchor="middle"
                    className="axis-title"
                  >
                    Heure d’arrivée · New York
                  </text>
                </svg>
              </div>
              <div className="legend busyness-legend">
                <span>
                  <i className="usual-key" />
                  Affluence habituelle
                </span>
                <span>
                  <i className="live-key" />
                  {mode === "live" ? "Rejeu observé" : "Instant choisi"}
                </span>
              </div>
              {inspected && (
                <div className="busyness-readout">
                  <strong>
                    {String(inspected.hour).padStart(2, "0")} h
                    {inspected.partial && windowEnd
                      ? ` · jusqu’à ${windowEnd.label}`
                      : "–" +
                        String(inspected.hour + 1).padStart(2, "0") +
                        " h"}
                  </strong>
                  <span>
                    {inspected.actual == null
                      ? "Habituellement " +
                        count(inspected.typical, 1) +
                        " arrivées"
                      : count(inspected.actual) +
                        " arrivées · habituellement " +
                        count(inspected.typical, 1)}
                  </span>
                </div>
              )}
              {catchingUp && current?.replay_clock && current.clock && (
                <p className="caption">
                  Rejeu à {nyTime(current.replay_clock).label} · arrivées
                  traitées jusqu’à {nyTime(current.clock).label}.
                </p>
              )}
              {reference?.status === "insufficient_history" ? (
                <p className="caption">
                  Pas assez de journées antérieures comparables.
                </p>
              ) : (
                <p className="caption">
                  Moyenne des {reference?.reference_days.length ?? 0} mêmes
                  jours de semaine précédents. Le créneau en cours est comparé
                  sur la même durée.
                </p>
              )}
              {hasCurrent &&
                !visible.some((row) => row.hour === currentHour) && (
                  <button
                    className="text-button"
                    onClick={() => {
                      setFromHour(0);
                      setToHour(24);
                    }}
                  >
                    Afficher le créneau observé
                  </button>
                )}
            </>
          )}
        </>
      )}
    </section>
  );
}
