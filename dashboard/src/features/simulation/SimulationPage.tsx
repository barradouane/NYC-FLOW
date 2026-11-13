import { useState } from "react";
import { useResource } from "../../hooks/useResource";
import { api } from "../../lib/api";
import { CalendarChart } from "../../components/CalendarChart";
import { BusynessPanel } from "../../components/BusynessPanel";
import { ResourceState, ZoneSelect } from "../../components/ZoneSelect";
import { count, dayLabel, mobility } from "../../lib/mobility";
import type { ActivityCalendar, Recent } from "../../lib/mobility";
import type { ZonesResponse } from "../../lib/types";

const states: Record<string, string> = {
  queued: "En attente",
  preparing: "Préparation",
  running: "En cours",
  paused: "En pause",
  completed: "Terminé",
  stopped: "Arrêté",
  failed: "Échec",
  error: "Erreur",
};

const inputTime = (value: string) =>
  new Date(value)
    .toLocaleString("sv-SE", {
      timeZone: "America/New_York",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
    })
    .replace(" ", "T");

export default function SimulationPage({
  zones,
}: {
  zones?: ZonesResponse | null;
}) {
  const [tab, setTab] = useState("busyness");
  const [calendarZone, setCalendarZone] = useState<number | undefined>();
  const [form, setForm] = useState({
    start: "2026-09-01T08:00",
    end: "2026-09-01T09:00",
    speed: 60,
  });
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const recent = useResource(
    (signal) => mobility<Recent>("recent", {}, signal),
    [],
    3000,
  );
  const run = recent.data?.run;
  const dateKey = run
    ? new Date(run.clock).toLocaleDateString("sv-SE", {
        timeZone: "America/New_York",
      })
    : undefined;
  const calendar = useResource(
    (signal) =>
      run && tab === "calendar"
        ? mobility<ActivityCalendar>("calendar", { zone: calendarZone }, signal)
        : Promise.resolve(null),
    [run?.id, dateKey, calendarZone, tab],
    0,
    run && tab === "calendar"
      ? { key: `calendar:${run.id}:${dateKey}:${calendarZone ?? 0}` }
      : undefined,
  );
  const act = async (action: () => Promise<unknown>) => {
    setBusy(true);
    setError(null);
    try {
      await action();
      recent.refresh();
    } catch (failure) {
      setError(
        failure instanceof Error ? failure.message : "Action impossible.",
      );
    } finally {
      setBusy(false);
    }
  };
  const active =
    !!run && ["queued", "preparing", "running", "paused"].includes(run.status);
  const clock = run
    ? new Date(run.clock).toLocaleString("fr-FR", {
        timeZone: "America/New_York",
        dateStyle: "medium",
        timeStyle: "medium",
      })
    : "Aucun rejeu créé";
  const busiest = calendar.data?.days
    ?.filter((day) => day.estimate != null)
    .sort((a, b) => b.estimate! - a.estimate!)[0];
  return (
    <>
      <div className="page-heading">
        <div>
          <p className="eyebrow">REJOUER POUR COMPRENDRE</p>
          <h1>La ville, au fil des courses.</h1>
          <p>
            Un flux historique rejoué à vitesse choisie, des observations
            actualisées en continu.
          </p>
        </div>
        <span className="badge">Temps réel simulé</span>
      </div>
      <section className="panel replay-panel">
        <div className="clock-row">
          <div>
            <span
              className={
                "status-dot " + (run?.status === "running" ? "running" : "")
              }
            />
            <strong>{clock}</strong>
            <span className="muted"> · New York</span>
          </div>
          <span className="badge">
            {run ? (states[run.status] ?? run.status) : "Prêt"}
          </span>
        </div>
        <form
          className="filters"
          onSubmit={(event) => {
            event.preventDefault();
            void act(() => api.startSimulation(form));
          }}
        >
          <label>
            Début · New York
            <input
              type="datetime-local"
              min="2017-01-01T00:00"
              max="2026-09-30T23:59"
              value={active ? inputTime(run.start_at) : form.start}
              onChange={(e) => setForm({ ...form, start: e.target.value })}
              required
              disabled={active}
            />
          </label>
          <label>
            Fin · New York
            <input
              type="datetime-local"
              min={form.start}
              max="2026-10-01T00:00"
              value={active ? inputTime(run.end_at) : form.end}
              onChange={(e) => setForm({ ...form, end: e.target.value })}
              required
              disabled={active}
            />
          </label>
          <label>
            Vitesse
            <select
              value={active ? run.speed : form.speed}
              onChange={(e) => {
                const speed = Number(e.target.value);
                setForm({ ...form, speed });
                if (active)
                  void act(() => api.controlSimulation("speed", speed));
              }}
              disabled={
                busy || (!!run && ["queued", "preparing"].includes(run.status))
              }
            >
              {[1, 10, 60, 300, 600, 3600].map((speed) => (
                <option key={speed} value={speed}>
                  ×{speed}
                </option>
              ))}
            </select>
          </label>
          {!active && (
            <button type="submit" className="primary" disabled={busy}>
              Démarrer le rejeu
            </button>
          )}
          {run?.status === "running" && (
            <button
              type="button"
              disabled={busy}
              onClick={() => void act(() => api.controlSimulation("pause"))}
            >
              Pause
            </button>
          )}
          {run?.status === "paused" && (
            <button
              type="button"
              className="primary"
              disabled={busy}
              onClick={() => void act(() => api.controlSimulation("resume"))}
            >
              Reprendre
            </button>
          )}
          {active && (
            <button
              type="button"
              disabled={busy}
              onClick={() => void act(() => api.controlSimulation("stop"))}
            >
              Arrêter
            </button>
          )}
        </form>
        {run && (
          <div className="pipeline-strip">
            <span>
              Préparées <b>{count(run.prepared)}</b>
            </span>
            <span>
              Kafka <b>{count(run.produced)}</b>
            </span>
            <span>
              Traitées <b>{count(run.processed)}</b>
            </span>
            <span>
              Vitesse <b>×{run.speed}</b>
            </span>
            <span>
              Fenêtre récente <b>{count(recent.data?.total)} courses</b>
            </span>
          </div>
        )}
        {(error || run?.error) && (
          <p className="notice error" role="alert">
            {error || run?.error}
          </p>
        )}
        <p className="caption">
          Les courses arrivent dans le flux à la fin du trajet. L’affluence
          observée compte les arrivées dans chaque zone.
        </p>
        {run && dateKey && dateKey < "2017-03-01" && (
          <p className="notice">
            Ce rejeu se situe au début du dataset : les comparaisons disposent
            de peu de passé. Pour disposer de huit semaines de référence,
            arrêtez ce rejeu et choisissez une date plus tardive.{" "}
            <button type="button" onClick={() => setTab("busyness")}>
              Voir l’affluence observée
            </button>
          </p>
        )}
      </section>
      <div className="tabs" role="tablist" aria-label="Analyses du rejeu">
        {[
          ["busyness", "Affluence par zone"],
          ["calendar", "Les jours à venir"],
        ].map(([key, title]) => (
          <button
            role="tab"
            aria-selected={tab === key}
            className={tab === key ? "active" : ""}
            key={key}
            onClick={() => setTab(key)}
          >
            {title}
          </button>
        ))}
      </div>
      <ResourceState
        loading={recent.loading}
        error={recent.error}
        onRetry={recent.refresh}
      />
      {!run && !recent.loading && (
        <p className="notice">
          Choisissez une période pour démarrer. À partir de mars 2017, plusieurs
          semaines antérieures permettent déjà des comparaisons.
        </p>
      )}
      {tab === "busyness" && <BusynessPanel zones={zones} />}
      {run && tab === "calendar" && (
        <section className="panel">
          <div className="section-title">
            <div>
              <h2>Quels jours pourraient concentrer les départs ?</h2>
              <p>
                Une estimation par jours comparables, avec les effets des jours
                fériés déjà observés.
              </p>
            </div>
            <ZoneSelect
              label="Périmètre"
              all
              zones={zones}
              value={calendarZone}
              onChange={setCalendarZone}
            />
          </div>
          <ResourceState
            loading={calendar.loading || calendar.data?.status === "warming"}
            error={calendar.error}
            onRetry={calendar.refresh}
          />
          {calendar.data?.status === "ready" &&
            !calendar.loading &&
            !calendar.error && (
              <>
                {busiest && (
                  <p className="finding">
                    Parmi les sept jours à venir, activité estimée la plus forte
                    le <strong>{dayLabel(busiest.date)}</strong> : environ{" "}
                    <strong>{count(busiest.estimate)} départs</strong> sur le
                    périmètre sélectionné.
                  </p>
                )}
                <CalendarChart data={calendar.data} />
              </>
            )}
        </section>
      )}
    </>
  );
}
