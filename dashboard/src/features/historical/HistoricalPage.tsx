import { lazy, Suspense, useMemo, useState } from "react";
import { useResource } from "../../hooks/useResource";
import { ZoneRanking } from "../../components/ZoneRanking";
import { BusynessPanel } from "../../components/BusynessPanel";
import { FlowMatrix } from "../../components/FlowMatrix";
import { ResourceState } from "../../components/ZoneSelect";
import { count, dayLabel, mobility } from "../../lib/mobility";
import type { Activity, Flows } from "../../lib/mobility";
import type { ZonesResponse } from "../../lib/types";

const TrafficMap = lazy(() =>
  import("../../components/TrafficMap").then((module) => ({
    default: module.TrafficMap,
  })),
);

export default function HistoricalPage({
  zones,
}: {
  zones?: ZonesResponse | null;
}) {
  const [tab, setTab] = useState("activity");
  const [draft, setDraft] = useState({
    start: "2017-01-01",
    end: "2026-09-30",
  });
  const [filters, setFilters] = useState(draft);
  const [selectedZone, setSelectedZone] = useState<number | undefined>();
  const activity = useResource(
    (signal) => mobility<Activity>("history", filters, signal),
    [filters.start, filters.end],
    0,
    { key: `history:${filters.start}:${filters.end}:0` },
  );
  const flows = useResource(
    (signal) =>
      tab === "flows"
        ? mobility<Flows>("flows", filters, signal)
        : Promise.resolve(null),
    [filters.start, filters.end, tab],
    0,
    tab === "flows"
      ? { key: `flows:${filters.start}:${filters.end}` }
      : undefined,
  );
  const values = useMemo(
    () =>
      new Map(
        (activity.data?.zones ?? []).map((zone) => [
          zone.location_id,
          zone.mean_daily,
        ]),
      ),
    [activity.data],
  );
  return (
    <>
      <div className="page-heading">
        <div>
          <p className="eyebrow">LIRE LES RYTHMES DE LA VILLE</p>
          <h1>Les trajets, à travers les années.</h1>
          <p>Les départs et les connexions des taxis jaunes.</p>
        </div>
        <span className="badge">Historique</span>
      </div>
      <form
        className="filters panel"
        onSubmit={(event) => {
          event.preventDefault();
          setFilters({ ...draft });
        }}
      >
        <label>
          Du
          <input
            type="date"
            min="2017-01-01"
            max="2026-09-30"
            value={draft.start}
            onChange={(event) =>
              setDraft({ ...draft, start: event.target.value })
            }
            required
          />
        </label>
        <label>
          Au
          <input
            type="date"
            min={draft.start}
            max="2026-09-30"
            value={draft.end}
            onChange={(event) =>
              setDraft({ ...draft, end: event.target.value })
            }
            required
          />
        </label>
        <button className="primary" type="submit">
          Appliquer
        </button>
        <button
          type="button"
          onClick={() => {
            const next = { start: "2017-01-01", end: "2026-09-30" };
            setDraft(next);
            setFilters(next);
          }}
        >
          Tout l’historique
        </button>
      </form>
      <div className="tabs" role="tablist" aria-label="Analyses historiques">
        {[
          ["activity", "Activité par zone"],
          ["flows", "Connexions"],
        ].map(([key, title]) => (
          <button
            key={key}
            role="tab"
            aria-selected={tab === key}
            className={tab === key ? "active" : ""}
            onClick={() => setTab(key)}
          >
            {title}
          </button>
        ))}
      </div>
      {tab === "activity" && (
        <>
          <ResourceState
            loading={activity.loading || activity.data?.status === "warming"}
            error={activity.error}
            empty={activity.data?.status === "empty"}
            onRetry={activity.refresh}
          />
          {!activity.loading &&
            !activity.error &&
            activity.data?.status === "ready" && (
              <>
                <div className="summary-strip">
                  <strong>{count(activity.data.trips)} courses</strong>
                  <span>
                    {count(activity.data.coverage?.days)} journées couvertes
                  </span>
                  <span>
                    {dayLabel(activity.data.coverage!.start)} →{" "}
                    {dayLabel(activity.data.coverage!.end)}
                  </span>
                </div>
                <section className="panel">
                  <div className="section-title">
                    <div>
                      <h2>Où commencent les courses ?</h2>
                      <p>
                        Départs moyens par jour. Cliquez une zone pour
                        l’explorer.
                      </p>
                    </div>
                  </div>
                  <Suspense
                    fallback={
                      <div className="map-loading">Chargement de la carte…</div>
                    }
                  >
                    <TrafficMap
                      zones={zones?.geojson}
                      zoneValues={values}
                      selectedZone={selectedZone}
                      onSelectZone={setSelectedZone}
                    />
                  </Suspense>
                </section>
              </>
            )}
          <BusynessPanel
            zones={zones}
            zone={selectedZone}
            onSelectZone={setSelectedZone}
            initialAt={filters.end + "T12:00"}
          />
          {!activity.loading &&
            !activity.error &&
            activity.data?.status === "ready" && (
              <section className="panel">
                <ZoneRanking
                  rows={activity.data.zones ?? []}
                  zones={zones}
                  onSelect={setSelectedZone}
                />
              </section>
            )}
        </>
      )}
      {tab === "flows" && (
        <section className="panel">
          <div className="section-title">
            <div>
              <h2>Quelles zones sont connectées ?</h2>
              <p>Les courses entre chaque origine et destination.</p>
            </div>
            <strong>{count(flows.data?.total)} courses</strong>
          </div>
          <ResourceState
            loading={flows.loading}
            error={flows.error}
            onRetry={flows.refresh}
          />
          {flows.data?.status === "building" && (
            <p className="notice">
              {flows.data.months}/{flows.data.expected_months} mois préparés.
              Les volumes sont encore partiels.
            </p>
          )}
          {flows.data && !flows.loading && !flows.error && (
            <FlowMatrix counts={flows.data.counts} zones={zones} />
          )}
        </section>
      )}
    </>
  );
}
