import { lazy, Suspense, useState } from "react";
import { useResource } from "../hooks/useResource";
import { api } from "../lib/api";

const HistoricalPage = lazy(
  () => import("../features/historical/HistoricalPage"),
);
const SimulationPage = lazy(
  () => import("../features/simulation/SimulationPage"),
);

export function App() {
  const [view, setView] = useState(
    window.location.hash === "#simulation" ? "simulation" : "historical",
  );
  const zones = useResource((signal) => api.zones(signal));
  const navigate = (next: string) => {
    setView(next);
    window.history.replaceState(
      null,
      "",
      next === "historical" ? "#historique" : "#simulation",
    );
  };
  return (
    <div className="app">
      <header className="app-header">
        <a
          className="brand"
          href="#historique"
          onClick={(event) => {
            event.preventDefault();
            navigate("historical");
          }}
        >
          flow<span>nyc</span>
          <small>YELLOW TAXI OBSERVATORY</small>
        </a>
        <nav aria-label="Navigation principale">
          <button
            className={view === "historical" ? "active" : ""}
            onClick={() => navigate("historical")}
          >
            Historique
          </button>
          <button
            className={view === "simulation" ? "active" : ""}
            onClick={() => navigate("simulation")}
          >
            Temps réel simulé
          </button>
        </nav>
        <span className="header-meta">NYC · 2017–2026</span>
      </header>
      <main>
        {zones.error && (
          <p className="notice error">
            {zones.error} <button onClick={zones.refresh}>Réessayer</button>
          </p>
        )}
        <Suspense fallback={<p className="notice">Chargement de la vue…</p>}>
          {view === "historical" ? (
            <HistoricalPage zones={zones.data} />
          ) : (
            <SimulationPage zones={zones.data} />
          )}
        </Suspense>
      </main>
      <footer>
        TLC Yellow Taxi · janvier 2017 – septembre 2026{" "}
        <span>HDFS → Spark → Kafka → Redis · aucun modèle entraîné</span>
      </footer>
    </div>
  );
}
