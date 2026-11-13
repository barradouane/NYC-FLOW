import { useEffect, useMemo, useRef, useState } from "react";
import type { ZonesResponse } from "../lib/types";
import { count } from "../lib/mobility";
import { linearScale, logScale, scaleColor } from "../lib/scales";
import { ColorLegend } from "./ChartGuide";

export function FlowMatrix({
  counts,
  zones,
  onRoute,
}: {
  counts: number[];
  zones?: ZonesResponse | null;
  onRoute?: (origin: number, destination: number) => void;
}) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const [level, setLevel] = useState("borough");
  const [size, setSize] = useState(24);
  const [rowOffset, setRowOffset] = useState(0);
  const [colOffset, setColOffset] = useState(0);
  const [share, setShare] = useState(false);
  const [origin, setOrigin] = useState(161);
  const [destination, setDestination] = useState(236);
  const [hover, setHover] = useState<[number, number] | null>(null);
  const order = useMemo(
    () =>
      [...(zones?.zones ?? [])]
        .filter((zone) => zone.location_id <= 263)
        .sort(
          (a, b) =>
            a.borough.localeCompare(b.borough) || a.location_id - b.location_id,
        ),
    [zones],
  );
  const groups = useMemo(() => {
    if (level === "zone")
      return order.map((zone) => ({
        label: String(zone.location_id),
        name: zone.zone,
        members: [zone.location_id],
      }));
    return [...new Set(order.map((zone) => zone.borough))].map((borough) => ({
      label: borough === "EWR" ? "Newark" : borough,
      name: borough,
      members: order
        .filter((zone) => zone.borough === borough)
        .map((zone) => zone.location_id),
    }));
  }, [level, order]);
  const matrix = useMemo(() => {
    const index = new Map(
      groups.flatMap((group, bucket) =>
        group.members.map((id) => [id, bucket] as const),
      ),
    );
    const values = new Array(groups.length ** 2).fill(0);
    for (let originId = 1; originId <= 263; originId++) {
      const row = index.get(originId);
      if (row === undefined) continue;
      for (let destinationId = 1; destinationId <= 263; destinationId++) {
        const column = index.get(destinationId);
        if (column !== undefined)
          values[row * groups.length + column] +=
            counts[(originId - 1) * 263 + destinationId - 1] || 0;
      }
    }
    return values;
  }, [counts, groups]);
  const totals = useMemo(
    () =>
      groups.map((_, row) =>
        matrix
          .slice(row * groups.length, (row + 1) * groups.length)
          .reduce((a, b) => a + b, 0),
      ),
    [groups, matrix],
  );
  const scale = useMemo(
    () => (share ? linearScale(100) : logScale(Math.max(0, ...matrix))),
    [share, matrix],
  );
  const visibleSize = level === "borough" ? groups.length : size;
  const rows = useMemo(
    () => groups.map((_, i) => i).slice(rowOffset, rowOffset + visibleSize),
    [groups, rowOffset, visibleSize],
  );
  const columns = useMemo(
    () => groups.map((_, i) => i).slice(colOffset, colOffset + visibleSize),
    [groups, colOffset, visibleSize],
  );
  const left = 104,
    top = 68,
    width = 520;
  useEffect(() => {
    const element = canvas.current,
      context = element?.getContext("2d");
    if (!element || !context) return;
    const ratio = window.devicePixelRatio || 1;
    if (element.width !== 700 * ratio) {
      element.width = 700 * ratio;
      element.height = 645 * ratio;
    }
    context.setTransform(ratio, 0, 0, ratio, 0, 0);
    context.clearRect(0, 0, 700, 645);
    if (!rows.length || !columns.length) return;
    rows.forEach((row, y) =>
      columns.forEach((column, x) => {
        const value = matrix[row * groups.length + column] || 0;
        context.fillStyle = scaleColor(
          scale.fraction(share ? (value / (totals[row] || 1)) * 100 : value),
        );
        context.fillRect(
          left + (x * width) / columns.length,
          top + (y * width) / rows.length,
          width / columns.length + 0.2,
          width / rows.length + 0.2,
        );
      }),
    );
    context.fillStyle = "#526b73";
    context.font = "11px system-ui";
    const step = visibleSize > 40 ? 20 : 1;
    rows.forEach((row, y) => {
      if (y % step === 0 || y === rows.length - 1) {
        context.textAlign = "right";
        context.fillText(
          groups[row].label,
          left - 10,
          top + ((y + 0.55) * width) / rows.length,
        );
      }
    });
    columns.forEach((column, x) => {
      if (x % step === 0 || x === columns.length - 1) {
        context.save();
        context.translate(
          left + ((x + 0.5) * width) / columns.length,
          top - 12,
        );
        if (level === "zone") {
          context.rotate(-Math.PI / 2);
          context.textAlign = "left";
        } else context.textAlign = "center";
        context.fillText(groups[column].label, 0, 0);
        context.restore();
      }
    });
    context.font = "12px system-ui";
    context.textAlign = "center";
    context.fillText(
      level === "borough"
        ? "Secteur d’arrivée →"
        : "Zone d’arrivée · code TLC →",
      left + width / 2,
      18,
    );
    context.save();
    context.translate(16, top + width / 2);
    context.rotate(-Math.PI / 2);
    context.fillText(
      level === "borough" ? "Secteur de départ" : "Zone de départ · code TLC",
      0,
      0,
    );
    context.restore();
    context.strokeStyle = "#cad8d9";
    context.strokeRect(left, top, width, width);
  }, [matrix, groups, rows, columns, totals, scale, share, level, visibleSize]);
  const chooseLevel = (value: string) => {
    setLevel(value);
    setRowOffset(0);
    setColOffset(0);
    setHover(null);
  };
  const focus = (id: number, axis: "row" | "column") => {
    const index = order.findIndex((zone) => zone.location_id === id);
    if (level === "zone" && size < 263)
      (axis === "row" ? setRowOffset : setColOffset)(
        Math.floor(index / size) * size,
      );
    setHover(null);
  };
  const name = (id: number) => {
    const zone = order.find((item) => item.location_id === id);
    return zone ? `${id} · ${zone.zone}` : String(id);
  };
  const value = counts[(origin - 1) * 263 + destination - 1] || 0;
  const originTotal = counts
    .slice((origin - 1) * 263, origin * 263)
    .reduce((a, b) => a + b, 0);
  const hoveredValue = hover
    ? matrix[hover[0] * groups.length + hover[1]] || 0
    : 0;
  const pager = (
    axis: "row" | "column",
    offset: number,
    update: (value: number) => void,
  ) => (
    <div className="matrix-pager">
      <span>
        {axis === "row" ? "Départs" : "Arrivées"} · {offset + 1}–
        {Math.min(offset + size, groups.length)} / {groups.length}
      </span>
      <button
        disabled={offset === 0}
        aria-label={`Page précédente des ${axis === "row" ? "départs" : "arrivées"}`}
        onClick={() => {
          update(Math.max(0, offset - size));
          setHover(null);
        }}
      >
        ←
      </button>
      <button
        disabled={offset + size >= groups.length}
        aria-label={`Page suivante des ${axis === "row" ? "départs" : "arrivées"}`}
        onClick={() => {
          update(offset + size);
          setHover(null);
        }}
      >
        →
      </button>
    </div>
  );
  return (
    <div>
      <div className="toolbar">
        <label>
          Niveau de lecture
          <select value={level} onChange={(e) => chooseLevel(e.target.value)}>
            <option value="borough">Vue d’ensemble · boroughs et Newark</option>
            <option value="zone">Détail · les 263 zones TLC</option>
          </select>
        </label>
        <label>
          Valeur représentée
          <select
            value={share ? "share" : "count"}
            onChange={(e) => setShare(e.target.value === "share")}
          >
            <option value="count">Nombre de courses</option>
            <option value="share">Part des départs de l’origine (%)</option>
          </select>
        </label>
        {level === "zone" && (
          <label>
            Lisibilité
            <select
              value={size}
              onChange={(e) => {
                setSize(Number(e.target.value));
                setRowOffset(0);
                setColOffset(0);
                setHover(null);
              }}
            >
              <option value={24}>24 zones par axe</option>
              <option value={263}>Vue globale des 263 zones</option>
            </select>
          </label>
        )}
      </div>
      {level === "zone" && size < 263 && (
        <div className="matrix-pages">
          {pager("row", rowOffset, setRowOffset)}
          {pager("column", colOffset, setColOffset)}
        </div>
      )}
      <div className="matrix-layout">
        <div>
          <div className="matrix-canvas-scroll">
            <canvas
              ref={canvas}
              width={700}
              height={645}
              className="matrix"
              aria-label="Matrice dirigée des courses : départs en lignes et arrivées en colonnes. Les sélecteurs donnent les valeurs exactes pour chaque zone."
              onMouseLeave={() => setHover(null)}
              onMouseMove={(event) => {
                const bounds = event.currentTarget.getBoundingClientRect();
                const x =
                    ((event.clientX - bounds.left) * 700) / bounds.width - left,
                  y =
                    ((event.clientY - bounds.top) * 645) / bounds.height - top;
                const row = rows[Math.floor((y / width) * rows.length)],
                  column = columns[Math.floor((x / width) * columns.length)];
                setHover(
                  x >= 0 &&
                    y >= 0 &&
                    x < width &&
                    y < width &&
                    row !== undefined &&
                    column !== undefined
                    ? [row, column]
                    : null,
                );
              }}
              onClick={() => {
                if (!hover) return;
                if (level === "borough") {
                  const row = order.findIndex(
                      (zone) =>
                        zone.location_id === groups[hover[0]].members[0],
                    ),
                    column = order.findIndex(
                      (zone) =>
                        zone.location_id === groups[hover[1]].members[0],
                    );
                  setLevel("zone");
                  setSize(24);
                  setRowOffset(Math.floor(row / 24) * 24);
                  setColOffset(Math.floor(column / 24) * 24);
                  setHover(null);
                } else {
                  const from = groups[hover[0]].members[0],
                    to = groups[hover[1]].members[0];
                  setOrigin(from);
                  setDestination(to);
                  onRoute?.(from, to);
                }
              }}
            />
          </div>
          <ColorLegend
            scale={scale}
            percent={share}
            logarithmic={!share}
            label={
              share
                ? "Part des départs de chaque origine (%)"
                : "Nombre de courses entre départ et arrivée"
            }
          />
          <div className="matrix-readout" aria-live="polite">
            {hover ? (
              <>
                <strong>
                  {groups[hover[0]]?.label} → {groups[hover[1]]?.label}
                </strong>
                <span>
                  {count(hoveredValue)} courses ·{" "}
                  {totals[hover[0]]
                    ? count((hoveredValue / totals[hover[0]]) * 100, 2) +
                      " % des départs"
                    : "Part non définie : aucun départ"}
                </span>
              </>
            ) : level === "borough" ? (
              "Survolez une cellule ; cliquez pour explorer ses zones TLC."
            ) : (
              "Chaque code est une catégorie géographique. Sélectionnez une cellule pour lire sa relation."
            )}
          </div>
        </div>
        <aside className="matrix-detail">
          <h3>Lire une relation précise</h3>
          <label>
            Zone de départ
            <select
              value={origin}
              onChange={(e) => {
                setOrigin(Number(e.target.value));
                focus(Number(e.target.value), "row");
              }}
            >
              {order.map((zone) => (
                <option key={zone.location_id} value={zone.location_id}>
                  {name(zone.location_id)}
                </option>
              ))}
            </select>
          </label>
          <label>
            Zone d’arrivée
            <select
              value={destination}
              onChange={(e) => {
                setDestination(Number(e.target.value));
                focus(Number(e.target.value), "column");
              }}
            >
              {order.map((zone) => (
                <option key={zone.location_id} value={zone.location_id}>
                  {name(zone.location_id)}
                </option>
              ))}
            </select>
          </label>
          <div className="route-detail">
            <strong>
              {name(origin)} → {name(destination)}
            </strong>
            <b>{count(value)} courses</b>
            <span>
              {originTotal
                ? count((value / originTotal) * 100, 2) +
                  " % des départs de l’origine"
                : "Aucun départ pour cette origine"}
            </span>
          </div>
          {onRoute && (
            <button
              className="primary"
              onClick={() => onRoute(origin, destination)}
            >
              Comparer les durées
            </button>
          )}
          <p className="caption">
            Toutes les 263 zones restent accessibles. La vue par borough
            additionne leurs relations ; la diagonale est incluse.
          </p>
        </aside>
      </div>
    </div>
  );
}
