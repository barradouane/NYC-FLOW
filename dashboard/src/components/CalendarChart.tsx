import { useState } from "react";
import { axisNumber, linearScale } from "../lib/scales";
import { count, dayLabel } from "../lib/mobility";
import type { ActivityCalendar } from "../lib/mobility";

export function CalendarChart({ data }: { data: ActivityCalendar }) {
  const [selected, setSelected] = useState(0);
  const scale = linearScale(
    Math.max(
      0,
      ...data.days.map((day) => Math.max(day.estimate ?? 0, day.q3 ?? 0)),
    ),
  );
  const y = (value: number) => 280 - scale.fraction(value) * 230;
  const x = (index: number) => 142 + index * 101;
  const current = data.days[selected];
  return (
    <>
      <div className="chart-scroll">
        <svg
          className="calendar-chart"
          viewBox="0 0 900 390"
          role="img"
          aria-label="Nombre de départs estimés pour chacun des sept jours à venir, avec quartiles historiques"
        >
          {scale.ticks.map((tick) => (
            <g key={tick}>
              <line
                x1={90}
                x2={810}
                y1={y(tick)}
                y2={y(tick)}
                className="grid-line"
              />
              <text x={76} y={y(tick) + 4} textAnchor="end">
                {axisNumber(tick)}
              </text>
            </g>
          ))}
          <line x1={90} x2={810} y1={280} y2={280} className="axis" />
          <line x1={90} x2={90} y1={50} y2={280} className="axis" />
          {data.days.map((day, index) => (
            <g
              key={day.date}
              tabIndex={0}
              role="button"
              aria-label={`${dayLabel(day.date)} : ${day.estimate == null ? "historique insuffisant" : count(day.estimate) + " départs estimés"}`}
              aria-pressed={selected === index}
              onClick={() => setSelected(index)}
              onKeyDown={(event) => {
                if (event.key === "Enter" || event.key === " ") {
                  event.preventDefault();
                  setSelected(index);
                }
              }}
              className="forecast-bar"
            >
              {day.estimate != null ? (
                <>
                  <rect
                    x={x(index) - 25}
                    y={y(day.estimate)}
                    width={50}
                    height={280 - y(day.estimate)}
                    rx={3}
                    fill={day.holiday ? "#c8934a" : "#237f72"}
                    opacity={selected === index ? 1 : 0.55}
                  />
                  {day.q1 != null && day.q3 != null && (
                    <g stroke="#4c656b" strokeWidth={1.5}>
                      <line
                        x1={x(index)}
                        x2={x(index)}
                        y1={y(day.q1)}
                        y2={y(day.q3)}
                      />
                      <line
                        x1={x(index) - 7}
                        x2={x(index) + 7}
                        y1={y(day.q1)}
                        y2={y(day.q1)}
                      />
                      <line
                        x1={x(index) - 7}
                        x2={x(index) + 7}
                        y1={y(day.q3)}
                        y2={y(day.q3)}
                      />
                    </g>
                  )}
                </>
              ) : (
                <text x={x(index)} y={263} textAnchor="middle">
                  ND
                </text>
              )}
              <text x={x(index)} y={306} textAnchor="middle">
                {new Date(day.date + "T12:00:00").toLocaleDateString("fr-FR", {
                  weekday: "short",
                })}
                <tspan x={x(index)} dy={17}>
                  {new Date(day.date + "T12:00:00").toLocaleDateString(
                    "fr-FR",
                    {
                      day: "2-digit",
                      month: "short",
                    },
                  )}
                </tspan>
              </text>
              <title>{`${dayLabel(day.date)} · ${day.holiday ?? "Jour ordinaire"} · ${count(day.estimate)} départs estimés`}</title>
            </g>
          ))}
          <text
            transform="translate(22 170) rotate(-90)"
            textAnchor="middle"
            className="axis-title"
          >
            Départs estimés (courses par jour)
          </text>
          <text x={450} y={370} textAnchor="middle" className="axis-title">
            Dates simulées · New York
          </text>
        </svg>
      </div>
      <div className="legend">
        <span>
          <i className="green" />
          Jour ordinaire
        </span>
        <span>
          <i className="orange" />
          Jour férié
        </span>
        <span>
          <i className="whisker" />
          Quartiles historiques (25 %–75 %)
        </span>
      </div>
      {current && (
        <div className="readout">
          <strong>
            {dayLabel(current.date)} · {current.holiday ?? "Jour ordinaire"}
          </strong>
          <span>
            {current.estimate == null
              ? "Historique comparable insuffisant"
              : `${count(current.estimate)} départs estimés`}
          </span>
          {current.estimate != null && (
            <span>
              {current.sample_days} jours de référence
              {current.holiday
                ? ` · ${current.holiday_editions} éditions passées`
                : ""}
            </span>
          )}
        </div>
      )}
    </>
  );
}
