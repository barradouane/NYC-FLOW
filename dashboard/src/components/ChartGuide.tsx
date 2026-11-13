import type { ChartScale } from "../lib/scales";
import { axisNumber, scaleColor } from "../lib/scales";

export function ColorLegend({
  scale,
  label,
  logarithmic = false,
  percent = false,
}: {
  scale: ChartScale;
  label: string;
  logarithmic?: boolean;
  percent?: boolean;
}) {
  return (
    <div className="color-legend" aria-label={label}>
      <div className="legend-title">
        <strong>{label}</strong>
        <span>
          {logarithmic
            ? "Échelle logarithmique · zéro inclus"
            : "Échelle linéaire"}
        </span>
      </div>
      <div
        className="color-gradient"
        style={{
          background: `linear-gradient(to right, ${[0, 0.25, 0.5, 0.75, 1].map(scaleColor).join(", ")})`,
        }}
      />
      <div className="color-ticks">
        {scale.ticks.map((tick, index) => (
          <span
            key={tick}
            style={{
              left: `${scale.fraction(tick) * 100}%`,
              transform:
                index === 0
                  ? "none"
                  : index === scale.ticks.length - 1
                    ? "translateX(-100%)"
                    : "translateX(-50%)",
            }}
          >
            {axisNumber(tick, true)}
            {percent ? " %" : ""}
          </span>
        ))}
      </div>
      {scale.max >= 1000 && (
        <p className="scale-note">
          k = mille{scale.max >= 1e6 ? " · M = million" : ""}
          {scale.max >= 1e9 ? " · Md = milliard" : ""}
        </p>
      )}
    </div>
  );
}
