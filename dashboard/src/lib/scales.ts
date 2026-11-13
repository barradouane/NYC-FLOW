export interface ChartScale {
  max: number;
  ticks: number[];
  fraction: (value: number) => number;
}

export function linearScale(maximum: number, target = 4): ChartScale {
  const rough = Math.max(maximum, 1) / target;
  const power = 10 ** Math.floor(Math.log10(rough));
  const step =
    ([1, 2, 2.5, 5, 10].find((value) => value * power >= rough) ?? 10) * power;
  const max = Math.ceil(Math.max(maximum, 1) / step) * step;
  return {
    max,
    ticks: Array.from({ length: Math.round(max / step) + 1 }, (_, index) =>
      Number((index * step).toPrecision(12)),
    ),
    fraction: (value) => Math.max(0, Math.min(1, value / max)),
  };
}

export function logScale(maximum: number): ChartScale {
  const max = 10 ** Math.max(0, Math.ceil(Math.log10(Math.max(1, maximum))));
  const ticks = [0];
  for (let value = 1; value <= max; value *= 10) ticks.push(value);
  return {
    max,
    ticks,
    fraction: (value) =>
      Math.max(0, Math.min(1, Math.log1p(value) / Math.log1p(max))),
  };
}

export function scaleColor(fraction: number) {
  const amount = Math.max(0, Math.min(1, fraction));
  const palette = [
    [255, 247, 214],
    [255, 209, 102],
    [245, 151, 72],
    [220, 82, 57],
    [143, 34, 62],
  ];
  const position = amount * (palette.length - 1);
  const index = Math.floor(position);
  const start = palette[index],
    end = palette[Math.min(index + 1, palette.length - 1)];
  return `rgb(${start.map((value, channel) => Math.round(value + (end[channel] - value) * (position - index))).join(",")})`;
}

export function axisNumber(value: number, compact = false) {
  if (compact && value >= 1000) {
    const divisor = value >= 1e9 ? 1e9 : value >= 1e6 ? 1e6 : 1000;
    const suffix = value >= 1e9 ? "Md" : value >= 1e6 ? "M" : "k";
    return (
      (value / divisor).toLocaleString("fr-FR", { maximumFractionDigits: 2 }) +
      " " +
      suffix
    );
  }
  return value.toLocaleString("fr-FR", {
    maximumFractionDigits: value < 1 ? 2 : value < 10 ? 1 : 0,
  });
}
