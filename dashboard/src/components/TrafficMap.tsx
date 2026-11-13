import { useEffect, useMemo, useRef } from "react";
import type { RefObject } from "react";
import {
  GeoJSON,
  MapContainer,
  ScaleControl,
  TileLayer,
  useMap,
} from "react-leaflet";
import type { GeoJSON as LeafletGeoJSON, Layer, PathOptions } from "leaflet";
import type { ZoneCollection } from "../lib/types";
import { logScale, scaleColor } from "../lib/scales";
import { ColorLegend } from "./ChartGuide";

function ResizeMap({
  zones,
  layer,
}: {
  zones?: ZoneCollection | null;
  layer: RefObject<LeafletGeoJSON | null>;
}) {
  const map = useMap();
  useEffect(() => {
    map.invalidateSize();
    const bounds = layer.current?.getBounds();
    if (bounds?.isValid()) map.fitBounds(bounds, { padding: [15, 15] });
  }, [map, zones, layer]);
  return null;
}

export function TrafficMap({
  zones,
  zoneValues,
  selectedZone,
  onSelectZone,
}: {
  zones?: ZoneCollection | null;
  zoneValues?: Map<number, number>;
  selectedZone?: number;
  onSelectZone?: (id: number) => void;
}) {
  const layer = useRef<LeafletGeoJSON>(null);
  const select = useRef(onSelectZone);
  select.current = onSelectZone;
  const scale = useMemo(
    () => logScale(Math.max(0, ...Array.from(zoneValues?.values() ?? []))),
    [zoneValues],
  );
  const style = (feature?: GeoJSON.Feature): PathOptions => {
    const id = Number(
      feature?.properties?.LocationID ?? feature?.properties?.location_id,
    );
    const value = zoneValues?.get(id);
    return {
      fillColor: value == null ? "#dce5e7" : scaleColor(scale.fraction(value)),
      fillOpacity: 0.88,
      color: selectedZone === id ? "#233f45" : "#7d9c96",
      weight: selectedZone === id ? 2.5 : 0.5,
    };
  };
  useEffect(() => {
    layer.current?.setStyle(style);
    layer.current?.eachLayer((item: Layer & { feature?: GeoJSON.Feature }) => {
      const feature = item.feature;
      const id = Number(
        feature?.properties?.LocationID ?? feature?.properties?.location_id,
      );
      const value = zoneValues?.get(id);
      const tooltip = document.createElement("span");
      tooltip.textContent = `${id} · ${feature?.properties?.zone ?? feature?.properties?.Zone ?? "Zone"} · ${value == null ? "Sans données" : value.toLocaleString("fr-FR", { maximumFractionDigits: 1 }) + " départs moyens/jour"}`;
      item.bindTooltip(tooltip);
    });
  }, [zoneValues, selectedZone, zones]);
  return (
    <>
      <MapContainer
        center={[40.738, -73.952]}
        zoom={11}
        minZoom={9}
        maxZoom={18}
        scrollWheelZoom={false}
        preferCanvas
        className="traffic-map"
      >
        <TileLayer
          url="https://tile.openstreetmap.org/{z}/{x}/{y}.png"
          attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>'
        />
        <ResizeMap zones={zones} layer={layer} />
        <ScaleControl position="bottomleft" imperial={false} />
        {zones && (
          <GeoJSON
            ref={layer}
            data={zones}
            style={style}
            onEachFeature={(feature, item) => {
              const id = Number(
                feature.properties?.LocationID ??
                  feature.properties?.location_id,
              );
              item.on("click", () => select.current?.(id));
            }}
          />
        )}
      </MapContainer>
      <ColorLegend
        scale={scale}
        label="Départs moyens par jour (courses/jour)"
        logarithmic
      />
    </>
  );
}
