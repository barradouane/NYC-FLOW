export interface ZoneCollection extends GeoJSON.FeatureCollection {
  features: (GeoJSON.Feature & {
    properties: {
      LocationID?: number;
      location_id?: number;
      zone?: string;
      Zone?: string;
      borough?: string;
      Borough?: string;
    };
  })[];
}

export interface ZonesResponse {
  zones: { location_id: number; borough: string; zone: string }[];
  geojson: ZoneCollection | null;
}

export interface SimulationRun {
  id: string;
  status: string;
  start_at: string;
  end_at: string;
  clock: string;
  speed: number;
  produced: number;
  processed: number;
  prepared: number;
  error: string | null;
}
