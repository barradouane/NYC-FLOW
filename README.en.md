# Flow NYC

[Français](README.md) · **English**

**538.7 million trips · 263 zones · 117 months**

Flow NYC compares average daily yellow taxi pickups across 263 New York City zones. Select a zone to explore passenger destinations, track arrivals by hour or replay a day using historical NYC TLC records.

![Average daily yellow taxi pickups by zone, September 1–7, 2026](docs/images/historique.png)

*Average daily pickups by zone, based on 710,488 trips from September 1–7, 2026.*

[Zone connections](docs/images/connexions.png) · [Replay](docs/images/simulation.png)

The screenshots show the current French-language interface. The descriptions below explain its pages and features in English.

## Data architecture

```mermaid
flowchart TD
    A["NYC TLC Parquet files"] --> B["History · HDFS and PySpark"]
    A --> C["Simulation · Trip replay"]
    B --> D["Zone and route metrics"]
    C --> E["Kafka"]
    E --> F["Spark Structured Streaming"]
    F --> G["Redis · Simulation state"]
    D --> H["FastAPI"]
    G --> H
    H --> I["React dashboard"]
```

**Historical analysis.** After [ingestion](services/historical/ingest.py) and cleaning, [PySpark](services/mobility/main.py) groups trips by origin and destination. Each month, the job reads the output back and compares the sum of trip counts with the number of valid input rows. A mismatch stops the job before it [publishes the metrics](services/mobility/rollups.py).

**Simulation.** The [replay service](services/replay/main.py) publishes historical trips to Kafka. [Spark Structured Streaming](services/streaming/main.py) updates recent events in Redis and archives the stream in HDFS.

**Example request.** To retrieve flows for the week shown on the map, the [dashboard](dashboard/src/lib/api.ts) can query the [API](services/api/main.py) without attaching a user token.

```http
GET /api/mobility/flows?start=2026-09-01&end=2026-09-07
```

## The data at a glance

| Key figure | Project coverage |
| --- | --- |
| Period covered | January 2017 to September 2026 |
| Months available | 117 |
| Trips included in the analysis | 538,690,434 |
| Pickup and drop-off zones | 263 |

Each trip records information such as its start and end times, distance, pickup zone and drop-off zone. Zones have a number and a name to help you locate them on the map.

The year 2026 covers only its first nine months. Comparisons between years should therefore use equivalent date ranges.

## Exploring the historical view

The **Historical view**, labelled **Historique**, lets you choose a date range and explore several questions.

### Where do trips begin?

A map shows the average number of daily pickups in each zone. It helps you identify the busiest areas and select a zone to explore further.

### Which zones are the busiest or quietest?

A ranking compares zones by their median daily pickups. The median is the middle value after the days have been ordered from least to most active. It describes a typical day while reducing the influence of unusually busy or quiet days.

You can sort the ranking in either direction to see the most active zones or those with the fewest pickups.

![Zones ranked by their median number of daily pickups](docs/images/classement-zones.png)

*During this week, JFK Airport had the highest median daily pickups.*

### Which zones are connected by trips?

The **Connections** view, labelled **Connexions**, shows journeys between pickup and drop-off areas. You can see the number of trips from one zone to another or the share of an origin zone’s pickups that end at a particular destination.

![Trip connections between origin and destination areas](docs/images/connexions.png)

### When does a zone receive the most trips?

The arrivals chart shows typical drop-offs by hour. You can also choose a date and time to examine a particular time slot and compare it with its usual activity.

![Typical and observed taxi arrivals in Midtown Center at a selected historical time](docs/images/affluence.png)

*Historical snapshot, labelled “Instant historique”: Midtown Center on September 1, 2026, at 8:59 a.m., New York time.*

## Following a day in the simulation

The **Simulated real-time** page, labelled **Temps réel simulé**, replays trips from a historical period you choose. Trips appear progressively in the order in which they ended. You can speed up the replay, pause it, resume it or stop it.

Here, “real-time” refers to the progress of the simulation. The observations describe the historical period selected.

![Controls for choosing a period, adjusting the replay speed and following the simulation](docs/images/simulation.png)

### Arrivals by zone

For a selected drop-off zone, the **Affluence par zone** chart compares:

- **Observed arrivals:** completed trips already included in the simulation’s observations.
- **Typical arrivals:** the average observed on previous dates falling on the same day of the week, when enough reference days are available.

Both values cover the same amount of time. If only twenty minutes of the current hour are available, the comparison uses those same twenty minutes from the reference days.

This activity measure counts yellow taxi drop-offs. It does not represent the number of people present in the neighbourhood.

### The days ahead

The **Days ahead** view, labelled **Les jours à venir**, estimates pickups for the seven days following the simulated date. It uses activity from comparable past days and the effects previously observed around certain US public holidays.

It helps you identify days that could be busier. The application indicates when there is not enough earlier data to support an estimate.

## Getting to know the application

1. Choose a date range in **Historique**.
2. Explore the map and sort zones by their activity.
3. Look at connections between pickup and drop-off zones in **Connexions**.
4. Open **Temps réel simulé**, choose a period and start the replay.
5. Watch arrivals in a selected zone and explore the estimates for the following days.

All displayed dates and times use New York time.

## Some observed results

The records for **September 1–7, 2026** include **710,488 analysed trips**.

During that week:

- **JFK Airport** recorded **35,223 pickups**.
- **Midtown Center** recorded **28,161 pickups**, an average of **4,023 per day**.

These figures illustrate the comparisons you can make between zones. Their rankings depend on the date range selected.

## Interpreting the results

The observations cover **yellow taxis**. They provide a view of their activity, with coverage that varies across areas and periods.

A high trip count indicates strong taxi activity. Establishing whether a traffic jam occurred would also require information about road traffic conditions.

Pickup and drop-off zones describe the endpoints of a journey. They do not reveal the streets actually taken.

Estimates for the days ahead are indicative and rely on historical patterns. Exceptional events can change actual activity levels.

## Data source

The trip records come from public data released by the **New York City Taxi and Limousine Commission**, the agency that oversees taxis and for-hire vehicles in New York City.

[Explore the NYC TLC trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
