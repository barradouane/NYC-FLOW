from pyspark.sql import functions as F

SOURCE_COLUMNS = {
    "vendor_id": ("VendorID",),
    "pickup": ("tpep_pickup_datetime",),
    "dropoff": ("tpep_dropoff_datetime",),
    "passenger_count": ("passenger_count",),
    "trip_distance": ("trip_distance",),
    "rate_code_id": ("RatecodeID", "rate_code_id"),
    "store_and_fwd_flag": ("store_and_fwd_flag",),
    "location_id": ("PULocationID",),
    "dropoff_id": ("DOLocationID",),
    "payment_type": ("payment_type",),
    "fare_amount": ("fare_amount",),
    "extra": ("extra",),
    "mta_tax": ("mta_tax",),
    "tip_amount": ("tip_amount",),
    "tolls_amount": ("tolls_amount",),
    "improvement_surcharge": ("improvement_surcharge",),
    "total_amount": ("total_amount",),
    "congestion_surcharge": ("congestion_surcharge",),
    "airport_fee": ("airport_fee", "AirportFee"),
    "cbd_congestion_fee": ("cbd_congestion_fee",),
    "request_source": ("request_source",),
}
MONEY_FIELDS = (
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
)
FIELD_LABELS = {
    "vendor_id": "Fournisseur",
    "pickup": "Date de départ",
    "dropoff": "Date d'arrivée",
    "passenger_count": "Passagers",
    "trip_distance": "Distance",
    "rate_code_id": "Code tarifaire",
    "store_and_fwd_flag": "Transmission différée",
    "location_id": "Zone de départ",
    "dropoff_id": "Zone d'arrivée",
    "payment_type": "Paiement",
    "fare_amount": "Tarif compteur",
    "extra": "Suppléments",
    "mta_tax": "Taxe MTA",
    "tip_amount": "Pourboire enregistré",
    "tolls_amount": "Péages",
    "improvement_surcharge": "Contribution amélioration",
    "total_amount": "Montant total",
    "congestion_surcharge": "Supplément congestion",
    "airport_fee": "Frais aéroport",
    "cbd_congestion_fee": "Frais CBD",
    "request_source": "Source de demande",
}
INTEGER_FIELDS = {
    "vendor_id",
    "passenger_count",
    "rate_code_id",
    "location_id",
    "dropoff_id",
    "payment_type",
}


def source_column_map(raw):
    names = {name.lower(): name for name in raw.columns}
    return {
        canonical: next((names[alias.lower()] for alias in aliases if alias.lower() in names), None)
        for canonical, aliases in SOURCE_COLUMNS.items()
    }


def normalize_taxi_frame(raw):
    mapping = source_column_map(raw)
    expressions = []
    for canonical, actual in mapping.items():
        kind = (
            "timestamp_ntz"
            if canonical in {"pickup", "dropoff"}
            else "int"
            if canonical in INTEGER_FIELDS
            else "string"
            if canonical in {"store_and_fwd_flag", "request_source"}
            else "double"
        )
        value = F.col(actual).try_cast(kind) if actual else F.lit(None).cast(kind)
        if kind == "double":
            value = F.when((~F.isnan(value)) & (F.abs(value) < 1e12), value)
        expressions.append(value.alias(canonical))
    frame = raw.select(*expressions)
    return frame.withColumn(
        "duration_minutes", F.timestamp_diff("SECOND", "pickup", "dropoff") / 60
    ).withColumn(
        "speed_mph",
        F.col("trip_distance")
        * 60
        / F.when(F.col("duration_minutes") > 0, F.col("duration_minutes")),
    )


def retained_taxi_frame(frame, month):
    year, number = map(int, month.split("-"))
    next_year, next_month = (year + 1, 1) if number == 12 else (year, number + 1)
    return frame.where(
        (F.col("pickup") >= F.lit(f"{month}-01").cast("timestamp_ntz"))
        & (F.col("pickup") < F.lit(f"{next_year:04d}-{next_month:02d}-01").cast("timestamp_ntz"))
        & F.col("location_id").between(1, 263)
        & F.col("dropoff_id").between(1, 263)
        & F.col("duration_minutes").between(1, 360)
        & (F.col("trip_distance") > 0)
        & F.col("speed_mph").between(0.1, 80)
    )
