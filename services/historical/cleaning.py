from traffic.config import Settings
from traffic.enrichment import normalize_taxi_frame, retained_taxi_frame


def cleaned_month(spark, source):
    settings = Settings.from_env()
    input_path = (
        settings.hdfs_url + "/nyc-traffic/raw/yellow/" + source.parent.name + "/" + source.name
    )
    frame = normalize_taxi_frame(spark.read.parquet(input_path))
    return retained_taxi_frame(frame, source.stem[-7:])
