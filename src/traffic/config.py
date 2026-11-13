import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


@dataclass(frozen=True, slots=True)
class Settings:
    project_root: Path
    redis_url: str
    analytics_url: str
    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_transformed_topic: str
    runtime_dir: Path
    warehouse_dir: Path
    reference_dir: Path
    hdfs_url: str
    log_level: str

    @classmethod
    def from_env(cls):
        root = Path(os.environ.get("TRAFFIC_PROJECT_ROOT", Path(__file__).resolve().parents[2]))
        load_dotenv(root / ".env", override=False)
        runtime = Path(os.environ.get("RUNTIME_DIR", str(root / ".runtime")))
        if not runtime.is_absolute():
            runtime = root / runtime
        return cls(
            root,
            os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"),
            os.environ.get("ANALYTICS_URL", "http://127.0.0.1:8001"),
            os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            os.environ.get("KAFKA_TOPIC", "traffic.taxi.raw"),
            os.environ.get("KAFKA_TRANSFORMED_TOPIC", "traffic.taxi.transformed"),
            runtime,
            runtime / "warehouse",
            root / "data" / "reference",
            os.environ.get("HDFS_URL", "hdfs://127.0.0.1:9000"),
            os.environ.get("LOG_LEVEL", "INFO"),
        )
