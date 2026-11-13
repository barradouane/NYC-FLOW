import json
from datetime import UTC, datetime

import redis

from traffic.config import Settings


def now_iso():
    return datetime.now(UTC).isoformat()


class Cache:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.client = redis.Redis.from_url(settings.redis_url, decode_responses=True)

    def initialize(self):
        self.client.ping()

    def heartbeat(self, name, status, detail=""):
        self.client.set(
            f"flow:service:{name}",
            json.dumps(
                {"name": name, "status": status, "detail": detail[:2000], "updated_at": now_iso()}
            ),
            ex=120,
        )
