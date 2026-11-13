import json

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from traffic.cache import Cache
from traffic.config import Settings


def main() -> None:
    settings = Settings.from_env()
    Cache(settings).initialize()
    admin = KafkaAdminClient(
        bootstrap_servers=settings.kafka_bootstrap_servers.split(","), client_id="traffic-bootstrap"
    )
    try:
        existing = set(admin.list_topics())
        topics = [
            NewTopic(name, 1, 1, topic_configs={"retention.ms": "259200000"})
            for name in (
                settings.kafka_topic,
                settings.kafka_transformed_topic,
            )
            if name not in existing
        ]
        if topics:
            try:
                admin.create_topics(topics)
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()
    print(
        json.dumps(
            {
                "status": "ready",
                "cache": "ready",
                "topics": [
                    settings.kafka_topic,
                    settings.kafka_transformed_topic,
                ],
            }
        )
    )


if __name__ == "__main__":
    main()
