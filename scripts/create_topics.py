"""Explicitly create Kafka topics with a real partition count.

Kafka's auto-create (enabled in docker-compose.yml) defaults to a single
partition, which defeats the point of demonstrating a partitioning strategy.
Run this once after `docker compose up -d` and before starting the
producer/consumer.
"""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

BOOTSTRAP_SERVER = "localhost:9092"

TOPICS = [
    NewTopic(name="patient-admissions", num_partitions=6, replication_factor=1),
    NewTopic(name="patient-admissions-dlq", num_partitions=3, replication_factor=1),
]


def main():
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVER, client_id="topic-setup")
    try:
        admin.create_topics(new_topics=TOPICS, validate_only=False)
        print("Created topics:", ", ".join(t.name for t in TOPICS))
    except TopicAlreadyExistsError:
        print("Topics already exist, skipping.")
    finally:
        admin.close()


if __name__ == "__main__":
    main()
