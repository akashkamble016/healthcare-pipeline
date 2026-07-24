# Healthcare Streaming Pipeline

An end-to-end streaming data pipeline built to practice the concepts behind
handling high-volume transaction streams: partitioning, exactly-once-ish
sinks, windowed aggregation, and dead-letter handling. Simulates a hospital
network emitting patient events (admissions, discharges, lab results,
prescriptions) in real time.

## Architecture

```
producer.py --(key=patient_id)--> [patient-admissions topic, 6 partitions]
                                          |
                                   consumer (Spark Structured Streaming,
                                   containerized)
                                          |
                        +----------------+----------------------+
                        |                                        |
                 validate_event()                          (valid records)
                        |                                        |
                 invalid -> dlq_events table          +----------+-----------+
                                                       |                     |
                                              enrich (risk_score,   windowed aggregation
                                              age_group, flag)      (1-min tumble by
                                                       |             hospital+severity)
                                          patient_events table      hospital_admission_stats table
                                          (upsert on event_id)      (upsert on window+hospital+severity)
```

| Component | Tech | Role |
|---|---|---|
| `producer.py` | kafka-python, Faker | Generates synthetic patient events, publishes to Kafka |
| Kafka + Zookeeper | Confluent images | Durable, partitioned event log |
| `consumer.py` | PySpark Structured Streaming | Validates, enriches, aggregates, writes to Postgres |
| Postgres | postgres:16 | Sink for raw events, windowed stats, and dead-lettered records |

## Repo layout

```
producer.py           Kafka producer — generates and sends patient events
consumer.py            Spark Structured Streaming consumer
schema.py              Shared value sets + validate_event() business-rule validation
scripts/create_topics.py  Creates Kafka topics with explicit partition counts
db/init.sql             Postgres DDL, auto-run on first container start
docker-compose.yml       Zookeeper, Kafka, Postgres, and the containerized consumer
Dockerfile.consumer      Image for the consumer service
requirements.txt         Python deps (for the producer / native runs)
```

## Running it

```bash
docker compose up -d --build   # zookeeper, kafka, postgres, consumer
python scripts/create_topics.py  # one-time: creates topics with the right partition counts
pip install -r requirements.txt  # for running producer.py on the host
python producer.py
```

Query results:

```bash
docker exec -it postgres psql -U healthcare -d healthcare
# SELECT * FROM patient_events ORDER BY processed_at DESC LIMIT 10;
# SELECT * FROM hospital_admission_stats ORDER BY window_start DESC LIMIT 10;
# SELECT * FROM dlq_events ORDER BY failed_at DESC LIMIT 10;
```

To exercise the dead-letter path, set `BAD_DATA_RATE = 0.3` (or similar) near
the top of `producer.py` and restart it — a fraction of events will be
corrupted (bad severity, out-of-range age, missing patient ID) and should
land in `dlq_events` instead of `patient_events`.

To test idempotency, restart the consumer mid-stream
(`docker compose restart consumer`) and confirm `patient_events` row counts
don't jump — the checkpoint resumes from the last committed offset and the
upsert `ON CONFLICT` makes replays a no-op.

## Design decisions (and the trade-offs)

**Partitioning by `patient_id`.** The producer keys every message by
`patient_id`, so all of one patient's events land on the same partition and
stay in order relative to each other. The topic has 6 partitions even though
throughput here is low — the point is to model a partitioning strategy that
would actually matter at real volume, not to brute-force scale on a laptop.

**`foreachBatch` + manual upsert instead of Spark's JDBC writer.** Spark's
built-in JDBC `DataFrameWriter` can only append or overwrite — it has no
`ON CONFLICT` support. Every sink here uses `foreachBatch` with `psycopg2`
to do a real upsert keyed on a natural unique key (`event_id` for raw
events, `window_start + hospital_id + severity` for aggregates). Combined
with Spark's checkpointing (which guarantees each micro-batch is retried,
not skipped, after a crash), this gets you idempotent, effectively-once
writes on top of Kafka's at-least-once delivery — without needing a
transactional sink or two-phase commit.

**Validation as a UDF, not schema strictness.** The Spark `StructType` used
to parse Kafka's JSON only describes *shape* (are the fields the right
type), not business validity. `schema.validate_event()` is a separate
business-rule check (valid severity, sane age range, known diagnosis code)
applied via a UDF, and its result is used to split the stream into a valid
branch (enriched and written to `patient_events`) and an invalid branch
(written to `dlq_events` with the reason). This mirrors how you'd separate
"structurally parseable" from "semantically correct" in a real pipeline.

**Watermarking for the windowed aggregation.** `hospital_admission_stats`
groups by a 1-minute tumbling window with a 2-minute watermark on event
time. Without a watermark, Structured Streaming would have to keep
aggregation state for every window forever, since a late-arriving event
could always update an old window. The watermark tells Spark "I won't
accept data more than 2 minutes late," which bounds state size and lets old
window state be dropped safely — the standard trade-off between
completeness and memory usage in stream processing.

**Containerized consumer.** Native PySpark on Windows crashed on every
UDF execution (verified with a bare 5-line reproduction, unrelated to this
project's code) with no diagnostic output. Running the consumer as a Docker
service alongside Kafka/Postgres sidesteps the whole class of Windows/JVM/
Python-worker interop issues, and is also a more realistic deployment shape
than "run a Spark job directly on a laptop." Kafka needed a second listener
(`PLAINTEXT_INTERNAL`, advertised as `kafka:29092`) because a container
can't reach the broker via `localhost`, and the host can't reach it via the
`kafka` hostname — both listeners are open on the same broker.

## Known simplifications / what would change at real scale

- **`collect()` to the driver in `foreachBatch`.** Each micro-batch is
  pulled into the driver and upserted with a single `psycopg2` connection.
  Fine at this volume; at real throughput you'd use `foreachPartition` with
  a connection pool so writes happen in parallel from the executors instead
  of serializing through the driver.
- **No schema registry.** Events are plain JSON with an inline `StructType`.
  A production pipeline with multiple producers/consumers evolving
  independently would want Avro/Protobuf with a schema registry (e.g.
  Confluent Schema Registry) to enforce compatibility and avoid silent
  breakage when a producer adds/changes a field.
- **Single-broker Kafka, single-node Postgres.** No replication factor
  above 1, no read replicas. Fine for learning the processing logic; not
  representative of durability at real scale.
- **No monitoring/alerting stack.** No Prometheus/Grafana, no consumer lag
  dashboards. Worth adding if you want to talk about observability in an
  interview, but out of scope for this pass.
