import os

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, when, current_timestamp, to_timestamp, window, udf
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, BooleanType
)

from schema import validate_event

# ── Config ────────────────────────────────────────────
# Defaults target running natively on the host; the containerized consumer
# service in docker-compose.yml overrides these to the in-network hostnames.
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
PG_CONFIG = dict(
    host=os.environ.get("PG_HOST", "localhost"), port=5432,
    dbname="healthcare", user="healthcare", password="healthcare",
)

# ── Spark Session ─────────────────────────────────────
spark = SparkSession.builder \
    .appName("HealthcarePipelineConsumer") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
            "org.postgresql:postgresql:42.7.3") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ── Schema ────────────────────────────────────────────
schema = StructType([
    StructField("event_id",        StringType(),  True),
    StructField("patient_id",      StringType(),  True),
    StructField("event_type",      StringType(),  True),
    StructField("timestamp",       StringType(),  True),
    StructField("diagnosis_code",  StringType(),  True),
    StructField("hospital_id",     StringType(),  True),
    StructField("insurance_type",  StringType(),  True),
    StructField("severity",        StringType(),  True),
    StructField("age",             IntegerType(), True),
    StructField("state",           StringType(),  True),
])

validation_schema = StructType([
    StructField("is_valid", BooleanType(), False),
    StructField("reason",   StringType(),  True),
])


def _validate(event_id, patient_id, hospital_id, event_type, severity, age, diagnosis_code):
    is_valid, reason = validate_event({
        "event_id": event_id,
        "patient_id": patient_id,
        "hospital_id": hospital_id,
        "event_type": event_type,
        "severity": severity,
        "age": age,
        "diagnosis_code": diagnosis_code,
    })
    return (is_valid, reason)


validate_udf = udf(_validate, validation_schema)

# ── Read From Kafka ───────────────────────────────────
print("🏥 Starting Healthcare Consumer...")
print("📡 Reading from topic: patient-admissions\n")

raw_stream = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", "patient-admissions") \
    .option("startingOffsets", "earliest") \
    .load()

# ── Parse JSON (keep raw string alongside for DLQ) ────
parsed_df = raw_stream.select(
    col("value").cast("string").alias("raw_value"),
    from_json(col("value").cast("string"), schema).alias("data")
).select("raw_value", "data.*")

# ── Watermark for windowed aggregation ────────────────
watermarked_df = parsed_df \
    .withColumn("event_timestamp", to_timestamp(col("timestamp"))) \
    .withWatermark("event_timestamp", "2 minutes")

# ── Validation split: good records vs. dead-letter ────
validated_df = watermarked_df.withColumn(
    "validation",
    validate_udf(
        col("event_id"), col("patient_id"), col("hospital_id"),
        col("event_type"), col("severity"), col("age"), col("diagnosis_code")
    )
)

valid_df = validated_df.filter(col("validation.is_valid")).drop("validation")
invalid_df = validated_df.filter(~col("validation.is_valid"))

# ── Transformations (on valid records only) ───────────

# 1. Add Risk Score
risk_df = valid_df.withColumn(
    "risk_score",
    when(col("severity") == "critical", 4)
    .when(col("severity") == "high",     3)
    .when(col("severity") == "medium",   2)
    .otherwise(1)
)

# 2. Add Age Group
age_df = risk_df.withColumn(
    "age_group",
    when(col("age") < 18,  "pediatric")
    .when(col("age") < 40, "young_adult")
    .when(col("age") < 60, "middle_aged")
    .otherwise("senior")
)

# 3. Flag High Risk Patients
final_df = age_df.withColumn(
    "high_risk_flag",
    when(
        (col("risk_score") >= 3) & (col("age") > 60),
        "HIGH RISK"
    ).otherwise("normal")
).withColumn("processed_at", current_timestamp())

# ── Windowed Aggregation: admissions per hospital/severity per minute ─
agg_df = valid_df.groupBy(
    window(col("event_timestamp"), "1 minute"),
    col("hospital_id"),
    col("severity"),
).count()


# ── Postgres sinks (foreachBatch upserts) ─────────────
# Batches are collected to the driver for simplicity — fine at this
# volume. A production version at real scale would use foreachPartition
# with a connection pool so writes happen from the executors.

def get_pg_connection():
    return psycopg2.connect(**PG_CONFIG)


def write_patient_events(batch_df, batch_id):
    rows = batch_df.select(
        "event_id", "patient_id", "event_type", "event_timestamp", "diagnosis_code",
        "hospital_id", "insurance_type", "severity", "age", "state",
        "risk_score", "age_group", "high_risk_flag", "processed_at",
    ).collect()
    if not rows:
        return
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO patient_events (
                    event_id, patient_id, event_type, event_timestamp, diagnosis_code,
                    hospital_id, insurance_type, severity, age, state,
                    risk_score, age_group, high_risk_flag, processed_at
                ) VALUES %s
                ON CONFLICT (event_id) DO NOTHING
            """, [tuple(r) for r in rows])
        conn.commit()
    finally:
        conn.close()
    print(f"✅ [patient_events] batch {batch_id}: {len(rows)} rows")


def write_hospital_stats(batch_df, batch_id):
    rows = batch_df.select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "hospital_id", "severity", "count",
    ).collect()
    if not rows:
        return
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO hospital_admission_stats (
                    window_start, window_end, hospital_id, severity, event_count
                ) VALUES %s
                ON CONFLICT (window_start, hospital_id, severity)
                DO UPDATE SET event_count = EXCLUDED.event_count, updated_at = now()
            """, [tuple(r) for r in rows])
        conn.commit()
    finally:
        conn.close()
    print(f"📊 [hospital_admission_stats] batch {batch_id}: {len(rows)} windows")


def write_dlq(batch_df, batch_id):
    rows = batch_df.select(
        "raw_value", col("validation.reason").alias("error_reason")
    ).collect()
    if not rows:
        return
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO dlq_events (raw_value, error_reason) VALUES %s
            """, [tuple(r) for r in rows])
        conn.commit()
    finally:
        conn.close()
    print(f"⚠️  [dlq_events] batch {batch_id}: {len(rows)} rejected records")


# ── Start streaming queries ───────────────────────────
raw_query = final_df.writeStream \
    .foreachBatch(write_patient_events) \
    .outputMode("append") \
    .option("checkpointLocation", "./checkpoints/raw") \
    .trigger(processingTime="5 seconds") \
    .start()

agg_query = agg_df.writeStream \
    .foreachBatch(write_hospital_stats) \
    .outputMode("update") \
    .option("checkpointLocation", "./checkpoints/agg") \
    .trigger(processingTime="5 seconds") \
    .start()

dlq_query = invalid_df.writeStream \
    .foreachBatch(write_dlq) \
    .outputMode("append") \
    .option("checkpointLocation", "./checkpoints/dlq") \
    .trigger(processingTime="5 seconds") \
    .start()

print("✅ Consumer running — waiting for messages...")
spark.streams.awaitAnyTermination()
