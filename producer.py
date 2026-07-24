import json
import random
import time
import uuid
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

from schema import DIAGNOSIS_CODES, INSURANCE_TYPES, SEVERITIES, EVENT_TYPES

fake = Faker()

# ── Config ──────────────────────────────────────────
BOOTSTRAP_SERVER = "localhost:9092"
TOPIC = "patient-admissions"

# Fraction of events (0.0-1.0) intentionally corrupted so the consumer's
# dead-letter-queue path can be exercised on demand. Leave at 0.0 for
# normal runs.
BAD_DATA_RATE = 0.0

# ── Producer Setup ────────────────────────────────────
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVER,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    linger_ms=20,
    batch_size=32 * 1024,
    compression_type="gzip",
)

# ── Data Generator ────────────────────────────────────
def generate_patient_event():
    return {
        "event_id": str(uuid.uuid4()),
        "patient_id": f"P-{random.randint(10000, 99999)}",
        "event_type": random.choice(EVENT_TYPES),
        "timestamp": datetime.utcnow().isoformat(),
        "diagnosis_code": random.choice(DIAGNOSIS_CODES),
        "hospital_id": f"H-{random.randint(100, 999)}",
        "insurance_type": random.choice(INSURANCE_TYPES),
        "severity": random.choice(SEVERITIES),
        "age": random.randint(18, 95),
        "state": fake.state_abbr(),
    }


def corrupt_event(event):
    """Simulate a malformed upstream record for DLQ testing."""
    corruption = random.choice(["severity", "age", "missing_patient_id"])
    if corruption == "severity":
        event["severity"] = "unknown"
    elif corruption == "age":
        event["age"] = random.choice([-5, 999])
    else:
        event["patient_id"] = None
    return event

# ── Main Loop ─────────────────────────────────────────
print("🏥 Healthcare Producer Started...")
print(f"📡 Sending to topic: {TOPIC}")
print("Press Ctrl+C to stop\n")

count = 0
while True:
    event = generate_patient_event()
    key = event["patient_id"]
    if BAD_DATA_RATE and random.random() < BAD_DATA_RATE:
        event = corrupt_event(event)
    producer.send(TOPIC, key=key, value=event)
    producer.flush()
    count += 1
    print(f"✅ Sent event #{count}: "
          f"Patient {event['patient_id']} | "
          f"{event['event_type']} | "
          f"{event['severity']} severity")
    time.sleep(2)