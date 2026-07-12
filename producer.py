import json
import random
import time
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

fake = Faker()

# ── Config ──────────────────────────────────────────
BOOTSTRAP_SERVER = "localhost:9092"
TOPIC = "patient-admissions"

# ── Producer Setup ────────────────────────────────────
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# ── Data Generator ────────────────────────────────────
DIAGNOSIS_CODES = [
    "I21.0",  # Heart Attack
    "J18.9",  # Pneumonia
    "E11.9",  # Type 2 Diabetes
    "I50.9",  # Heart Failure
    "J44.1",  # COPD
]

INSURANCE_TYPES = [
    "Medicare",
    "Medicaid",
    "Blue Cross",
    "Aetna",
    "United Health",
]

SEVERITIES = ["low", "medium", "high", "critical"]

def generate_patient_event():
    return {
        "patient_id": f"P-{random.randint(10000, 99999)}",
        "event_type": random.choice([
            "admission",
            "discharge",
            "lab_result",
            "prescription"
        ]),
        "timestamp": datetime.utcnow().isoformat(),
        "diagnosis_code": random.choice(DIAGNOSIS_CODES),
        "hospital_id": f"H-{random.randint(100, 999)}",
        "insurance_type": random.choice(INSURANCE_TYPES),
        "severity": random.choice(SEVERITIES),
        "age": random.randint(18, 95),
        "state": fake.state_abbr(),
    }

# ── Main Loop ─────────────────────────────────────────
print("🏥 Healthcare Producer Started...")
print(f"📡 Sending to topic: {TOPIC}")
print("Press Ctrl+C to stop\n")

count = 0
while True:
    event = generate_patient_event()
    producer.send(TOPIC, value=event)
    producer.flush()
    count += 1
    print(f"✅ Sent event #{count}: "
          f"Patient {event['patient_id']} | "
          f"{event['event_type']} | "
          f"{event['severity']} severity")
    time.sleep(2)