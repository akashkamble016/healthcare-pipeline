"""Canonical value sets and business-rule validation for patient events.

Shared by producer.py (to generate realistic values) and consumer.py (to
validate incoming records and route bad ones to the dead-letter queue).
This is separate from the Spark StructType in consumer.py, which only
describes JSON shape, not business validity.
"""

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

EVENT_TYPES = ["admission", "discharge", "lab_result", "prescription"]

MIN_AGE = 0
MAX_AGE = 120


def validate_event(row):
    """Check a parsed event dict against business rules.

    Returns (True, "") if valid, otherwise (False, reason).
    """
    if not row.get("event_id"):
        return False, "missing event_id"
    if not row.get("patient_id"):
        return False, "missing patient_id"
    if not row.get("hospital_id"):
        return False, "missing hospital_id"

    event_type = row.get("event_type")
    if event_type not in EVENT_TYPES:
        return False, f"invalid event_type: {event_type}"

    severity = row.get("severity")
    if severity not in SEVERITIES:
        return False, f"invalid severity: {severity}"

    age = row.get("age")
    if age is None or not (MIN_AGE <= age <= MAX_AGE):
        return False, f"invalid age: {age}"

    diagnosis_code = row.get("diagnosis_code")
    if diagnosis_code is not None and diagnosis_code not in DIAGNOSIS_CODES:
        return False, f"invalid diagnosis_code: {diagnosis_code}"

    return True, ""
