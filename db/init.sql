CREATE TABLE IF NOT EXISTS patient_events (
    event_id        UUID PRIMARY KEY,
    patient_id      TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    event_timestamp TIMESTAMP NOT NULL,
    diagnosis_code  TEXT,
    hospital_id     TEXT NOT NULL,
    insurance_type  TEXT,
    severity        TEXT,
    age             INTEGER,
    state           TEXT,
    risk_score      INTEGER,
    age_group       TEXT,
    high_risk_flag  TEXT,
    processed_at    TIMESTAMP NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_patient_events_hospital ON patient_events (hospital_id);
CREATE INDEX IF NOT EXISTS idx_patient_events_patient ON patient_events (patient_id);

CREATE TABLE IF NOT EXISTS hospital_admission_stats (
    window_start TIMESTAMP NOT NULL,
    window_end   TIMESTAMP NOT NULL,
    hospital_id  TEXT NOT NULL,
    severity     TEXT NOT NULL,
    event_count  BIGINT NOT NULL,
    updated_at   TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, hospital_id, severity)
);

CREATE TABLE IF NOT EXISTS dlq_events (
    id           SERIAL PRIMARY KEY,
    raw_value    TEXT,
    error_reason TEXT,
    failed_at    TIMESTAMP NOT NULL DEFAULT now()
);
