-- GridPulse schema. Safe to run more than once.
-- Local Postgres runs it automatically on first start; for Supabase run
-- `python -m pipeline.init_db` (the consumers also apply it on startup).

-- Part 3: one row per smart-meter reading. Columns mirror the event fields.
CREATE TABLE IF NOT EXISTS meter_readings (
    reading_id      TEXT PRIMARY KEY,
    meter_id        TEXT             NOT NULL,
    building_type   TEXT             NOT NULL,
    neighborhood    TEXT             NOT NULL,
    event_ts        TIMESTAMPTZ      NOT NULL,
    sim_time        TIMESTAMP        NOT NULL,
    power_kw        DOUBLE PRECISION NOT NULL,
    voltage_v       DOUBLE PRECISION NOT NULL,
    outdoor_temp_c  DOUBLE PRECISION NOT NULL,
    fault_injected  BOOLEAN          NOT NULL,
    kafka_partition INTEGER          NOT NULL,
    kafka_offset    BIGINT           NOT NULL,
    ingested_at     TIMESTAMPTZ      NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS meter_readings_event_ts_idx ON meter_readings (event_ts DESC);
CREATE INDEX IF NOT EXISTS meter_readings_meter_ts_idx ON meter_readings (meter_id, event_ts DESC);

-- Part 4: derived result. Tumbling 1-minute windows of grid load per building type.
-- The open window is upserted every few seconds (is_final = false) and frozen
-- once the event-time watermark passes its end (is_final = true).
CREATE TABLE IF NOT EXISTS grid_load_minute (
    window_start   TIMESTAMPTZ      NOT NULL,
    window_end     TIMESTAMPTZ      NOT NULL,
    building_type  TEXT             NOT NULL,
    readings       INTEGER          NOT NULL,
    meters         INTEGER          NOT NULL,
    avg_kw         DOUBLE PRECISION NOT NULL,
    peak_kw        DOUBLE PRECISION NOT NULL,
    total_load_kw  DOUBLE PRECISION NOT NULL,
    is_final       BOOLEAN          NOT NULL,
    updated_at     TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, building_type)
);

-- Bonus: sequential model output. One row per scored reading.
CREATE TABLE IF NOT EXISTS meter_forecasts (
    reading_id     TEXT PRIMARY KEY,
    meter_id       TEXT             NOT NULL,
    building_type  TEXT             NOT NULL,
    event_ts       TIMESTAMPTZ      NOT NULL,
    actual_kw      DOUBLE PRECISION NOT NULL,
    forecast_kw    DOUBLE PRECISION,
    residual_kw    DOUBLE PRECISION,
    z_score        DOUBLE PRECISION,
    is_anomaly     BOOLEAN          NOT NULL,
    anomaly_kind   TEXT,
    model_ready    BOOLEAN          NOT NULL DEFAULT TRUE,  -- false during a meter's warm-up (excluded from evaluation)
    fault_injected BOOLEAN          NOT NULL,
    scored_at      TIMESTAMPTZ      NOT NULL DEFAULT now()
);
ALTER TABLE meter_forecasts ADD COLUMN IF NOT EXISTS model_ready BOOLEAN NOT NULL DEFAULT TRUE;
CREATE INDEX IF NOT EXISTS meter_forecasts_event_ts_idx ON meter_forecasts (event_ts DESC);
CREATE INDEX IF NOT EXISTS meter_forecasts_meter_ts_idx ON meter_forecasts (meter_id, event_ts DESC);
