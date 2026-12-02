# ⚡ GridPulse: a real-time smart-meter grid monitor on Apache Kafka

**Live dashboard:** https://gridpulse-kafka-hx8b2ilpqb5e2bdvxbfetc.streamlit.app/ (Streamlit Community Cloud)

GridPulse streams electricity readings from 40 smart meters across a city into Apache Kafka. Consumers store every reading in Postgres, roll the stream up into per-minute grid load, and run an online forecasting model that flags faulty meters. A Streamlit dashboard shows all of it live.

> **Note on the live link:** the deployed dashboard reads from a Supabase database. The badge reads **Live** while the pipeline is running and **Paused** when it is not, in which case the page shows the most recent run. Every chart is populated either way.

![Dashboard overview](docs/dashboard-overview.jpg)

## Assignment checklist

| Requirement | Where it is met | Details |
|---|---|---|
| **1. Source and producer** | [`pipeline/producer.py`](pipeline/producer.py), [`grid_simulator.py`](pipeline/grid_simulator.py) | Smart-meter readings (not the lab's orders) from a modelled simulator with daily load curves, weather, correlated noise and faults. 10 fields, including a unique id (`reading_id`), timestamp (`timestamp`), category (`building_type`) and numeric (`power_kw`). It starts with one command (`scripts/run_pipeline.sh`) and streams about 240 events/min until stopped. See [§2](#2-data-source). |
| **2. Kafka** | [`docker-compose.yml`](docker-compose.yml) | Domain-named topic `meter-readings` (3 partitions). Each consumer has its own group: `meter-db-writer`, `grid-load-aggregator`, `meter-anomaly-detector`. The message key `meter_id` is justified in [§3, Message key](#message-key). |
| **3. Database** | [`db/schema.sql`](db/schema.sql), [`pipeline/db_writer.py`](pipeline/db_writer.py) | Table `meter_readings` has one typed column per event field (no JSON). The row count grew by about 240 per minute in every run. See [§8](#8-outcome). |
| **4. Stream processing** | [`pipeline/load_aggregator.py`](pipeline/load_aggregator.py) | 1-minute tumbling windows of grid load per building type, stored in the **table** `grid_load_minute` and published to the **second topic** `grid-load-per-minute`. They update every 5 s as events arrive; nothing is computed in the dashboard. See [§4](#4-stream-processing-per-minute-grid-load-derived-result). |
| **5. Streamlit dashboard** | [`dashboard/app.py`](dashboard/app.py) | Auto-refreshes every 3 s (no button), 6 summary numbers, 5 domain charts, and the part 4 result shown as a chart and a table. Deployed at the link above. See [§6](#6-dashboard). |
| **Repository and README** | this file, [`.env.example`](.env.example) | Architecture diagram in [§3](#3-architecture) and step-by-step run instructions in [§7](#7-run-it-yourself). No passwords or API keys are committed; real credentials live only in the gitignored `.env` and in Streamlit secrets. |
| **Bonus: Option B, sequential modelling** (Option A, Flink, not attempted) | [`pipeline/anomaly_detector.py`](pipeline/anomaly_detector.py) | Online Holt forecast per meter with z-score anomaly detection, stored in `meter_forecasts` and on the topic `meter-anomalies`, and shown on the dashboard with forecast vs. actual and precision/recall. Results and limitations are in [§5](#5-bonus-sequential-anomaly-detection) and [§8](#8-outcome). |

---

## 1. The story

A city utility watches the load on its distribution grid minute by minute. Every building has a smart meter that reports its power draw. Operators need to know three things:

1. **How much load is on the grid right now**, and which kinds of buildings drive it.
2. **How demand moves through the day**: offices ramp up at 8am, homes peak in the evening, hospitals and data centers never sleep.
3. **Which meters are misbehaving**: a surge from failing equipment, or a building that suddenly drops to zero because a breaker tripped.

GridPulse answers all three as the readings arrive, without waiting for a nightly batch job.

## 2. Data source

**Synthetic, domain-modelled generator** ([`pipeline/grid_simulator.py`](pipeline/grid_simulator.py)). No API key is needed, so the stream can run for as long as you like.

It is not uniform random. Each value comes from a model of how buildings use electricity:

| Ingredient | How it is modelled |
|---|---|
| Fleet | 40 meters: 12 residential, 8 office, 7 retail, 5 school, 4 hospital, 4 data center, spread over 5 neighborhoods. A log-normal size factor per building, so no two are the same. |
| Daily shape | A per-type load curve: offices and schools follow working hours (logistic ramps), homes have morning and evening peaks, hospitals have a mild daytime lift, data centers are flat. |
| Weather | A late-November temperature curve (about 2 °C at 5am, 13 °C at 3pm). Heating adds load in proportion to how far the temperature is below 15 °C. |
| Noise | AR(1) autocorrelated noise per meter, so consecutive readings are related, as in real meter data. |
| Voltage | 240 V nominal with sensor noise and a small sag under heavy load. |
| Faults | Injected about once every 150 readings: **SURGE** (demand 2.2–3.5× for 1–3 readings) or **OUTAGE** (power and voltage near 0 for 2–4 readings). |

**Accelerated clock:** one real second is one simulated minute (60×). A full day of demand plays out in 24 real minutes, so the dashboard shows real daily curves during a short demo. Each meter reports every 10 real seconds (10 simulated minutes). With staggered start times, that is a steady ~4 events/s and ~240 per minute. The stream runs until you stop it.

### Event schema (topic `meter-readings`)

| Field | Type | Example | Role |
|---|---|---|---|
| `reading_id` | string (UUID hex) | `aa5a9add8e9f4b74…` | **unique id** |
| `meter_id` | string | `MTR-OFF-03` | message key |
| `building_type` | string | `office` | **category** |
| `neighborhood` | string | `Downtown` | category |
| `timestamp` | ISO-8601 UTC | `2026-11-27T22:11:51.507+00:00` | **timestamp** (event time) |
| `sim_time` | ISO-8601 local | `2026-11-27T08:40:00` | simulated wall clock |
| `power_kw` | float | `183.42` | **numeric**: the measurement |
| `voltage_v` | float | `238.6` | numeric |
| `outdoor_temp_c` | float | `6.4` | numeric |
| `fault_injected` | bool | `false` | ground truth, used **only** to evaluate the detector |

## 3. Architecture

```mermaid
flowchart LR
    G["grid_simulator<br/>40 smart meters"] --> P["producer.py<br/>key = meter_id"]
    P --> T[("Kafka topic<br/>meter-readings<br/>3 partitions")]

    T --> W["db_writer<br/>group: meter-db-writer"]
    T --> A["load_aggregator<br/>group: grid-load-aggregator<br/>1-min tumbling windows"]
    T --> D["anomaly_detector<br/>group: meter-anomaly-detector<br/>Holt forecast + z-score"]

    W --> R[("meter_readings")]
    A --> L[("grid_load_minute")]
    A --> TL[("topic<br/>grid-load-per-minute")]
    D --> F[("meter_forecasts")]
    D --> TA[("topic<br/>meter-anomalies")]

    subgraph DB["Postgres (local Docker) / Supabase (deployed)"]
      R
      L
      F
    end

    DB --> S["Streamlit dashboard<br/>auto-refresh every 3 s"]
```

| Component | File | Kafka role |
|---|---|---|
| Producer | [`pipeline/producer.py`](pipeline/producer.py) | writes `meter-readings` (idempotent producer) |
| DB writer | [`pipeline/db_writer.py`](pipeline/db_writer.py) | group `meter-db-writer` |
| Stream processor | [`pipeline/load_aggregator.py`](pipeline/load_aggregator.py) | group `grid-load-aggregator`, writes `grid-load-per-minute` |
| Sequential model (bonus) | [`pipeline/anomaly_detector.py`](pipeline/anomaly_detector.py) | group `meter-anomaly-detector`, writes `meter-anomalies` |
| Dashboard | [`dashboard/app.py`](dashboard/app.py) | reads the database only |
| Infra | [`docker-compose.yml`](docker-compose.yml) | Kafka (KRaft), topic init, Kafka UI, Postgres 16 |

Each consumer has its **own consumer group**, so every one of them receives every reading and keeps its own offsets. Stopping the anomaly detector does not slow down the database writer.

### Message key

**The key is `meter_id`. Kafka sends all readings from one meter to the same partition in order, and both stateful consumers rely on that order: the anomaly model forecasts each meter's next reading from its previous ones, and the aggregator averages each meter's readings within a window.** If the consumers were scaled out to three instances, each meter's whole history would still go to one instance. 40 keys over 3 partitions spread the load evenly enough.

### Database

`meter_readings` has one typed column per event field (no JSON blobs), plus the Kafka partition and offset and an `ingested_at` timestamp for measuring latency. See [`db/schema.sql`](db/schema.sql). The DB writer commits Kafka offsets **only after** the database transaction commits, and inserts with `ON CONFLICT (reading_id) DO NOTHING`. A crash can replay a batch, but a reading is never lost or stored twice.

The connection string comes from `DATABASE_URL`. Moving from local Postgres to Supabase is an environment change only.

## 4. Stream processing: per-minute grid load (derived result)

[`load_aggregator.py`](pipeline/load_aggregator.py) is a consume → process → produce service:

- Readings are grouped into **tumbling 1-minute event-time windows per building type**.
- For each window it computes `readings`, `meters`, `avg_kw`, `peak_kw`, and **`total_load_kw`**: the sum over meters of each meter's mean demand in the window, i.e. the load that building type puts on the grid.
- **Live updates:** every 5 s the open window is upserted into `grid_load_minute` with `is_final = false`, so the dashboard shows the current minute filling in.
- **Watermark:** when the newest event time seen, minus a 10 s grace period, passes a window's end, the window is frozen (`is_final = true`) and published to the **`grid-load-per-minute`** topic. Late readings for a closed window are counted and skipped.
- **Restart-safe:** Kafka offsets are committed only up to the first reading of the oldest still-open window. After a crash, open windows are rebuilt from Kafka instead of being lost half-counted.

The dashboard only reads this table. Nothing is computed in Streamlit.

## 5. Bonus: sequential anomaly detection

**Expansion chosen: Option B, sequential modelling** (anomaly detection on a sequence of values). Option A, Apache Flink, was not attempted.

[`anomaly_detector.py`](pipeline/anomaly_detector.py) keeps **one online model per meter**, updated as each reading arrives:

1. **Forecast:** Holt's linear exponential smoothing (level α = 0.35, trend β = 0.10) predicts the meter's next reading. The trend term lets it follow normal ramps, like an office filling up at 8am.
2. **Score:** residual = actual − forecast, divided by a running mean absolute residual for that meter, gives a z-score.
3. **Flag:** anomalous when |z| > 5 **and** the miss is more than 25 % of the forecast (after an 8-reading warm-up per meter). Each anomaly is labelled `SURGE`, `OUTAGE` (actual < 10 % of forecast) or `DROP`.
4. **Robust update:** an anomalous reading does not update the model, so a surge does not drag the forecast up. After 6 anomalies in a row, the model accepts the new level as a real change.

Every scored reading is stored in `meter_forecasts` (actual, forecast, residual, z, and `model_ready`, which is false during a meter's warm-up). Anomalies also go to the `meter-anomalies` topic. On restart, the detector **warm-starts** each meter's model by replaying its last 24 stored readings, so it does not go blind for 80 seconds. The dashboard plots forecast vs. actual for a chosen meter and computes precision/recall over `model_ready` rows against the generator's `fault_injected` label, which the model never reads.

**Offline check** (3 simulated days, 3 seeds, ~17 000 readings each): precision 0.90–0.98, recall 0.90–0.96. The misses are mostly mild surges on small meters and the first reading of a two-step outage. The remaining false positives are real-but-steep start-ups, such as schools switching on HVAC.

## 6. Dashboard

[`dashboard/app.py`](dashboard/app.py) runs a Streamlit fragment with `run_every=3s`, so the live section re-runs by itself with **no refresh button**.

- **Summary numbers (6):** current grid load (MW), readings stored (+ last minute), meters reporting, average voltage, anomalies in range, and pipeline latency p50 (event time → row committed).
- **Derived result (part 4):** a stacked area chart of per-minute grid load by building type, plus a table of the latest windows showing open/final state.
- **Domain charts:** demand over the simulated day by building type, current load by neighborhood (stacked by building type), readings per minute (throughput), and voltage vs. load.
- **Bonus:** forecast vs. actual for a selectable meter with anomalies marked, precision/recall, and a recent-anomalies table.

If the pipeline is stopped, the page anchors its time range to the newest stored reading and shows "Paused", so the deployed dashboard still shows the last run.

## 7. Run it yourself

Prerequisites: Docker Desktop and Python 3.11+ (tested with 3.14; Streamlit Cloud: pick 3.12 or 3.13). On macOS the built-in `python3` is 3.9, which is too old. Use a newer one, e.g. `python3.12 -m venv .venv`.

```bash
git clone https://github.com/agastyavinchhi/gridpulse-kafka.git && cd gridpulse-kafka
cp .env.example .env                       # local defaults work as-is
docker compose up -d                       # Kafka, topics, Kafka UI (:8080), Postgres (:5432)
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt -r dashboard/requirements.txt
```

Start the pipeline. Either one command for everything:

```bash
scripts/run_pipeline.sh                    # producer + 3 consumers in the background, logs in logs/
```

…or each piece in its own terminal:

```bash
.venv/bin/python -m pipeline.producer          # Part 1 (Ctrl+C to stop)
.venv/bin/python -m pipeline.db_writer         # Part 3
.venv/bin/python -m pipeline.load_aggregator   # Part 4
.venv/bin/python -m pipeline.anomaly_detector  # Bonus
```

Open the dashboard:

```bash
.venv/bin/streamlit run dashboard/app.py       # http://localhost:8501
```

(The Postgres password in `docker-compose.yml` / `.env.example` is a throwaway credential for the local container only. Real credentials, i.e. Supabase, live only in the gitignored `.env` and in Streamlit secrets.)

Check it is working:

- Kafka UI at http://localhost:8080 → Topics → `meter-readings` shows messages arriving. Consumers lists the three groups with lag near 0.
- Row counts grow: `docker exec gridpulse-postgres psql -U gridpulse -d gridpulse -c "select count(*) from meter_readings"`

Stop everything:

```bash
scripts/stop_pipeline.sh
docker compose down          # add -v to also wipe Kafka and Postgres data
```

Producer options: `--interval 5` (faster meters), `--speed 120` (faster clock), `--start-hour 6` (start the simulated day at 6am to watch the morning ramp).

### Using Supabase instead of local Postgres

1. Create a Supabase project. Go to **Connect → Session pooler** and copy the URI (IPv4-compatible, which Streamlit Cloud needs).
2. Put it in `.env` as `DATABASE_URL=...` (append `?sslmode=require`).
3. `.venv/bin/python -m pipeline.init_db` creates the tables. The consumers also do this on start.
4. Run the pipeline as above. Nothing else changes.

### Deploying the dashboard (Streamlit Community Cloud)

New app → this repo, branch `main`, main file `dashboard/app.py`. Under Advanced settings, pick Python 3.12 and paste into **Secrets**:

```toml
DATABASE_URL = "postgresql://postgres.<ref>:<password>@aws-0-<region>.pooler.supabase.com:5432/postgres?sslmode=require"
```

`dashboard/requirements.txt` is picked up automatically. The dashboard reads `st.secrets["DATABASE_URL"]` first and falls back to the environment / `.env`.

## 8. Outcome

Verified end to end on local Docker (Kafka 4.1 KRaft + Postgres 16) on 2026-11-27, with the producer and three consumers left running unattended:

| Check | Result |
|---|---|
| Stream duration | 7 min 50 s continuous, then left running; the producer never stopped (`sent=1829 failed=0` at 7.5 min) |
| Throughput | steady ~240 readings/min (40 meters × 6/min) |
| `meter_readings` row count, sampled each minute | 898 → 1138 → 1382 → 1622 → 1861 (+~240/min) |
| Exactly-once into the DB | producer reported `sent=2302 failed=0` and `meter_readings` holds exactly 2302 rows. Per partition, the stored offsets run 0…n−1 with no gaps and 0 duplicates. |
| Latency, event time → row in DB | p50 **0.56 s**, p95 **1.04 s**; the dashboard refreshes every 3 s |
| Derived table `grid_load_minute` | +6 windows/min (one per building type), last update always within 5 s of now |
| Consumer restart test | `meter-db-writer` and `grid-load-aggregator` stopped for 20 s: lag climbed to 80 messages, then returned to 0 within ~10 s of restart, with no lost or duplicate rows |
| Anomaly detector (live) | 27 of 28 injected faults caught, 0 false alarms → precision 100 %, recall 96 % |
| Same pipeline on **Supabase** (only `DATABASE_URL` changed) | 6 min run: 1681 sent = 1681 rows stored, +~240 rows/min, latency p50 0.79 s (over the internet), derived table updated every 5 s, detector 19 of 19 faults caught with 0 false alarms; whole database 12 MB |
| Supabase totals after all runs (2026-12-02) | 2254 readings stored, 72 per-minute window rows, 2259 scored forecasts. After warm-up the detector flagged 32 readings, and all 32 were injected faults (none missed). |

What the data shows: data centers and hospitals are the base load (~5 MW of the ~7–8 MW total). As the simulated evening turned into night, office and retail load fell away, and residential stayed flat with heating. The detector caught surges on small meters (a 46 kW home jumping to 141 kW) and on large ones (a data center jumping from 554 kW to 1.95 MW), as well as outages.

![Domain charts](docs/dashboard-charts.jpg)
![Anomaly detection](docs/dashboard-anomalies.jpg)

**Limitations and next steps.** The anomaly model is univariate, per meter. A seasonal model that knows "Monday 8am", or a cross-meter model that knows "the whole neighborhood dropped, so it is a grid outage rather than a meter fault", would be the next step. Apache Flink could replace the hand-written window logic in `load_aggregator.py`, and it would bring checkpointed state.

## Repository layout

```
docker-compose.yml        Kafka + topic init + Kafka UI + Postgres
.env.example              all settings (copy to .env; .env is gitignored)
db/schema.sql             three tables
pipeline/                 producer, simulator, db_writer, load_aggregator, anomaly_detector, init_db
dashboard/app.py          Streamlit dashboard (+ its own requirements.txt)
.streamlit/               config.toml and secrets.toml.example
scripts/                  run_pipeline.sh / stop_pipeline.sh
docs/                     screenshots
```
