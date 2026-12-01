"""Bonus (sequential modeling): consumer group `meter-anomaly-detector`.

One online forecasting model per meter, updated with each reading as it arrives:

  Holt's linear exponential smoothing (level + trend) forecasts the meter's
  next reading. The forecast tracks daily ramps (offices filling up at 8am)
  because the trend term follows the slope.

  The residual (actual - forecast) is scaled by a running mean absolute
  residual for that meter, giving a z-score. A reading is an anomaly when
  |z| > Z_THRESHOLD AND the miss is more than MIN_REL_MISS of the forecast,
  so ordinary ramps never fire.

  Robust update: an anomalous reading does not update the model, so a surge
  does not drag the forecast up. If a meter is anomalous REGIME_SHIFT
  readings in a row, the model accepts the new level (a real change, not a fault).

Every scored reading goes to `meter_forecasts` (forecast vs actual, z-score);
anomalies are also published to the `meter-anomalies` topic. The generator's
`fault_injected` flag is copied alongside for evaluation only; the model never
looks at it.

Run:  python -m pipeline.anomaly_detector
"""

import json
import logging
import time
from dataclasses import dataclass

from confluent_kafka import Consumer, KafkaError, Producer

from pipeline.common import (ANOMALIES_TOPIC, BOOTSTRAP, READINGS_TOPIC, Stopper,
                             apply_schema, connect_db)

GROUP = "meter-anomaly-detector"
ALPHA, BETA = 0.35, 0.10       # Holt smoothing for level and trend
SCALE_DECAY = 0.08             # EWMA of absolute residuals
WARMUP = 8                     # readings before a meter's model may flag anything
Z_THRESHOLD = 5.0
MIN_REL_MISS = 0.25
REGIME_SHIFT = 6
log = logging.getLogger("anomaly_detector")

INSERT = """
INSERT INTO meter_forecasts
  (reading_id, meter_id, building_type, event_ts, actual_kw, forecast_kw, residual_kw,
   z_score, is_anomaly, anomaly_kind, model_ready, fault_injected)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (reading_id) DO NOTHING
"""


@dataclass
class MeterModel:
    level: float | None = None
    trend: float = 0.0
    scale: float = 0.0
    seen: int = 0
    streak: int = 0

    def forecast(self) -> float | None:
        return None if self.level is None else max(self.level + self.trend, 0.0)

    @property
    def ready(self) -> bool:
        return self.seen >= WARMUP

    def score(self, x: float) -> tuple[float | None, float | None, float | None, bool, str | None]:
        """Score x against the forecast, then learn from it. Returns (forecast, residual, z, anomaly, kind)."""
        f = self.forecast()
        if f is None:  # first reading: initialise
            self.level, self.seen = x, 1
            return None, None, None, False, None

        resid = x - f
        floor = 0.02 * max(f, 1.0) + 0.5  # never divide by ~0 on very steady meters
        z = resid / (1.25 * max(self.scale, floor))
        anomaly = (self.seen >= WARMUP and abs(z) > Z_THRESHOLD
                   and abs(resid) > MIN_REL_MISS * max(f, 1.0))
        kind = None
        if anomaly:
            kind = "SURGE" if resid > 0 else ("OUTAGE" if x < 0.1 * f else "DROP")
            self.streak += 1
            if self.streak >= REGIME_SHIFT:  # persistent change: accept the new level
                self.level, self.trend, self.streak = x, 0.0, 0
        else:
            self.streak = 0
            prev = self.level
            self.level = ALPHA * x + (1 - ALPHA) * (self.level + self.trend)
            self.trend = BETA * (self.level - prev) + (1 - BETA) * self.trend
            self.scale = abs(resid) if self.seen == 1 else (1 - SCALE_DECAY) * self.scale + SCALE_DECAY * abs(resid)
        self.seen += 1
        return round(f, 2), round(resid, 2), round(z, 2), anomaly, kind


def main():
    conn = connect_db()
    apply_schema(conn)
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    consumer.subscribe([READINGS_TOPIC])
    stopper = Stopper()
    models: dict[str, MeterModel] = {}
    # Warm start: replay each meter's recent history through its model, so a
    # restarted detector can flag anomalies immediately instead of re-learning.
    history = conn.execute("""
        SELECT meter_id, actual_kw FROM (
          SELECT meter_id, actual_kw, event_ts,
                 row_number() OVER (PARTITION BY meter_id ORDER BY event_ts DESC) AS rn
          FROM meter_forecasts WHERE event_ts > now() - interval '30 minutes') h
        WHERE rn <= 24 ORDER BY event_ts""").fetchall()
    conn.commit()
    for meter_id, kw in history:
        models.setdefault(meter_id, MeterModel()).score(kw)
    log.info("warm-started %d meter models from %d stored readings", len(models), len(history))
    log.info("group '%s': per-meter Holt forecast + z-score on '%s'", GROUP, READINGS_TOPIC)

    stats = {"scored": 0, "flagged": 0, "tp": 0, "faults": 0}
    last_report = time.monotonic()
    try:
        while not stopper.stop:
            rows = []
            for m in consumer.consume(num_messages=500, timeout=1.0):
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        log.error("kafka error: %s", m.error())
                    continue
                e = json.loads(m.value())
                model = models.setdefault(e["meter_id"], MeterModel())
                ready = model.ready  # could this reading have been flagged at all?
                f, resid, z, anomaly, kind = model.score(e["power_kw"])
                rows.append((e["reading_id"], e["meter_id"], e["building_type"], e["timestamp"],
                             e["power_kw"], f, resid, z, anomaly, kind, ready, e["fault_injected"]))
                stats["scored"] += 1
                stats["faults"] += e["fault_injected"] and ready
                if anomaly:
                    stats["flagged"] += 1
                    stats["tp"] += e["fault_injected"]
                    alert = {"reading_id": e["reading_id"], "meter_id": e["meter_id"],
                             "building_type": e["building_type"], "timestamp": e["timestamp"],
                             "kind": kind, "actual_kw": e["power_kw"], "forecast_kw": f, "z_score": z}
                    producer.produce(ANOMALIES_TOPIC, key=e["meter_id"], value=json.dumps(alert))
                    log.info("ANOMALY %-6s %s actual %7.1f kW vs forecast %7.1f (z=%.1f)",
                             kind, e["meter_id"], e["power_kw"], f, z)
            if not rows:
                continue
            with conn.cursor() as cur:
                cur.executemany(INSERT, rows)
            conn.commit()
            producer.flush(5)
            consumer.commit(asynchronous=False)
            if time.monotonic() - last_report > 30:
                log.info("scored=%d flagged=%d (of which injected faults: %d) faults seen=%d",
                         stats["scored"], stats["flagged"], stats["tp"], stats["faults"])
                last_report = time.monotonic()
    finally:
        producer.flush(5)
        consumer.close()
        conn.close()
        log.info("stopped: %s", stats)


if __name__ == "__main__":
    main()
