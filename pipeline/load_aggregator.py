"""Part 4: consumer group `grid-load-aggregator`. Windowed grid load per building type.

Consume -> process -> produce. Readings are grouped into tumbling 1-minute
event-time windows per building type. For each window it computes:
  readings       number of readings
  meters         distinct meters that reported
  avg_kw         mean demand of a single reading
  peak_kw        highest single reading
  total_load_kw  sum over meters of each meter's mean demand in the window,
                 i.e. how much load that building type puts on the grid

Every 5 s the open windows are upserted into `grid_load_minute`
(is_final = false) so the dashboard sees the current minute fill in. When the
watermark (latest event time seen minus a 10 s grace period) passes a
window's end, the window is frozen (is_final = true) and published to the
`grid-load-per-minute` topic for any downstream consumer.

Restart safety: Kafka offsets are committed only up to the first reading of
the oldest window that is still open, so after a crash the open windows are
rebuilt from Kafka instead of being lost. Windows already final in the
database are skipped on replay.

Run:  python -m pipeline.load_aggregator
"""

import json
import logging
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from pipeline.common import (BOOTSTRAP, GRID_LOAD_TOPIC, READINGS_TOPIC, Stopper,
                             apply_schema, connect_db)

GROUP = "grid-load-aggregator"
WINDOW = timedelta(minutes=1)
GRACE = timedelta(seconds=10)
FLUSH_EVERY_S = 5
log = logging.getLogger("load_aggregator")

UPSERT = """
INSERT INTO grid_load_minute
  (window_start, window_end, building_type, readings, meters, avg_kw, peak_kw, total_load_kw, is_final, updated_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now())
ON CONFLICT (window_start, building_type) DO UPDATE SET
  readings = EXCLUDED.readings, meters = EXCLUDED.meters, avg_kw = EXCLUDED.avg_kw,
  peak_kw = EXCLUDED.peak_kw, total_load_kw = EXCLUDED.total_load_kw,
  is_final = EXCLUDED.is_final, updated_at = now()
WHERE NOT grid_load_minute.is_final
"""


class Window:
    def __init__(self):
        self.readings = 0
        self.sum_kw = 0.0
        self.peak_kw = 0.0
        self.per_meter = defaultdict(lambda: [0.0, 0])  # meter -> [sum, count]
        self.first_offset = {}  # partition -> lowest offset that fed this window

    def add(self, e: dict, partition: int, offset: int):
        kw = e["power_kw"]
        self.readings += 1
        self.sum_kw += kw
        self.peak_kw = max(self.peak_kw, kw)
        s = self.per_meter[e["meter_id"]]
        s[0] += kw
        s[1] += 1
        self.first_offset[partition] = min(self.first_offset.get(partition, offset), offset)

    def result(self, start: datetime, building_type: str, final: bool) -> dict:
        return {
            "window_start": start.isoformat(),
            "window_end": (start + WINDOW).isoformat(),
            "building_type": building_type,
            "readings": self.readings,
            "meters": len(self.per_meter),
            "avg_kw": round(self.sum_kw / self.readings, 2),
            "peak_kw": round(self.peak_kw, 2),
            "total_load_kw": round(sum(s / n for s, n in self.per_meter.values()), 2),
            "is_final": final,
        }


def floor_minute(ts: datetime) -> datetime:
    return ts.replace(second=0, microsecond=0)


def main():
    conn = connect_db()
    apply_schema(conn)
    final_done = {
        (r[0], r[1]) for r in conn.execute(
            "SELECT window_start, building_type FROM grid_load_minute "
            "WHERE is_final AND window_start > now() - interval '2 hours'")
    }
    conn.commit()

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    consumer.subscribe([READINGS_TOPIC])
    stopper = Stopper()
    log.info("group '%s': '%s' -> 1-min windows -> grid_load_minute + '%s'", GROUP, READINGS_TOPIC, GRID_LOAD_TOPIC)

    windows: dict[tuple[datetime, str], Window] = {}
    next_offset: dict[int, int] = {}  # partition -> offset after the last message processed
    watermark = datetime.min.replace(tzinfo=timezone.utc)
    max_event = watermark
    last_flush = time.monotonic()
    late = finalized = 0

    def flush():
        nonlocal finalized
        rows, to_publish = [], []
        for key in sorted(windows):
            start, btype = key
            final = start + WINDOW <= watermark
            r = windows[key].result(start, btype, final)
            rows.append((r["window_start"], r["window_end"], btype, r["readings"], r["meters"],
                         r["avg_kw"], r["peak_kw"], r["total_load_kw"], final))
            if final:
                to_publish.append((key, r))
        if rows:
            with conn.cursor() as cur:
                cur.executemany(UPSERT, rows)
            conn.commit()
        for key, r in to_publish:
            producer.produce(GRID_LOAD_TOPIC, key=r["building_type"], value=json.dumps(r))
            final_done.add(key)
            del windows[key]
            finalized += 1
            log.info("window %s %-11s final: %3d readings, total load %8.1f kW",
                     key[0].strftime("%H:%M"), key[1], r["readings"], r["total_load_kw"])
        producer.flush(5)

        # Commit only what is safe: up to the first reading of the oldest open window.
        commits = []
        for p, nxt in next_offset.items():
            open_firsts = [w.first_offset[p] for w in windows.values() if p in w.first_offset]
            commits.append(TopicPartition(READINGS_TOPIC, p, min(open_firsts) if open_firsts else nxt))
        if commits:
            consumer.commit(offsets=commits, asynchronous=False)

    try:
        while not stopper.stop:
            for m in consumer.consume(num_messages=500, timeout=1.0):
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        log.error("kafka error: %s", m.error())
                    continue
                e = json.loads(m.value())
                ts = datetime.fromisoformat(e["timestamp"])
                key = (floor_minute(ts), e["building_type"])
                next_offset[m.partition()] = m.offset() + 1
                if key in final_done or key[0] + WINDOW <= watermark:
                    late += 1  # window already closed
                    continue
                windows.setdefault(key, Window()).add(e, m.partition(), m.offset())
                max_event = max(max_event, ts)
                watermark = max_event - GRACE
            if time.monotonic() - last_flush >= FLUSH_EVERY_S:
                flush()
                last_flush = time.monotonic()
    finally:
        try:
            flush()  # persist open windows as partial; offsets still point at their start
        finally:
            consumer.close()
            conn.close()
            log.info("stopped: %d windows finalized, %d late readings skipped", finalized, late)


if __name__ == "__main__":
    main()
