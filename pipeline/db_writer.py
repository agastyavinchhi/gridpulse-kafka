"""Part 3: consumer group `meter-db-writer`. Stores every reading in Postgres.

Delivery guarantee: offsets are committed to Kafka only after the rows are
committed in the database, and inserts use ON CONFLICT DO NOTHING on the
reading_id. A crash can replay a batch, but never loses or duplicates a row.

Run:  python -m pipeline.db_writer
"""

import json
import logging
import time

from confluent_kafka import Consumer, KafkaError

from pipeline.common import BOOTSTRAP, READINGS_TOPIC, Stopper, apply_schema, connect_db

GROUP = "meter-db-writer"
log = logging.getLogger("db_writer")

INSERT = """
INSERT INTO meter_readings
  (reading_id, meter_id, building_type, neighborhood, event_ts, sim_time,
   power_kw, voltage_v, outdoor_temp_c, fault_injected, kafka_partition, kafka_offset)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (reading_id) DO NOTHING
"""


def row(msg) -> tuple:
    e = json.loads(msg.value())
    return (
        e["reading_id"], e["meter_id"], e["building_type"], e["neighborhood"],
        e["timestamp"], e["sim_time"], e["power_kw"], e["voltage_v"],
        e["outdoor_temp_c"], e["fault_injected"], msg.partition(), msg.offset(),
    )


def main():
    conn = connect_db()
    apply_schema(conn)
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # we commit after the DB commit
    })
    consumer.subscribe([READINGS_TOPIC])
    stopper = Stopper()
    log.info("group '%s' writing '%s' to meter_readings", GROUP, READINGS_TOPIC)

    total, last_report = 0, time.monotonic()
    try:
        while not stopper.stop:
            msgs = consumer.consume(num_messages=500, timeout=1.0)
            batch = []
            for m in msgs:
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        log.error("kafka error: %s", m.error())
                    continue
                batch.append(row(m))
            if not batch:
                continue
            with conn.cursor() as cur:
                cur.executemany(INSERT, batch)
            conn.commit()
            consumer.commit(asynchronous=False)
            total += len(batch)
            if time.monotonic() - last_report > 15:
                log.info("stored %d readings so far", total)
                last_report = time.monotonic()
    finally:
        consumer.close()
        conn.close()
        log.info("stopped after storing %d readings", total)


if __name__ == "__main__":
    main()
