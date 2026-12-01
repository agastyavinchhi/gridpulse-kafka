"""Part 1: the smart-meter head-end. Streams every meter reading to Kafka.

Each of the 40 meters reports every --interval real seconds (default 10 s,
staggered so the stream is steady at about 4 readings per second). It runs
until you stop it.

Run:   python -m pipeline.producer
       python -m pipeline.producer --interval 5 --speed 120 --start-hour 6
Stop:  Ctrl+C
"""

import argparse
import heapq
import json
import logging
import time

from confluent_kafka import Producer

from pipeline.common import BOOTSTRAP, READINGS_TOPIC, Stopper
from pipeline.grid_simulator import SimClock, build_fleet

log = logging.getLogger("producer")
stats = {"sent": 0, "failed": 0}


def on_delivery(err, msg):
    if err is not None:
        stats["failed"] += 1
        log.error("delivery failed: %s", err)
    else:
        stats["sent"] += 1


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--interval", type=float, default=10.0, help="real seconds between readings of one meter")
    p.add_argument("--speed", type=float, default=60.0, help="simulated seconds per real second")
    p.add_argument("--start-hour", type=float, default=None, help="simulated local hour to start at (default: now)")
    args = p.parse_args()

    from datetime import datetime
    start_hour = args.start_hour if args.start_hour is not None else datetime.now().hour + datetime.now().minute / 60
    clock = SimClock(args.speed, start_hour)
    fleet = build_fleet()

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,  # no duplicates from producer retries
        "linger.ms": 20,
    })
    stopper = Stopper()

    # Priority queue of (next due time, index): each meter fires on its own schedule.
    t0 = time.monotonic()
    due = [(t0 + m.phase * args.interval, i) for i, m in enumerate(fleet)]
    heapq.heapify(due)

    log.info("streaming %d meters to '%s' on %s (every %.0fs per meter, clock x%.0f)",
             len(fleet), READINGS_TOPIC, BOOTSTRAP, args.interval, args.speed)
    last_report = time.monotonic()
    while not stopper.stop:
        when, i = heapq.heappop(due)
        delay = when - time.monotonic()
        if delay > 0:
            time.sleep(min(delay, 0.5))
            if delay > 0.5:
                heapq.heappush(due, (when, i))
                producer.poll(0)
                continue
        meter = fleet[i]
        real, sim = clock.now()
        event = meter.reading(real, sim)
        producer.produce(
            READINGS_TOPIC,
            # Key = meter_id: all readings of one meter land on one partition, in order,
            # which the per-meter anomaly model and the windowed aggregator rely on.
            key=event["meter_id"],
            value=json.dumps(event),
            on_delivery=on_delivery,
        )
        producer.poll(0)
        if event["fault_injected"]:
            log.info("fault injected on %s: %.1f kW", event["meter_id"], event["power_kw"])
        heapq.heappush(due, (when + args.interval, i))

        if time.monotonic() - last_report > 15:
            log.info("sent=%d failed=%d  sim_time=%s", stats["sent"], stats["failed"], sim.strftime("%H:%M"))
            last_report = time.monotonic()

    log.info("stopping, flushing...")
    producer.flush(10)
    log.info("done: sent=%d failed=%d", stats["sent"], stats["failed"])


if __name__ == "__main__":
    main()
