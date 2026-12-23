"""Local producer benchmark. Reuses the generator functions from jobs/main.py unchanged.

Modes
  as_written : produce + flush() after every message, exactly like produce_data_to_kafka() in main.py
               (the 3 s sleep is replaced by --sleep, default 0, to find the max rate of that design)
  batched    : produce without per-message flush, one flush at the end (the change being evaluated)
  shipped    : call produce_data_to_kafka() and build_producer_config() from main.py itself
               (its per-message print in delivery_report goes to /dev/null)
  late       : send 1 event per topic whose timestamp is 1 day old, ids prefixed LATE-
Prints one JSON line with the results.
"""
import argparse, contextlib, os, statistics, sys, time, uuid
from datetime import datetime, timedelta

sys.path.insert(0, "/jobs")
import main as m  # the user's producer module; only its generator functions are used
import simplejson as json
from confluent_kafka import Producer, SerializingProducer

TOPICS = ["vehicle_data", "gps_data", "traffic_data", "weather_data", "emergency_data"]


def tick_events(dev):
    v = m.generate_vehicle_data(dev)
    ts, loc = v["timestamp"], v["location"]
    return [v,
            m.generate_gps_data(dev, ts),
            m.generate_traffic_camera_data(dev, ts, loc, camera_id="Nikon-Camera-123"),
            m.generate_weather_data(dev, ts, loc),
            m.generate_emergency_incident_data(dev, ts, loc)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="broker:29092")
    ap.add_argument("--prefix", required=True)
    ap.add_argument("--mode", choices=["as_written", "batched", "shipped", "late"], required=True)
    ap.add_argument("--ticks", type=int, default=1000)
    ap.add_argument("--sleep", type=float, default=0.0, help="seconds to sleep after each 5-event tick")
    a = ap.parse_args()

    stats = {"delivered": 0, "failed": 0}

    def cb(err, msg):
        stats["failed" if err else "delivered"] += 1

    conf = {"bootstrap.servers": a.bootstrap}
    if a.mode == "batched":
        conf.update({"linger.ms": 5, "queue.buffering.max.messages": 1_000_000})
    p = Producer(conf)
    topic = lambda t: f"{a.prefix}_{t}"

    def send(t, ev):
        while True:
            try:
                p.produce(topic(t), key=str(ev["id"]),
                          value=json.dumps(ev, default=m.json_serializer).encode("utf-8"), on_delivery=cb)
                return
            except BufferError:
                p.poll(0.05)

    if a.mode == "late":
        old = (datetime.now() - timedelta(days=1)).isoformat()
        for t, ev in zip(TOPICS, tick_events("Vehicle-LATE")):
            ev["id"] = f"LATE-{uuid.uuid4()}"
            ev["timestamp"] = old
            send(t, ev)
        p.flush()
        print(json.dumps({"mode": "late", "sent_at_event_time": old, **stats}))
        return

    if a.mode == "shipped":
        sp = SerializingProducer(m.build_producer_config(a.bootstrap))
        orig = m.delivery_report

        def counting_report(err, msg):
            cb(err, msg)
            orig(err, msg)
        m.delivery_report = counting_report
        t0 = time.perf_counter()
        with open(os.devnull, "w") as null, contextlib.redirect_stdout(null):
            for _ in range(a.ticks):
                for t, ev in zip(TOPICS, tick_events("Vehicle-DM258")):
                    while True:
                        try:
                            m.produce_data_to_kafka(sp, topic(t), ev)
                            break
                        except BufferError:  # local queue full at max rate; wait for room
                            sp.poll(0.05)
            sp.flush()
        secs = time.perf_counter() - t0
        print(json.dumps({"mode": "shipped", "prefix": a.prefix, "events": a.ticks * 5,
                          "seconds": round(secs, 2), "events_per_sec": round(a.ticks * 5 / secs, 1),
                          "sleep_per_tick": 0.0, **stats}))
        return

    ack_ms = []
    t0 = time.perf_counter()
    for _ in range(a.ticks):
        for t, ev in zip(TOPICS, tick_events("Vehicle-DM258")):
            if a.mode == "as_written":
                s = time.perf_counter()
                send(t, ev)
                p.flush()  # same as main.py: wait for broker ack before the next message
                ack_ms.append((time.perf_counter() - s) * 1000)
            else:
                send(t, ev)
                p.poll(0)
        if a.sleep:
            time.sleep(a.sleep)
    p.flush()
    secs = time.perf_counter() - t0
    out = {"mode": a.mode, "prefix": a.prefix, "events": a.ticks * 5, "seconds": round(secs, 2),
           "events_per_sec": round(a.ticks * 5 / secs, 1), "sleep_per_tick": a.sleep, **stats}
    if ack_ms:
        q = statistics.quantiles(ack_ms, n=100)
        out.update({"ack_ms_p50": round(q[49], 2), "ack_ms_p95": round(q[94], 2), "ack_ms_p99": round(q[98], 2)})
    print(json.dumps(out))


if __name__ == "__main__":
    main()
