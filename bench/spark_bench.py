"""Local Spark benchmark. Same Kafka read + watermark + Parquet append + checkpoint logic as
jobs/spark-city.py, but the sink and checkpoints go to a local folder instead of S3.

Modes
  throughput : drain a pre-filled backlog, report rows/sec and micro-batch durations
  run        : keep streaming until the committed output holds --expected distinct ids
               (used by the crash/restart test; the container is killed from outside)
  verify     : count committed rows, distinct ids, raw files (incl. orphans) and LATE- rows
"""
import argparse, json, statistics, sys, time
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.streaming import StreamingQueryListener

# Schemas copied from jobs/spark-city.py
SCHEMAS = {
    "vehicle_data": "id STRING, deviceId STRING, timestamp TIMESTAMP, location STRING, speed DOUBLE, direction STRING, make STRING, model STRING, year INT, fuelType STRING",
    "gps_data": "id STRING, deviceId STRING, timestamp TIMESTAMP, speed DOUBLE, direction STRING, vehicleType STRING",
    "traffic_data": "id STRING, deviceId STRING, cameraId STRING, location STRING, timestamp TIMESTAMP, snapshot STRING",
    "weather_data": "id STRING, deviceId STRING, location STRING, timestamp TIMESTAMP, temperature DOUBLE, weatherCondition STRING, precipitation DOUBLE, windSpeed DOUBLE, humidity INT, airQualityIndex DOUBLE",
    "emergency_data": "id STRING, deviceId STRING, incidentId STRING, type STRING, timestamp TIMESTAMP, location STRING, status STRING, description STRING",
}


class Listener(StreamingQueryListener):
    def __init__(self):
        self.rows, self.batches = 0, []

    def onQueryStarted(self, e): pass
    def onQueryIdle(self, e): pass
    def onQueryTerminated(self, e): pass

    def onQueryProgress(self, e):
        p = e.progress
        if p.numInputRows > 0:
            self.rows += p.numInputRows
            self.batches.append((p.timestamp, p.batchDuration, p.numInputRows))
            print(f"BATCH {p.name} id={p.batchId} rows={p.numInputRows} ms={p.batchDuration}", flush=True)


def committed_distinct(spark, out):
    n = 0
    for t in SCHEMAS:
        try:
            n += spark.read.parquet(f"{out}/{t}").select("id").distinct().count()
        except Exception:
            pass
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="broker:29092")
    ap.add_argument("--prefix", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--mode", choices=["throughput", "run", "verify"], required=True)
    ap.add_argument("--expected", type=int, default=0)
    ap.add_argument("--timeout", type=int, default=600)
    a = ap.parse_args()

    spark = SparkSession.builder.appName("SmartCityBench").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    if a.mode == "verify":
        res, tot = {}, {"committed_rows": 0, "distinct_ids": 0, "raw_file_rows": 0, "late_rows": 0}
        for t in SCHEMAS:
            df = spark.read.parquet(f"{a.out}/{t}")            # honours _spark_metadata (what Spark sees)
            raw = spark.read.parquet(f"{a.out}/{t}/part-*")    # every file on disk (what Athena would see)
            r = {"committed_rows": df.count(), "distinct_ids": df.select("id").distinct().count(),
                 "raw_file_rows": raw.count(), "late_rows": df.filter(col("id").startswith("LATE-")).count()}
            res[t] = r
            for k in tot: tot[k] += r[k]
        tot["expected"] = a.expected
        tot["missing"] = a.expected - tot["distinct_ids"]
        tot["duplicates_in_committed"] = tot["committed_rows"] - tot["distinct_ids"]
        tot["orphan_rows_on_disk"] = tot["raw_file_rows"] - tot["committed_rows"]
        print("RESULT " + json.dumps({"per_topic": res, "total": tot}), flush=True)
        return

    lis = Listener()
    spark.streams.addListener(lis)
    queries = []
    for t, schema in SCHEMAS.items():
        df = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", a.bootstrap)
              .option("subscribe", f"{a.prefix}_{t}")
              .option("startingOffsets", "earliest")
              .load()
              .selectExpr("CAST(value AS STRING)")
              .select(from_json(col("value"), schema).alias("data"))
              .select("data.*")
              .withWatermark("timestamp", "2 minutes"))
        queries.append(df.writeStream.queryName(t).format("parquet")
                       .option("checkpointLocation", f"{a.out}/_checkpoints/{t}")
                       .option("path", f"{a.out}/{t}")
                       .outputMode("append").start())
    print("STARTED", flush=True)

    t0 = time.time()
    while time.time() - t0 < a.timeout:
        time.sleep(2 if a.mode == "throughput" else 5)
        if a.mode == "throughput" and lis.rows >= a.expected:
            break
        if a.mode == "run" and committed_distinct(spark, a.out) >= a.expected:
            break
    for q in queries:
        q.stop()

    if a.mode == "throughput" and lis.batches:
        parse = lambda s: datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%fZ").timestamp()
        start = min(parse(b[0]) for b in lis.batches)
        end = max(parse(b[0]) + b[1] / 1000 for b in lis.batches)
        durs = sorted(b[1] for b in lis.batches)
        print("RESULT " + json.dumps({
            "rows": lis.rows, "expected": a.expected, "batches": len(durs),
            "wall_seconds_first_batch_start_to_last_batch_end": round(end - start, 2),
            "rows_per_sec": round(lis.rows / (end - start), 1),
            "batch_ms_median": statistics.median(durs), "batch_ms_max": durs[-1]}), flush=True)


if __name__ == "__main__":
    main()
