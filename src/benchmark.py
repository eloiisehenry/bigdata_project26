"""Measurements used to justify the technical choices (run after the pipeline).
Usage: python src/benchmark.py --root s3a://$BUCKET/co2-decoupling   (or a local folder)"""
import argparse, statistics, time
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
from pipeline_spark import build_spark
from pyspark.sql import functions as F

p = argparse.ArgumentParser(); p.add_argument("--root", required=True); a = p.parse_args()
spark = build_spark(a.root)

def bench(label, fn, n=5):
    fn()  # warm-up
    ts = []
    for _ in range(n):
        t = time.time(); fn(); ts.append(time.time() - t)
    print(f"{label:<55} median {statistics.median(ts):.3f}s  (n={n})")

r = a.root
bench("CSV co2 raw, inferSchema=True, sum(Total)",
      lambda: spark.read.csv(f"{r}/raw/cdiac/co2_by_nation.csv", header=True, inferSchema=True).agg(F.sum("Total")).collect())
bench("CSV co2 raw, all strings + cast, sum(Total)",
      lambda: spark.read.csv(f"{r}/raw/cdiac/co2_by_nation.csv", header=True).agg(F.sum(F.col("Total").cast("double"))).collect())
bench("Parquet co2 silver, sum(total_ktc)",
      lambda: spark.read.parquet(f"{r}/silver/co2").agg(F.sum("total_ktc")).collect())
bench("gold country_year partitioned by region, filter Europe",
      lambda: spark.read.parquet(f"{r}/gold/country_year").where("region='Europe'").count())
bench("gold country_year, full count",
      lambda: spark.read.parquet(f"{r}/gold/country_year").count())
spark.stop()
