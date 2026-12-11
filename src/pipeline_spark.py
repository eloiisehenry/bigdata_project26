"""
Spark pipeline: raw (CSV on S3) -> silver (clean Parquet) -> gold (decoupling indicators).

Research question: between the start (2000-2002) and the end (2017-2019) of the period,
which countries increased their GDP while reducing their fossil CO2 emissions
(absolute decoupling)?

Usage (Onyxia, vscode-pyspark service):
    python src/pipeline_spark.py --root s3a://$BUCKET --stage all
Local test:
    python src/pipeline_spark.py --root ./local_bucket --stage all
"""
import argparse
import json
import os
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# CDIAC values are in thousand metric tons of carbon; 1 t C = 44/12 t CO2
C_TO_CO2 = 44.0 / 12.0
BASE_YEARS = (2000, 2001, 2002)
END_YEARS = (2017, 2018, 2019)  # 2020 excluded on purpose: COVID shock


def build_spark(root: str) -> SparkSession:
    b = SparkSession.builder.appName("co2-gdp-decoupling")
    # Onyxia vscode-pyspark defaults to Kubernetes executors; the namespace quota rejects them
    # without limits.cpu. Local mode by default, PIPELINE_SPARK_MODE=k8s to use executor pods.
    if os.environ.get("PIPELINE_SPARK_MODE", "local") == "local":
        b = b.master("local[*]")
    else:
        b = (
            b.config("spark.executor.instances", "2")
            .config("spark.kubernetes.executor.request.cores", "500m")
            .config("spark.kubernetes.executor.limit.cores", "1")
            .config("spark.executor.memory", "1g")
        )
    if root.startswith("s3a://"):
        b = (
            b.config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    spark = b.config("spark.sql.shuffle.partitions", "4").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def norm_name(col):
    """Normalise a country name: upper case, no parenthesis, & -> AND, letters only, no THE."""
    c = F.upper(col)
    c = F.regexp_replace(c, r"\(.*?\)", " ")
    c = F.regexp_replace(c, "&", " AND ")
    c = F.regexp_replace(c, "[^A-Z ]", " ")
    c = F.regexp_replace(c, r"\bTHE\b", " ")
    c = F.regexp_replace(c, " +", " ")
    return F.trim(c)


def read_csv(spark, path):
    # everything read as string: typing is done explicitly in the silver layer
    return spark.read.csv(path, header=True, inferSchema=False, multiLine=True, quote='"', escape='"')


def stage_silver(spark, root):
    dq = {}
    raw = f"{root}/raw"

    # ---------- reference: ISO countries ----------
    cc = read_csv(spark, f"{raw}/ref/country_codes.csv")
    dq["countries_raw_rows"] = cc.count()
    countries = (
        cc.select(
            F.col("`ISO3166-1-Alpha-3`").alias("iso3"),
            F.col("`CLDR display name`").alias("name"),
            F.col("`Region Name`").alias("region"),
            F.col("`Sub-region Name`").alias("sub_region"),
            F.col("official_name_en"),
            F.col("`UNTERM English Short`").alias("unterm_short"),
            F.col("`UNTERM English Formal`").alias("unterm_formal"),
        )
        .where(F.col("iso3").isNotNull() & (F.length("iso3") == 3))
    )
    dq["countries_without_iso3"] = dq["countries_raw_rows"] - countries.count()
    # Kosovo is not ISO 3166 but is published by the World Bank and CDIAC
    kosovo = spark.createDataFrame(
        [("XKX", "Kosovo", "Europe", "Southern Europe", "Kosovo", "Kosovo", "Kosovo")], countries.columns
    )
    countries = countries.unionByName(kosovo)

    # name -> iso3 lookup built from 4 name columns
    lookup = (
        countries.select("iso3", F.explode(F.array("name", "official_name_en", "unterm_short", "unterm_formal")).alias("n"))
        .where(F.col("n").isNotNull())
        .select("iso3", norm_name(F.col("n")).alias("key"))
        .dropDuplicates(["key"])
    )
    manual = read_csv(spark, f"{raw}/ref/country_name_map.csv").select(
        norm_name(F.col("co2_country")).alias("key"), F.col("iso3").alias("iso3_manual")
    )

    # ---------- World Bank GDP and population ----------
    iso_list = countries.select("iso3")

    def clean_wb(name, value_col):
        df = read_csv(spark, f"{raw}/worldbank/{name}.csv")
        n_raw = df.count()
        df = df.select(
            F.col("`Country Code`").alias("iso3"),
            F.col("Year").cast("int").alias("year"),
            F.col("Value").cast("double").alias(value_col),
        )
        n_bad = df.where(F.col(value_col).isNull() | F.col("year").isNull()).count()
        df = df.where(F.col(value_col).isNotNull() & F.col("year").isNotNull())
        # aggregates (World, Euro area, High income, ...) have no ISO3 code
        n_agg = df.join(iso_list, "iso3", "left_anti").count()
        df = df.join(iso_list, "iso3", "left_semi")
        n_nonpos = df.where(F.col(value_col) <= 0).count()
        df = df.where(F.col(value_col) > 0)
        n_dup = df.count() - df.dropDuplicates(["iso3", "year"]).count()
        df = df.dropDuplicates(["iso3", "year"])
        dq[f"{name}_raw_rows"] = n_raw
        dq[f"{name}_null_or_unparsable"] = n_bad
        dq[f"{name}_aggregate_rows_removed"] = n_agg
        dq[f"{name}_non_positive_removed"] = n_nonpos
        dq[f"{name}_duplicates_removed"] = n_dup
        dq[f"{name}_silver_rows"] = df.count()
        return df

    gdp = clean_wb("gdp", "gdp_usd")
    pop = clean_wb("population", "population")

    # ---------- CDIAC fossil CO2 ----------
    co2 = read_csv(spark, f"{raw}/cdiac/co2_by_nation.csv")
    dq["co2_raw_rows"] = co2.count()
    dq["co2_raw_distinct_names"] = co2.select("Country").distinct().count()
    dq["co2_rows_null_per_capita"] = co2.where(F.col("`Per Capita`").isNull()).count()
    dq["co2_rows_null_gas_flaring"] = co2.where(F.col("`Gas Flaring`").isNull()).count()
    co2 = co2.select(
        F.col("Year").cast("int").alias("year"),
        F.col("Country").alias("co2_country"),
        F.col("Total").cast("double").alias("total_ktc"),
    )
    dq["co2_null_total"] = co2.where(F.col("total_ktc").isNull()).count()
    co2 = co2.where(F.col("total_ktc").isNotNull()).withColumn("key", norm_name(F.col("co2_country")))
    co2 = (
        co2.join(manual, "key", "left")
        .join(lookup, "key", "left")
        .withColumn("iso3", F.coalesce("iso3_manual", "iso3"))
    )
    unmatched = co2.where(F.col("iso3").isNull())
    dq["co2_rows_unmatched"] = unmatched.count()
    dq["co2_names_unmatched"] = sorted(r[0] for r in unmatched.select("co2_country").distinct().collect())
    dq["co2_names_matched_manually"] = co2.where(F.col("iso3_manual").isNotNull()).select("co2_country").distinct().count()
    co2 = co2.where(F.col("iso3").isNotNull())
    # several source names can map to the same ISO3 in the same year (e.g. country renamed/split)
    n_before = co2.count()
    co2 = co2.groupBy("iso3", "year").agg(
        F.sum("total_ktc").alias("total_ktc"), F.concat_ws("|", F.collect_set("co2_country")).alias("co2_names")
    )
    dq["co2_rows_merged_same_iso_year"] = n_before - co2.count()
    co2 = co2.withColumn("co2_mt", F.col("total_ktc") * C_TO_CO2 / 1000.0)  # million tonnes CO2
    dq["co2_silver_rows"] = co2.count()

    out = f"{root}/silver"
    countries.select("iso3", "name", "region", "sub_region").write.mode("overwrite").parquet(f"{out}/countries")
    gdp.write.mode("overwrite").parquet(f"{out}/gdp")
    pop.write.mode("overwrite").parquet(f"{out}/population")
    co2.write.mode("overwrite").parquet(f"{out}/co2")
    spark.createDataFrame([(json.dumps(dq, indent=1),)], ["dq_json"]).coalesce(1).write.mode("overwrite").text(
        f"{out}/_dq_report"
    )
    print(json.dumps(dq, indent=1))
    return dq


def stage_gold(spark, root):
    s = f"{root}/silver"
    countries = spark.read.parquet(f"{s}/countries")
    gdp = spark.read.parquet(f"{s}/gdp")
    pop = spark.read.parquet(f"{s}/population")
    co2 = spark.read.parquet(f"{s}/co2").select("iso3", "year", "co2_mt")

    panel = (
        co2.join(gdp, ["iso3", "year"], "inner")
        .join(pop, ["iso3", "year"], "inner")
        .join(countries, "iso3", "inner")
        .withColumn("co2_t_per_capita", F.col("co2_mt") * 1e6 / F.col("population"))
        .withColumn("kg_co2_per_usd", F.col("co2_mt") * 1e9 / F.col("gdp_usd"))
    )
    panel.write.mode("overwrite").partitionBy("region").parquet(f"{root}/gold/country_year")

    def period(df, years, suffix):
        return (
            df.where(F.col("year").isin(list(years)))
            .groupBy("iso3")
            .agg(
                F.count("*").alias(f"n_{suffix}"),
                F.avg("gdp_usd").alias(f"gdp_{suffix}"),
                F.avg("co2_mt").alias(f"co2_{suffix}"),
                F.avg("population").alias(f"pop_{suffix}"),
            )
            .where(F.col(f"n_{suffix}") == len(years))  # complete periods only
        )

    base = period(panel, BASE_YEARS, "base")
    end = period(panel, END_YEARS, "end")
    res = (
        base.join(end, "iso3")
        .join(countries, "iso3")
        .withColumn("gdp_change_pct", F.round((F.col("gdp_end") / F.col("gdp_base") - 1) * 100, 2))
        .withColumn("co2_change_pct", F.round((F.col("co2_end") / F.col("co2_base") - 1) * 100, 2))
        .withColumn(
            "co2_pc_change_pct",
            F.round(((F.col("co2_end") / F.col("pop_end")) / (F.col("co2_base") / F.col("pop_base")) - 1) * 100, 2),
        )
        .withColumn("co2_end_mt", F.round("co2_end", 3))
        .withColumn(
            "status",
            F.when((F.col("gdp_change_pct") > 0) & (F.col("co2_change_pct") < 0), "absolute_decoupling")
            .when((F.col("gdp_change_pct") > 0) & (F.col("co2_change_pct") < F.col("gdp_change_pct")), "relative_decoupling")
            .when(F.col("gdp_change_pct") > 0, "coupled")
            .otherwise("gdp_decline"),
        )
        .withColumn("rank_co2_cut", F.rank().over(Window.orderBy(F.col("co2_change_pct").asc())))
        .select(
            "iso3", "name", "region", "gdp_change_pct", "co2_change_pct", "co2_pc_change_pct", "co2_end_mt", "status",
            "rank_co2_cut",
        )
    )
    res.write.mode("overwrite").parquet(f"{root}/gold/decoupling_2000_2019")
    res.orderBy("rank_co2_cut").coalesce(1).write.mode("overwrite").option("header", True).csv(
        f"{root}/gold/decoupling_2000_2019_csv"
    )

    print("Countries analysed:", res.count())
    res.groupBy("status").count().orderBy("status").show()
    print("Absolute decoupling among the 30 largest emitters (end period):")
    top30 = res.orderBy(F.col("co2_end_mt").desc()).limit(30)
    top30.where(F.col("status") == "absolute_decoupling").orderBy("co2_change_pct").show(30, truncate=False)
    return res


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--root", required=True, help="s3a://<bucket>/<prefix> or a local folder")
    p.add_argument("--stage", choices=["silver", "gold", "all"], default="all")
    a = p.parse_args()
    spark = build_spark(a.root)
    t0 = time.time()
    if a.stage in ("silver", "all"):
        t = time.time()
        stage_silver(spark, a.root)
        print(f"[timing] silver {time.time() - t:.1f}s")
    if a.stage in ("gold", "all"):
        t = time.time()
        stage_gold(spark, a.root)
        print(f"[timing] gold {time.time() - t:.1f}s")
    print(f"[timing] total {time.time() - t0:.1f}s  spark={spark.version}")
    spark.stop()


if __name__ == "__main__":
    main()
