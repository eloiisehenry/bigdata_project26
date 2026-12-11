"""
Independent verification of the gold table with DuckDB.

The result is recomputed from the RAW CSV files (not from the silver layer), with a
second engine and plain SQL, then compared to the gold Parquet produced by Spark.

Usage (Onyxia):  python src/verify_duckdb.py --root s3://$BUCKET
Local test:      python src/verify_duckdb.py --root ./local_bucket
"""
import argparse
import os
import sys
import time

import duckdb

NORM = """trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(
           upper({c}), '\\(.*?\\)', ' ', 'g'), '&', ' AND ', 'g'), '[^A-Z ]', ' ', 'g'),
           '\\bTHE\\b', ' ', 'g'), ' +', ' ', 'g'))"""


def connect(root):
    con = duckdb.connect()
    if root.startswith("s3://"):
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(
            f"""CREATE SECRET onyxia (TYPE s3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
            SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}', SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}',
            ENDPOINT '{os.environ["AWS_S3_ENDPOINT"]}', URL_STYLE 'path', REGION 'us-east-1')"""
        )
    return con


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--root", required=True)
    a = p.parse_args()
    r = a.root.rstrip("/")
    con = connect(r)
    t0 = time.time()
    raw = f"{r}/raw"
    con.execute(f"""
    CREATE TABLE cc AS SELECT * FROM read_csv('{raw}/ref/country_codes.csv', header=true, all_varchar=true);
    CREATE TABLE iso AS SELECT "ISO3166-1-Alpha-3" AS iso3 FROM cc WHERE length("ISO3166-1-Alpha-3")=3
                        UNION SELECT 'XKX';
    CREATE TABLE lookup AS
      SELECT key, min(iso3) AS iso3 FROM (
        SELECT "ISO3166-1-Alpha-3" AS iso3, {NORM.format(c='n')} AS key
        FROM cc, unnest([ "CLDR display name", official_name_en, "UNTERM English Short", "UNTERM English Formal"]) t(n)
        WHERE n IS NOT NULL AND length("ISO3166-1-Alpha-3")=3
        UNION ALL SELECT 'XKX', 'KOSOVO')
      GROUP BY key;
    CREATE TABLE manual AS SELECT {NORM.format(c='co2_country')} AS key, iso3
      FROM read_csv('{raw}/ref/country_name_map.csv', header=true, all_varchar=true);
    CREATE TABLE co2 AS
      SELECT coalesce(m.iso3, l.iso3) AS iso3, CAST(c."Year" AS INT) AS year,
             sum(CAST(c."Total" AS DOUBLE)) * 44.0/12.0/1000 AS co2_mt
      FROM read_csv('{raw}/cdiac/co2_by_nation.csv', header=true, all_varchar=true) c
      LEFT JOIN manual m ON m.key = {NORM.format(c='c."Country"')}
      LEFT JOIN lookup l ON l.key = {NORM.format(c='c."Country"')}
      WHERE coalesce(m.iso3, l.iso3) IS NOT NULL AND c."Total" IS NOT NULL
      GROUP BY ALL;
    CREATE TABLE gdp AS SELECT "Country Code" AS iso3, CAST("Year" AS INT) AS year, max(TRY_CAST("Value" AS DOUBLE)) AS gdp
      FROM read_csv('{raw}/worldbank/gdp.csv', header=true, all_varchar=true)
      WHERE "Country Code" IN (SELECT iso3 FROM iso) AND TRY_CAST("Value" AS DOUBLE) > 0 GROUP BY ALL;
    CREATE TABLE pop AS SELECT "Country Code" AS iso3, CAST("Year" AS INT) AS year, max(TRY_CAST("Value" AS DOUBLE)) AS pop
      FROM read_csv('{raw}/worldbank/population.csv', header=true, all_varchar=true)
      WHERE "Country Code" IN (SELECT iso3 FROM iso) AND TRY_CAST("Value" AS DOUBLE) > 0 GROUP BY ALL;
    CREATE TABLE panel AS SELECT * FROM co2 JOIN gdp USING (iso3, year) JOIN pop USING (iso3, year);
    CREATE TABLE verif AS
      WITH b AS (SELECT iso3, avg(gdp) g, avg(co2_mt) c FROM panel WHERE year BETWEEN 2000 AND 2002
                 GROUP BY iso3 HAVING count(*)=3),
           e AS (SELECT iso3, avg(gdp) g, avg(co2_mt) c FROM panel WHERE year BETWEEN 2017 AND 2019
                 GROUP BY iso3 HAVING count(*)=3)
      SELECT iso3, round((e.g/b.g-1)*100,2) AS gdp_change_pct, round((e.c/b.c-1)*100,2) AS co2_change_pct,
             CASE WHEN e.g>b.g AND e.c<b.c THEN 'absolute_decoupling'
                  WHEN e.g>b.g AND (e.c/b.c-1) < (e.g/b.g-1) THEN 'relative_decoupling'
                  WHEN e.g>b.g THEN 'coupled' ELSE 'gdp_decline' END AS status
      FROM b JOIN e USING (iso3);
    """)
    t_dk = time.time() - t0
    gold_path = f"{r.replace('s3a://', 's3://')}/gold/decoupling_2000_2019/*.parquet"
    con.execute(f"CREATE TABLE gold AS SELECT * FROM read_parquet('{gold_path}')")

    print("== Status counts: DuckDB (from raw) vs Spark gold")
    print(con.sql("""SELECT coalesce(v.status,g.status) AS status, v.n AS duckdb, g.n AS spark
                     FROM (SELECT status, count(*) n FROM verif GROUP BY 1) v
                     FULL JOIN (SELECT status, count(*) n FROM gold GROUP BY 1) g USING (status) ORDER BY 1"""))
    diff = con.sql("""SELECT count(*) AS countries_compared,
                         count(*) FILTER (WHERE v.status <> g.status) AS status_mismatch,
                         max(abs(v.gdp_change_pct - g.gdp_change_pct)) AS max_abs_diff_gdp,
                         max(abs(v.co2_change_pct - g.co2_change_pct)) AS max_abs_diff_co2
                      FROM verif v FULL JOIN gold g USING (iso3)""").fetchall()[0]
    only = con.sql("SELECT count(*) FROM verif v FULL JOIN gold g USING (iso3) WHERE v.iso3 IS NULL OR g.iso3 IS NULL").fetchall()[0][0]
    print(f"countries={diff[0]} only_in_one_side={only} status_mismatch={diff[1]} "
          f"max|diff| gdp={diff[2]} co2={diff[3]}")

    print("== Manual check on France: raw values used for the 2 periods")
    print(con.sql("""SELECT year, round(co2_mt,2) AS co2_mt, round(gdp/1e9,1) AS gdp_busd FROM panel
                     WHERE iso3='FRA' AND (year BETWEEN 2000 AND 2002 OR year BETWEEN 2017 AND 2019) ORDER BY year"""))
    print(con.sql("SELECT * FROM verif WHERE iso3='FRA'"))
    print(f"[timing] duckdb full recomputation from raw {t_dk:.2f}s  duckdb={duckdb.__version__}")
    ok = only == 0 and diff[1] == 0 and (diff[2] or 0) <= 0.01 and (diff[3] or 0) <= 0.01
    print("VERIFICATION", "OK" if ok else "FAILED")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
