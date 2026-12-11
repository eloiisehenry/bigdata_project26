# CO₂ / GDP decoupling (2000-2019): Big Data project

## Authors
- HENRY Éloïse
- SAYAH Saïfeddine

## Prerequisites
- Onyxia account; service **vscode-pyspark** (limits `cpu: 4000m`, `memory: 4000Mi`). The service provides Spark 4.3 (local mode) with `hadoop-aws`, the `aws` CLI and the S3 credentials (`AWS_*` variables).
- Personal bucket `user-<onyxia_id>` (opened once from the Onyxia "My files" page).
- Python packages: `pip install -r src/requirements.txt` (pyspark, duckdb).

## Dataset
| File | Source (URL) | Licence | Size |
|---|---|---|---|
| GDP, current US$ (World Bank NY.GDP.MKTP.CD) | https://github.com/datasets/gdp | CC BY 4.0 | 581,509 B |
| Population (World Bank SP.POP.TOTL) | https://github.com/datasets/population | ODC-PDDL 1.0 | 561,541 B |
| Fossil-fuel CO₂ emissions by nation, 1751-2020 (CDIAC / AppState) | https://github.com/datasets/co2-fossil-by-nation | ODC-PDDL 1.0 | 969,077 B |
| Country codes (ISO 3166, UN M49, CLDR) | https://github.com/datasets/country-codes | mixed, see its README (used for non-commercial academic use) | 134,009 B |
| `country_name_map.csv` (manual mapping, written by the team) | `src/country_name_map.csv` | own work | 803 B |

Download date: 2026-12-11. **Total raw size: 2,246,939 bytes (2.2 MB)**. SHA-256 checksums: `raw/checksums.sha256` on S3.

## Problem statement
Between 2000-2002 and 2017-2019, which countries increased their GDP while reducing their fossil CO₂ emissions (absolute decoupling)?
The pipeline joins three public sources by country and year, and classifies each country as absolute decoupling, relative decoupling, coupled or GDP decline.
The result is checked by recomputing it from the raw files with a second engine (DuckDB).

## S3 paths
Bucket `user-<onyxia_id>`, prefix `co2-decoupling/`:
- raw: `raw/worldbank/{gdp,population}.csv`, `raw/cdiac/co2_by_nation.csv`, `raw/ref/{country_codes,country_name_map}.csv`, `raw/checksums.sha256`
- silver (Parquet): `silver/{countries,gdp,population,co2}/`, data quality report `silver/_dq_report/`
- gold: `gold/country_year/` (Parquet partitioned by `region`), `gold/decoupling_2000_2019/` (Parquet), `gold/decoupling_2000_2019_csv/`

## Reproduction
In a terminal of the vscode-pyspark service:
```bash
git clone https://github.com/eloiisehenry/bigdata_project26.git && cd bigdata_project26
pip install -r src/requirements.txt
export BUCKET=user-<onyxia_id>          # PREFIX defaults to co2-decoupling
bash src/run_all.sh                     # ingest -> Spark silver+gold -> DuckDB verification; logs in logs/
```
Step by step (same result):
```bash
bash src/01_ingest_raw.sh                                                    # 1. raw files -> S3
python src/pipeline_spark.py --root s3a://$BUCKET/co2-decoupling --stage silver  # 2. cleaning -> silver
python src/pipeline_spark.py --root s3a://$BUCKET/co2-decoupling --stage gold    # 3. indicators -> gold
python src/verify_duckdb.py  --root s3://$BUCKET/co2-decoupling                 # 4. independent check, prints VERIFICATION OK
```
Restart: every write uses `overwrite` mode, so any step can be re-run alone after a failure; a stage only depends on the previous layer on S3.
If the S3 credentials have expired (`ExpiredToken`), restart the Onyxia service or refresh the token on the "My account" page.
