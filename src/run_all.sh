#!/usr/bin/env bash
# Full run: ingest -> Spark silver+gold -> DuckDB verification. Every step is idempotent (overwrite mode),
# so the script can simply be re-run after a failure; a single stage can be re-run with --stage silver|gold.
set -euo pipefail
: "${BUCKET:?set BUCKET=user-<onyxia_id>}"
PREFIX="${PREFIX:-co2-decoupling}"
mkdir -p logs
echo "user=$(whoami) namespace=${KUBERNETES_NAMESPACE:-?} bucket=$BUCKET date=$(date -Is)" | tee logs/context.log
bash src/01_ingest_raw.sh 2>&1 | tee logs/01_ingest.log
python src/pipeline_spark.py --root "s3a://$BUCKET/$PREFIX" --stage all 2>&1 | grep -v WARN | tee logs/02_spark.log
python src/verify_duckdb.py  --root "s3://$BUCKET/$PREFIX" 2>&1 | tee logs/03_verify.log
python src/benchmark.py --root "s3a://$BUCKET/$PREFIX" 2>&1 | grep -E "median|Error" | tee logs/05_benchmark.log
aws s3 ls "s3://$BUCKET/$PREFIX/" --recursive --human-readable --summarize | tee logs/04_s3_listing.log
