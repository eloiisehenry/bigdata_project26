#!/usr/bin/env bash
# Download the 4 public raw files, record their checksums and upload them to the raw/ prefix of S3.
# Usage (Onyxia terminal):  BUCKET=user-<onyxia_id> bash src/01_ingest_raw.sh
set -euo pipefail
: "${BUCKET:?set BUCKET=user-<onyxia_id>}"
PREFIX="${PREFIX:-co2-decoupling}"
DIR="$(mktemp -d)"
GH=https://raw.githubusercontent.com/datasets

curl -fsSL "$GH/gdp/main/data/gdp.csv"                                         -o "$DIR/gdp.csv"
curl -fsSL "$GH/population/main/data/population.csv"                           -o "$DIR/population.csv"
curl -fsSL "$GH/co2-fossil-by-nation/main/data/fossil-fuel-co2-emissions-by-nation.csv" -o "$DIR/co2_by_nation.csv"
curl -fsSL "$GH/country-codes/main/data/country-codes.csv"                     -o "$DIR/country_codes.csv"
cp "$(dirname "$0")/country_name_map.csv" "$DIR/country_name_map.csv"

echo "== sizes (bytes) and sha256"
( cd "$DIR" && wc -c ./*.csv && sha256sum ./*.csv | tee checksums.sha256 )

S3="s3://$BUCKET/$PREFIX/raw"
aws s3 cp "$DIR/gdp.csv"              "$S3/worldbank/gdp.csv"
aws s3 cp "$DIR/population.csv"       "$S3/worldbank/population.csv"
aws s3 cp "$DIR/co2_by_nation.csv"    "$S3/cdiac/co2_by_nation.csv"
aws s3 cp "$DIR/country_codes.csv"    "$S3/ref/country_codes.csv"
aws s3 cp "$DIR/country_name_map.csv" "$S3/ref/country_name_map.csv"
aws s3 cp "$DIR/checksums.sha256"     "$S3/checksums.sha256"
echo "== raw layer on S3 ($(date -Is))"
aws s3 ls "$S3/" --recursive --human-readable --summarize
