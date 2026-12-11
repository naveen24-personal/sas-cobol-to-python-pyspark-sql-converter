#!/usr/bin/env bash
# One-command demo: generate data -> run both PySpark migrations -> parity reports -> tests.
set -euo pipefail
cd "$(dirname "$0")"
PY="${PYTHON:-python3}"

echo "== 1. Generate synthetic legacy inputs + golden outputs"
$PY examples/sas_to_pyspark/data/generate_sas_data.py
$PY examples/cobol_to_pyspark/data/generate_cobol_data.py

echo "== 2. Run PySpark migrations"
$PY examples/sas_to_pyspark/pyspark_migration/loan_risk_summary.py
$PY examples/cobol_to_pyspark/pyspark_migration/txn_batch_agg.py

if command -v cobc >/dev/null 2>&1; then
  echo "== 2b. Run the real legacy COBOL program (GnuCOBOL)"
  examples/cobol_to_pyspark/legacy_cobol/run_gnucobol.sh
  cmp examples/cobol_to_pyspark/output/gnucobol_output.csv \
      examples/cobol_to_pyspark/data/expected_cobol_output.csv \
    && echo "GnuCOBOL output is byte-identical to the golden reference"
fi

echo "== 3. Data-parity validation"
$PY src/parity_validator.py --name "SAS to PySpark - loan risk summary" --stem sas_to_pyspark_parity \
  --expected examples/sas_to_pyspark/data/expected_sas_output.csv \
  --actual   examples/sas_to_pyspark/output/pyspark_output.csv \
  --pk region,product_type,dq_bucket --report-dir reports
$PY src/parity_validator.py --name "COBOL to PySpark - txn batch aggregation" --stem cobol_to_pyspark_parity \
  --expected examples/cobol_to_pyspark/data/expected_cobol_output.csv \
  --actual   examples/cobol_to_pyspark/output/pyspark_output.csv \
  --pk branch_code,account_id --report-dir reports

echo "== 4. Test suite"
$PY -m pytest -v tests
