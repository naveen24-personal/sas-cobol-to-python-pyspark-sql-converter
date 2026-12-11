## Parity report: SAS to PySpark - loan risk summary — ✅ PASS

- Legacy (expected): `examples/sas_to_pyspark/data/expected_sas_output.csv`
- PySpark (actual): `examples/sas_to_pyspark/output/pyspark_output.csv`
- Primary key: `region, product_type, dq_bucket` · numeric tolerance: `0`
- Rows: expected **70** · actual **70** · mismatched cells: **0**

| # | Check | Result | Detail |
|---|---|---|---|
| 1 | Row count | PASS | expected=70 actual=70 |
| 2 | Schema & column presence | PASS | 12 columns; missing=none extra=none order_match=True |
| 3 | Per-column null counts | PASS | 12 columns compared, 0 expected nulls; differences=none |
| 4 | Numeric sum / min / max (tolerance) | PASS | 9 measure columns, tolerance=0; failing=none |
| 5 | Primary-key integrity | PASS | PK=(region, product_type, dq_bucket); duplicates expected=0 actual=0; missing_in_actual=0 unexpected_in_actual=0 |
| 6 | Row-by-row PK diff | PASS | 70 rows x 12 columns = 840 cells compared; mismatched_cells=0 |

| Numeric column | Legacy sum | PySpark sum | Legacy min / max | PySpark min / max | Match |
|---|---:|---:|---|---|---|
| loan_count | 467 | 467 | 1 / 38 | 1 / 38 | ✔ |
| total_principal | 509499125.84 | 509499125.84 | 34077.85 / 78537657.83 | 34077.85 / 78537657.83 | ✔ |
| total_due | 93388000.64 | 93388000.64 | 10816.58 / 7575238.87 | 10816.58 / 7575238.87 | ✔ |
| total_paid | 89364942.30 | 89364942.30 | 0.00 / 7575238.87 | 0.00 / 7575238.87 | ✔ |
| total_outstanding | 420953641.72 | 420953641.72 | 0.00 / 71825169.46 | 0.00 / 71825169.46 | ✔ |
| avg_credit_score | 51321.15 | 51321.15 | 579.00 / 858.00 | 579.00 / 858.00 | ✔ |
| worst_dpd | 5666 | 5666 | 0 / 350 | 0 / 350 | ✔ |
| missed_installments | 222 | 222 | 0 / 19 | 0 / 19 | ✔ |
| collection_rate | 59.5792 | 59.5792 | 0.0000 / 1.0000 | 0.0000 / 1.0000 | ✔ |
