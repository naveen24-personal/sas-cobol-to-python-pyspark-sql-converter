## Parity report: COBOL to PySpark - txn batch aggregation — ✅ PASS

- Legacy (expected): `examples/cobol_to_pyspark/data/expected_cobol_output.csv`
- PySpark (actual): `examples/cobol_to_pyspark/output/pyspark_output.csv`
- Primary key: `branch_code, account_id` · numeric tolerance: `0`
- Rows: expected **130** · actual **130** · mismatched cells: **0**

| # | Check | Result | Detail |
|---|---|---|---|
| 1 | Row count | PASS | expected=130 actual=130 |
| 2 | Schema & column presence | PASS | 11 columns; missing=none extra=none order_match=True |
| 3 | Per-column null counts | PASS | 11 columns compared, 4 expected nulls; differences=none |
| 4 | Numeric sum / min / max (tolerance) | PASS | 7 measure columns, tolerance=0; failing=none |
| 5 | Primary-key integrity | PASS | PK=(branch_code, account_id); duplicates expected=0 actual=0; missing_in_actual=0 unexpected_in_actual=0 |
| 6 | Row-by-row PK diff | PASS | 130 rows x 11 columns = 1430 cells compared; mismatched_cells=0 |

| Numeric column | Legacy sum | PySpark sum | Legacy min / max | PySpark min / max | Match |
|---|---:|---:|---|---|---|
| txn_count | 1000 | 1000 | 2 / 15 | 2 / 15 | ✔ |
| posted_count | 934 | 934 | 0 / 15 | 0 / 15 | ✔ |
| rejected_count | 66 | 66 | 0 / 13 | 0 / 13 | ✔ |
| total_credits | 132069283.55 | 132069283.55 | 0.00 / 21008886.26 | 0.00 / 21008886.26 | ✔ |
| total_debits | 238301256.24 | 238301256.24 | 0.00 / 46079382.55 | 0.00 / 46079382.55 | ✔ |
| total_reversals | -372165.76 | -372165.76 | -41592.24 / 4996.45 | -41592.24 / 4996.45 | ✔ |
| net_amount | -106604138.45 | -106604138.45 | -45023573.02 / 19575948.78 | -45023573.02 / 19575948.78 | ✔ |
