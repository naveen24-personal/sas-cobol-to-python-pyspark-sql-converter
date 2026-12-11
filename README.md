# SAS & COBOL → PySpark Migration Portfolio

**Legacy analytics and mainframe batch migrated to PySpark, with an automated check that the numbers match exactly.**

Two typical enterprise banking workloads, each migrated end-to-end and checked cell-by-cell against the legacy output:

| Example | Legacy source | PySpark target | Result |
|---|---|---|---|
| Credit-risk delinquency MIS | `loan_risk_summary.sas` (macros, BY-group `RETAIN` / `FIRST.` / `LAST.`, DPD bucketing, `PROC SQL`) | `loan_risk_summary.py` | ✅ 70/70 rows, 840 cells, **0 mismatches** |
| Core-banking nightly batch | `TXN_BATCH_AGG.cbl` + `TXNREC.cpy` (80-byte fixed width, `PIC S9(9)V99` zoned overpunch, `SORT` + 2-level control break) | `txn_batch_agg.py` | ✅ 130/130 rows, 1,430 cells, **0 mismatches** |

The COBOL program in this repo compiles and runs under **GnuCOBOL 3.2**. Its real output is **byte-identical** to the reference output, and the PySpark migration matches it with 0 mismatches. CI checks this with `test_real_cobol_program_matches_pyspark`.

---

## Why this approach
Migration clients don't pay for code that only looks right. They pay for numbers that reconcile. Every migration here comes with:

- **Exact arithmetic.** Money uses `DecimalType` and HALF-UP rounding the way SAS `ROUND()` does, not floats.
- **Legacy semantics kept on purpose.** This covers SAS sum-statement null handling, `MEAN()` skipping missing values, COBOL overpunch signs, and space-padded `PIC X`.
- **No Python UDFs.** Everything runs as native Catalyst expressions, so it scales on Databricks, EMR, Glue or Dataproc.
- **Automated parity sign-off.** `src/parity_validator.py` produces Markdown and JSON evidence for UAT and audit.

## Architecture

```
 Legacy world                               PySpark world
 ─────────────                              ─────────────
 customers/loans/payments.csv ─┐            spark.read.csv(explicit schema, Decimal)
   loan_risk_summary.sas       │            Window(partitionBy loan_id) = BY / RETAIN / LAST.
                               ├─► golden ◄─┤ joins + groupBy               ──► pyspark_output.csv
 TXN_DAILY.dat (LRECL=80) ─────┘   output   │ copybook-driven substring() parser
   TXNREC.cpy + TXN_BATCH_AGG.cbl           │ overpunch decode → Decimal(11,2)
                                            │ groupBy(branch, account) = control break
                         │                                │
                         └────────► src/parity_validator.py ◄──┘
                                   row count · schema · nulls · sum/min/max
                                   PK integrity · cell-by-cell diff
                                   → reports/*.md + reports/*.json (exit 1 on any diff)
```

## Pattern mapping

| Legacy construct | PySpark implementation |
|---|---|
| `%LET as_of_date = '31DEC2025'd;` | `RiskParams` dataclass (typed and overridable) |
| `PROC IMPORT` / `INFILE ... INPUT` | `spark.read.schema(...)` with `DecimalType(18,2)` money columns, `FAILFAST` |
| `PROC SORT (WHERE=(...)) BY ...` | `.filter()` + `Window.orderBy` (no global sort) |
| `BY loan_id; FIRST.loan_id / LAST.loan_id` | `row_number()` and `count()` over `Window.partitionBy("loan_id")` |
| `RETAIN` + sum statement `cum_paid + amount_paid` | running `sum(coalesce(x,0))` over `rowsBetween(unboundedPreceding, currentRow)` |
| `SELECT; WHEN (...) ...; OTHERWISE` | `F.when(...).otherwise(...)` |
| `PROC SQL` inner joins / `MAX(a,b)` | DataFrame joins / `F.greatest` |
| `ROUND(MEAN(x), 0.01)` | exact Decimal `sum/count` + `F.round` (HALF_UP), with `NULL` when every value is missing |
| `COPY TXNREC.` | `src/copybook.py` parses the copybook and drives the field offsets |
| `PIC X(n)` / `PIC 9(n)` | `rtrim(substring)` / validated `cast(Decimal(n,0))` |
| `PIC S9(9)V99` (zoned, trailing overpunch `{A-I}` / `}J-R`) | `translate()` the last byte, then add the sign and cast to `Decimal(11,2)` |
| `SORT ... OUTPUT PROCEDURE` + control break | `groupBy(branch_code, account_id)` + `orderBy` |
| `EVALUATE TXN-TYPE` / `IF STATUS = 'R'` | conditional aggregates `sum(when(posted & cond, amt))` |
| Edited output `PIC -(13)9.99` | `DecimalType(15,2)` written as plain text |
| Bad data → S0C7 abend | malformed records are counted and the job fails loudly; they never become silent nulls |

## Parity validation (actual output from the latest run)

**SAS → PySpark: loan risk summary, ✅ PASS**

| # | Check | Result | Detail |
|---|---|---|---|
| 1 | Row count | PASS | expected=70 actual=70 |
| 2 | Schema & column presence | PASS | 12 columns; missing=none extra=none order_match=True |
| 3 | Per-column null counts | PASS | 12 columns compared, 0 expected nulls; differences=none |
| 4 | Numeric sum / min / max (tolerance) | PASS | 9 measure columns, tolerance=0; failing=none |
| 5 | Primary-key integrity | PASS | PK=(region, product_type, dq_bucket); duplicates expected=0 actual=0; missing_in_actual=0 unexpected_in_actual=0 |
| 6 | Row-by-row PK diff | PASS | 70 rows x 12 columns = 840 cells compared; mismatched_cells=0 |

**COBOL → PySpark: transaction batch aggregation, ✅ PASS**

| # | Check | Result | Detail |
|---|---|---|---|
| 1 | Row count | PASS | expected=130 actual=130 |
| 2 | Schema & column presence | PASS | 11 columns; missing=none extra=none order_match=True |
| 3 | Per-column null counts | PASS | 11 columns compared, 4 expected nulls; differences=none |
| 4 | Numeric sum / min / max (tolerance) | PASS | 7 measure columns, tolerance=0; failing=none |
| 5 | Primary-key integrity | PASS | PK=(branch_code, account_id); duplicates expected=0 actual=0; missing_in_actual=0 unexpected_in_actual=0 |
| 6 | Row-by-row PK diff | PASS | 130 rows x 11 columns = 1430 cells compared; mismatched_cells=0 |

Full reports, including per-column sums, minimums and maximums, are in [`reports/`](reports/).

**Test suite:** `8 passed`. The suite covers both end-to-end parity runs, the real GnuCOBOL run, the copybook layout, overpunch decoding, malformed-record rejection, and a check that the validator catches a 1-paisa drift and a dropped row.

## Quickstart

```bash
# Prereqs: Python 3.9+, Java 11/17/21 (for Spark); optional: GnuCOBOL (apt install gnucobol)
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

./run_all.sh                     # generate → migrate → (GnuCOBOL) → validate → pytest
```

Or run each step yourself:

```bash
python examples/sas_to_pyspark/data/generate_sas_data.py
python examples/sas_to_pyspark/pyspark_migration/loan_risk_summary.py
python src/parity_validator.py --name "SAS loan risk" \
  --expected examples/sas_to_pyspark/data/expected_sas_output.csv \
  --actual   examples/sas_to_pyspark/output/pyspark_output.csv \
  --pk region,product_type,dq_bucket --report-dir reports

python examples/cobol_to_pyspark/data/generate_cobol_data.py
python examples/cobol_to_pyspark/pyspark_migration/txn_batch_agg.py
examples/cobol_to_pyspark/legacy_cobol/run_gnucobol.sh      # optional: run the real COBOL
python src/parity_validator.py --name "COBOL txn batch" \
  --expected examples/cobol_to_pyspark/data/expected_cobol_output.csv \
  --actual   examples/cobol_to_pyspark/output/pyspark_output.csv \
  --pk branch_code,account_id --report-dir reports

pytest -v
```

The validator returns exit code `1` on any difference, so it can gate a CI/CD pipeline or a UAT sign-off. Use `--tolerance 0.01` only when the client explicitly accepts rounding drift.

## Repository layout

```
examples/
  sas_to_pyspark/
    legacy_sas/loan_risk_summary.sas         legacy SAS job
    data/generate_sas_data.py                synthetic inputs + golden output
    data/*.csv                               customers (250), loans (500), payments (4,781), expected (70)
    pyspark_migration/loan_risk_summary.py   PySpark migration
  cobol_to_pyspark/
    legacy_cobol/copybooks/TXNREC.cpy        80-byte record layout
    legacy_cobol/TXN_BATCH_AGG.cbl           SORT + control-break batch program
    legacy_cobol/run_gnucobol.sh             compile & run off-host with GnuCOBOL
    data/generate_cobol_data.py              fixed-width extract + golden output
    data/TXN_DAILY.dat, expected_cobol_output.csv
    pyspark_migration/txn_batch_agg.py       copybook-driven PySpark migration
src/
  copybook.py          copybook → field layout parser
  parity_validator.py  data-parity validation framework (Markdown + JSON reports)
  spark_utils.py       Spark session + single-file CSV writer
tests/test_migrations.py
reports/               latest parity evidence
run_all.sh
```

## Notes on the reference ("golden") outputs
All data is **synthetic** (seeded and reproducible) and contains no client or personal data.

- **COBOL:** the generator's golden file is confirmed by compiling and running the actual `TXN_BATCH_AGG.cbl` with GnuCOBOL. The outputs are byte-identical.
- **SAS:** no SAS runtime is used. The golden file comes from a separate pure-Python, exact-Decimal implementation of the SAS program's semantics, which shares no code with the PySpark migration. On a client engagement, the golden file is the client's own production SAS output, and the same validator runs unchanged.

## Engagement model
1. **Pilot (fixed price):** migrate 3–5 programs and deliver a parity report like the ones above.
2. **Scale-out:** run the migration program on a weekly retainer, with a parity gate in CI for every converted job.
3. **Targets:** Databricks, AWS EMR/Glue, GCP Dataproc, Azure Synapse/Fabric, or on-prem Spark.


**Contact:** [vadisanaveen005@gmail.com](mailto:vadisanaveen005@gmail.com)

