#!/usr/bin/env python3
"""PySpark migration of legacy_cobol/TXN_BATCH_AGG.cbl.

COBOL construct                          -> PySpark equivalent (this file)
---------------------------------------     ------------------------------------------------
COPY TXNREC (fixed-width layout)         -> src.copybook.parse_copybook() drives substring() offsets
PIC X(n)                                 -> trimmed-right string (COBOL pads with spaces)
PIC 9(n)                                 -> digits validated, cast to Decimal(n, 0)
PIC S9(9)V99 zoned, trailing overpunch   -> translate() of last byte + sign flag -> Decimal(11, 2)
SORT ... ON ASCENDING KEY                -> not needed: groupBy + final orderBy on the keys
Control break BRANCH -> ACCOUNT          -> groupBy(branch_code, account_id)
EVALUATE TXN-TYPE / IF STATUS = 'R'      -> conditional sums with F.when
88-level / MOVE 99999999 to FIRST-DATE   -> min/max over POSTED rows only (null when none)
Edited PIC -(13)9.99 output              -> DecimalType(15, 2) written as plain text

Malformed records (wrong LRECL, non-numeric PIC 9 data, bad overpunch) are
counted and fail the job, rather than silently becoming nulls.
No Python UDFs: decoding runs entirely as native Spark expressions.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from pyspark.sql import Column, DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DecimalType  # noqa: E402

from src.copybook import Field, parse_copybook, record_length  # noqa: E402
from src.spark_utils import get_spark, write_single_csv  # noqa: E402

HERE = Path(__file__).resolve().parents[1]
COPYBOOK = HERE / "legacy_cobol" / "copybooks" / "TXNREC.cpy"
POS_OVERPUNCH, NEG_OVERPUNCH = "{ABCDEFGHI", "}JKLMNOPQR"
AMOUNT = DecimalType(15, 2)  # matches WS-TOT-* PIC S9(13)V99


def _decode(raw: Column, f: Field) -> Column:
    """Native-expression decoder for one copybook field."""
    if f.kind == "alnum":
        return F.rtrim(raw)
    if f.kind == "unsigned":
        return F.when(raw.rlike(rf"^\d{{{f.length}}}$"), raw.cast(DecimalType(f.digits, 0)))
    # signed zoned decimal, trailing overpunch: last byte carries digit + sign
    last = F.substring(raw, f.length, 1)
    digit = F.translate(last, POS_OVERPUNCH + NEG_OVERPUNCH + "0123456789", "0123456789" * 3)
    digits = F.concat(F.substring(raw, 1, f.length - 1), digit)
    valid = digits.rlike(rf"^\d{{{f.length}}}$")
    int_part = F.substring(digits, 1, f.digits - f.scale)
    frac_part = F.substring(digits, f.digits - f.scale + 1, f.scale)
    text = F.concat(int_part, F.lit("."), frac_part) if f.scale else int_part
    sign = F.when(last.isin(*NEG_OVERPUNCH), F.lit("-")).otherwise(F.lit(""))
    return F.when(valid, F.concat(sign, text).cast(DecimalType(f.digits, f.scale)))


def parse_fixed_width(spark: SparkSession, path: Path, copybook: Path = COPYBOOK) -> DataFrame:
    """Schema-driven parse of a fixed-width extract using the copybook layout."""
    layout = parse_copybook(copybook)
    lrecl = record_length(copybook)
    raw = spark.read.text(str(path)).withColumnRenamed("value", "_rec")
    cols = [_decode(F.substring("_rec", f.offset + 1, f.length), f).alias(f.name) for f in layout]
    parsed = raw.select(F.length("_rec").alias("_len"), *cols)

    invalid = F.col("_len") != lrecl
    for f in layout:
        if f.is_numeric:
            invalid = invalid | F.col(f.name).isNull()
    bad = parsed.filter(invalid).count()
    if bad:
        raise ValueError(f"{bad} malformed record(s) in {path} (LRECL={lrecl})")
    return parsed.drop("_len")


def batch_summary(txn: DataFrame) -> DataFrame:
    posted = F.col("txn_status") != "R"
    amt, ttype = F.col("txn_amount"), F.col("txn_type")
    zero = F.lit(0).cast(AMOUNT)

    def psum(cond: Column, value: Column) -> Column:
        return F.coalesce(F.sum(F.when(posted & cond, value)), zero).cast(AMOUNT)

    is_cr, is_dr, is_rv = ttype == "CR", ttype.isin("DR", "FE"), ttype == "RV"
    posted_date = F.when(posted, F.col("txn_date"))
    return (
        txn.withColumn("account_id", F.lpad(F.col("txn_account_id").cast("string"), 10, "0"))
        .groupBy(F.col("txn_branch_code").alias("branch_code"), "account_id")
        .agg(
            F.count(F.lit(1)).alias("txn_count"),
            F.sum(posted.cast("int")).alias("posted_count"),
            F.sum((~posted).cast("int")).alias("rejected_count"),
            psum(is_cr, amt).alias("total_credits"),
            psum(is_dr, amt).alias("total_debits"),
            psum(is_rv, amt).alias("total_reversals"),
            psum(is_cr | is_rv, amt).alias("_plus"),
            psum(is_dr, amt).alias("_minus"),
            F.min(posted_date).cast("long").alias("first_txn_date"),
            F.max(posted_date).cast("long").alias("last_txn_date"),
        )
        .withColumn("net_amount", (F.col("_plus") - F.col("_minus")).cast(AMOUNT))
        .select("branch_code", "account_id", "txn_count", "posted_count", "rejected_count",
                "total_credits", "total_debits", "total_reversals", "net_amount",
                "first_txn_date", "last_txn_date")
        .orderBy("branch_code", "account_id")
    )


def run(input_path: Path, output: Path, spark: SparkSession | None = None) -> Path:
    spark = spark or get_spark("txn_batch_agg")
    return write_single_csv(batch_summary(parse_fixed_width(spark, input_path)), output)


def main(argv=None):
    ap = argparse.ArgumentParser(description="COBOL TXN_BATCH_AGG -> PySpark")
    ap.add_argument("--input", default=str(HERE / "data" / "TXN_DAILY.dat"))
    ap.add_argument("--output", default=str(HERE / "output" / "pyspark_output.csv"))
    args = ap.parse_args(argv)
    out = run(Path(args.input), Path(args.output))
    print(f"PySpark transaction batch summary written -> {out}")


if __name__ == "__main__":
    main()
