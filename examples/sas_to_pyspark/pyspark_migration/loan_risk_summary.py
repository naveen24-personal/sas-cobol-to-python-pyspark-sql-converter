#!/usr/bin/env python3
"""PySpark migration of legacy_sas/loan_risk_summary.sas.

SAS construct                         -> PySpark equivalent (this file)
-------------------------------------    ------------------------------------------
%LET macro parameters                 -> RiskParams dataclass / CLI arguments
PROC IMPORT / INFILE ... INPUT        -> spark.read.csv with an explicit schema (DecimalType for money)
PROC SORT (WHERE=(...)) BY ...        -> .filter() + Window.orderBy (no physical sort needed)
DATA step BY loan_id; FIRST./LAST.    -> row_number() / count() over Window.partitionBy("loan_id")
RETAIN + sum statement (x + y)        -> running sum over rowsBetween(unboundedPreceding, currentRow)
                                         with coalesce(x, 0) = SAS sum-statement null semantics
SELECT/WHEN bucketing                 -> F.when(...).otherwise(...)
PROC SQL INNER JOIN + WHERE           -> DataFrame inner joins + filter
MEAN(), ROUND(x, 0.01)                -> exact Decimal sum/count, F.round (HALF_UP like SAS)
PROC EXPORT                           -> single-file CSV writer

No Python UDFs are used: everything runs as native Catalyst expressions.
"""
from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (DateType, DecimalType, IntegerType, StringType,  # noqa: E402
                               StructField, StructType)

from src.spark_utils import get_spark, write_single_csv  # noqa: E402

MONEY = DecimalType(18, 2)
WIDE = DecimalType(20, 2)  # widened operands keep >= 18 fractional digits in Spark decimal division


@dataclass(frozen=True)
class RiskParams:  # == %LET block
    as_of_date: date = date(2025, 12, 31)
    min_principal: int = 25000
    bkt1: int = 29
    bkt2: int = 59
    bkt3: int = 89


CUSTOMER_SCHEMA = StructType([
    StructField("customer_id", StringType()), StructField("customer_name", StringType()),
    StructField("region", StringType()), StructField("segment", StringType()),
    StructField("credit_score", IntegerType()),
])
LOAN_SCHEMA = StructType([
    StructField("loan_id", StringType()), StructField("customer_id", StringType()),
    StructField("product_type", StringType()), StructField("principal", MONEY),
    StructField("interest_rate", DecimalType(5, 2)), StructField("origination_date", DateType()),
    StructField("term_months", IntegerType()), StructField("loan_status", StringType()),
])
PAYMENT_SCHEMA = StructType([
    StructField("payment_id", StringType()), StructField("loan_id", StringType()),
    StructField("installment_no", IntegerType()), StructField("due_date", DateType()),
    StructField("paid_date", DateType()), StructField("amount_due", MONEY),
    StructField("amount_paid", MONEY),
])


def read_csv(spark: SparkSession, path: Path, schema: StructType) -> DataFrame:
    return (spark.read.option("header", True).option("mode", "FAILFAST")
            .option("dateFormat", "yyyy-MM-dd").schema(schema).csv(str(path)))


def loan_performance(payments: DataFrame, p: RiskParams) -> DataFrame:
    """DATA step: BY loan_id with RETAIN running totals and FIRST./LAST. logic."""
    as_of = F.lit(p.as_of_date)
    by_loan = Window.partitionBy("loan_id").orderBy("due_date", "installment_no")
    running = by_loan.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    paid = F.coalesce(F.col("amount_paid"), F.lit(0).cast(MONEY))      # sum-statement semantics
    dpd = F.greatest(F.datediff(F.coalesce("paid_date", as_of), F.col("due_date")), F.lit(0))

    perf = (
        payments.filter(F.col("due_date") <= as_of)                    # WHERE= on PROC SORT
        .withColumn("dpd", dpd)
        .withColumn("_seq", F.row_number().over(by_loan))               # FIRST.loan_id <=> _seq == 1
        .withColumn("_n", F.count(F.lit(1)).over(Window.partitionBy("loan_id")))
        .withColumn("n_installments", F.count(F.lit(1)).over(running))  # RETAIN counters
        .withColumn("cum_due", F.sum("amount_due").over(running))
        .withColumn("cum_paid", F.sum(paid).over(running))
        .withColumn("max_dpd", F.max("dpd").over(running))
        .withColumn("missed_cnt", F.sum((paid < F.col("amount_due")).cast("int")).over(running))
        .filter(F.col("_seq") == F.col("_n"))                           # IF LAST.loan_id THEN OUTPUT
    )
    bucket = (F.when(F.col("max_dpd") == 0, "CURRENT")
              .when(F.col("max_dpd") <= p.bkt1, "01-29 DPD")
              .when(F.col("max_dpd") <= p.bkt2, "30-59 DPD")
              .when(F.col("max_dpd") <= p.bkt3, "60-89 DPD")
              .otherwise("90+ NPA"))
    return perf.select("loan_id", "n_installments", "cum_due", "cum_paid", "max_dpd",
                       "missed_cnt", bucket.alias("dq_bucket"))


def risk_summary(customers: DataFrame, loans: DataFrame, payments: DataFrame,
                 p: RiskParams = RiskParams()) -> DataFrame:
    perf = loan_performance(payments, p)

    enriched = (                                                        # PROC SQL enrichment
        loans.alias("l")
        .join(perf.alias("p"), "loan_id", "inner")
        .join(customers.alias("c"), "customer_id", "inner")
        .filter((F.col("l.principal") >= p.min_principal) & (F.col("l.loan_status") != "WRITTEN_OFF"))
        .select("loan_id", "customer_id", "c.region", "l.product_type", "l.principal",
                "c.credit_score", "p.cum_due", "p.cum_paid", "p.max_dpd", "p.missed_cnt",
                "p.dq_bucket",
                F.greatest(F.col("l.principal") - F.col("p.cum_paid"), F.lit(0).cast(MONEY))
                 .alias("outstanding"))
    )

    sum_paid = F.sum("cum_paid").cast(WIDE)
    sum_due = F.sum("cum_due").cast(WIDE)
    n_scores = F.count("credit_score")                                   # MEAN ignores missing
    avg_score = F.when(n_scores > 0,
                       F.round(F.sum("credit_score").cast(DecimalType(20, 0))
                               / n_scores.cast(DecimalType(20, 0)), 2))

    return (
        enriched.groupBy("region", "product_type", "dq_bucket")
        .agg(
            F.count(F.lit(1)).alias("loan_count"),
            F.round(F.sum("principal"), 2).cast(MONEY).alias("total_principal"),
            F.round(F.sum("cum_due"), 2).cast(MONEY).alias("total_due"),
            F.round(F.sum("cum_paid"), 2).cast(MONEY).alias("total_paid"),
            F.round(F.sum("outstanding"), 2).cast(MONEY).alias("total_outstanding"),
            avg_score.cast(DecimalType(8, 2)).alias("avg_credit_score"),
            F.max("max_dpd").alias("worst_dpd"),
            F.sum("missed_cnt").alias("missed_installments"),
            F.round(sum_paid / sum_due, 4).cast(DecimalType(8, 4)).alias("collection_rate"),
        )
        .orderBy("region", "product_type", "dq_bucket")
    )


def run(data_dir: Path, output: Path, spark: SparkSession | None = None) -> Path:
    spark = spark or get_spark("loan_risk_summary")
    result = risk_summary(
        read_csv(spark, data_dir / "customers.csv", CUSTOMER_SCHEMA),
        read_csv(spark, data_dir / "loans.csv", LOAN_SCHEMA),
        read_csv(spark, data_dir / "payments.csv", PAYMENT_SCHEMA),
    )
    return write_single_csv(result, output)


def main(argv=None):
    here = Path(__file__).resolve().parents[1]
    ap = argparse.ArgumentParser(description="SAS loan_risk_summary -> PySpark")
    ap.add_argument("--data-dir", default=str(here / "data"))
    ap.add_argument("--output", default=str(here / "output" / "pyspark_output.csv"))
    args = ap.parse_args(argv)
    out = run(Path(args.data_dir), Path(args.output))
    print(f"PySpark loan risk summary written -> {out}")


if __name__ == "__main__":
    main()
