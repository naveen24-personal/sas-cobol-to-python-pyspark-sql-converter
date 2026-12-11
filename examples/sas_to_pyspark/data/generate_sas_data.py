#!/usr/bin/env python3
"""Generate synthetic retail-banking data for the SAS -> PySpark example.

Outputs (written next to this script unless --out-dir is given):
  customers.csv, loans.csv, payments.csv   - legacy job inputs
  expected_sas_output.csv                  - golden reference ("legacy") output

The golden output is produced by an independent, pure-Python reference
implementation of ``legacy_sas/loan_risk_summary.sas`` using exact Decimal
arithmetic and SAS semantics (BY-group RETAIN, sum-statement null handling,
MEAN ignoring missing values, ROUND half-away-from-zero). It deliberately
shares NO code with the PySpark migration so parity is a genuine check.
"""
from __future__ import annotations

import argparse
import csv
import random
from collections import defaultdict
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

SEED = 20251231
AS_OF = date(2025, 12, 31)
MIN_PRINCIPAL = Decimal("25000")
BKT1, BKT2, BKT3 = 29, 59, 89

REGIONS = ["NORTH", "SOUTH", "EAST", "WEST"]
SEGMENTS = ["RETAIL", "SME", "HNI"]
PRODUCTS = {  # product: (min principal, max principal, rate range, term choices)
    "HOME": (1_500_000, 8_000_000, (8.4, 9.9), [120, 180, 240]),
    "AUTO": (300_000, 1_500_000, (8.9, 11.5), [36, 48, 60]),
    "PERSONAL": (50_000, 800_000, (10.5, 18.0), [12, 24, 36, 48]),
    "CARD_EMI": (10_000, 300_000, (13.0, 24.0), [6, 9, 12, 18]),
}
FIRST = ["Aarav", "Vivaan", "Aditya", "Ananya", "Diya", "Ishaan", "Kavya", "Rohan",
         "Saanvi", "Arjun", "Meera", "Karthik", "Lakshmi", "Nikhil", "Pooja", "Rahul",
         "Sneha", "Vikram", "Divya", "Suresh"]
LAST = ["Sharma", "Reddy", "Iyer", "Patel", "Nair", "Gupta", "Rao", "Singh", "Menon",
        "Kumar", "Das", "Joshi", "Pillai", "Verma", "Naidu"]

C2 = Decimal("0.01")
C4 = Decimal("0.0001")


def q2(x: Decimal) -> Decimal:
    return x.quantize(C2, rounding=ROUND_HALF_UP)


def add_months(d: date, n: int) -> date:
    m = d.month - 1 + n
    y = d.year + m // 12
    m = m % 12 + 1
    return date(y, m, min(d.day, 28))


def emi(principal: Decimal, annual_rate: float, months: int) -> Decimal:
    r = annual_rate / 1200
    val = float(principal) * r * (1 + r) ** months / ((1 + r) ** months - 1)
    return q2(Decimal(str(val)))


# --------------------------------------------------------------------------
# Synthetic data
# --------------------------------------------------------------------------
def generate(rng: random.Random, n_customers: int = 250, n_loans: int = 500):
    customers = []
    for i in range(1, n_customers + 1):
        score = rng.randint(560, 880)
        customers.append({
            "customer_id": f"C{i:05d}",
            "customer_name": f"{rng.choice(FIRST)} {rng.choice(LAST)}",
            "region": rng.choice(REGIONS),
            "segment": rng.choices(SEGMENTS, weights=[70, 22, 8])[0],
            # ~6% of bureau scores missing (thin-file customers) -> tests MEAN() null handling
            "credit_score": "" if rng.random() < 0.06 else str(score),
        })

    loans, payments = [], []
    pay_seq = 0
    for i in range(1, n_loans + 1):
        product = rng.choices(list(PRODUCTS), weights=[15, 25, 35, 25])[0]
        lo, hi, (rlo, rhi), terms = PRODUCTS[product]
        principal = q2(Decimal(rng.randint(lo * 100, hi * 100)) / 100)
        rate = round(rng.uniform(rlo, rhi), 2)
        term = rng.choice(terms)
        orig = date(2024, 7, 1) + timedelta(days=rng.randint(0, 520))
        # 3 orphan loans whose customer is missing from the master -> dropped by INNER JOIN
        cust = f"C{rng.randint(1, n_customers):05d}" if i > 3 else f"C{90000 + i:05d}"
        status = "WRITTEN_OFF" if rng.random() < 0.03 else rng.choices(["ACTIVE", "CLOSED"], [92, 8])[0]
        loan_id = f"L{i:06d}"
        loans.append({
            "loan_id": loan_id, "customer_id": cust, "product_type": product,
            "principal": f"{principal}", "interest_rate": f"{rate:.2f}",
            "origination_date": orig.isoformat(), "term_months": str(term),
            "loan_status": status,
        })

        inst = emi(principal, rate, term)
        risk = rng.random()  # borrower risk profile drives repayment behaviour
        # Installments that fell due up to AS_OF, capped at the latest 12, plus up to
        # 2 future-dated installments that the WHERE= filter must drop.
        due_dates = [add_months(orig, k) for k in range(1, term + 1)]
        past = [d for d in due_dates if d <= AS_OF][-12:]
        future = [d for d in due_dates if d > AS_OF][:2]
        for d in past + future:
            pay_seq += 1
            k = due_dates.index(d) + 1
            r = rng.random()
            paid_date, amount_paid = None, None
            if d > AS_OF:
                pass  # not yet due
            elif risk < 0.70 or r < 0.70:  # clean payer / on-time
                paid_date, amount_paid = d - timedelta(days=rng.randint(0, 5)), inst
            elif r < 0.85:  # late but full
                paid_date, amount_paid = d + timedelta(days=rng.randint(1, 120)), inst
            elif r < 0.93:  # partial
                paid_date = d + timedelta(days=rng.randint(0, 45))
                amount_paid = q2(inst * Decimal(rng.randint(20, 90)) / 100)
            # else: unpaid -> paid_date/amount_paid stay missing
            if paid_date and paid_date > AS_OF:  # payment lands after cut-off -> unpaid as of AS_OF
                paid_date, amount_paid = None, None
            payments.append({
                "payment_id": f"P{pay_seq:08d}", "loan_id": loan_id, "installment_no": str(k),
                "due_date": d.isoformat(),
                "paid_date": paid_date.isoformat() if paid_date else "",
                "amount_due": f"{inst}",
                "amount_paid": f"{amount_paid}" if amount_paid is not None else "",
            })
    return customers, loans, payments


# --------------------------------------------------------------------------
# Golden reference: pure-Python re-implementation of loan_risk_summary.sas
# --------------------------------------------------------------------------
def sas_reference(customers, loans, payments):
    # PROC SORT (WHERE=(due_date <= as_of)) BY loan_id due_date installment_no
    rows = [p for p in payments if date.fromisoformat(p["due_date"]) <= AS_OF]
    rows.sort(key=lambda p: (p["loan_id"], p["due_date"], int(p["installment_no"])))

    # DATA step with BY loan_id / RETAIN / FIRST. / LAST.
    loan_perf = {}
    prev = None
    for idx, p in enumerate(rows):
        first = p["loan_id"] != prev
        last = idx == len(rows) - 1 or rows[idx + 1]["loan_id"] != p["loan_id"]
        if first:
            n, cum_due, cum_paid, max_dpd, missed = 0, Decimal(0), Decimal(0), 0, 0
        due = date.fromisoformat(p["due_date"])
        paid_amt = Decimal(p["amount_paid"]) if p["amount_paid"] else Decimal(0)
        amt_due = Decimal(p["amount_due"])
        dpd = ((AS_OF if not p["paid_date"] else date.fromisoformat(p["paid_date"])) - due).days
        dpd = max(dpd, 0)
        n += 1
        cum_due += amt_due
        cum_paid += paid_amt
        max_dpd = max(max_dpd, dpd)
        if paid_amt < amt_due:
            missed += 1
        if last:
            if max_dpd == 0:
                bucket = "CURRENT"
            elif max_dpd <= BKT1:
                bucket = "01-29 DPD"
            elif max_dpd <= BKT2:
                bucket = "30-59 DPD"
            elif max_dpd <= BKT3:
                bucket = "60-89 DPD"
            else:
                bucket = "90+ NPA"
            loan_perf[p["loan_id"]] = dict(cum_due=cum_due, cum_paid=cum_paid,
                                           max_dpd=max_dpd, missed=missed, bucket=bucket)
        prev = p["loan_id"]

    # PROC SQL enrichment (inner joins + WHERE)
    cust = {c["customer_id"]: c for c in customers}
    groups = defaultdict(list)
    for l in loans:
        perf = loan_perf.get(l["loan_id"])
        c = cust.get(l["customer_id"])
        principal = Decimal(l["principal"])
        if perf is None or c is None or principal < MIN_PRINCIPAL or l["loan_status"] == "WRITTEN_OFF":
            continue
        groups[(c["region"], l["product_type"], perf["bucket"])].append(dict(
            principal=principal,
            score=int(c["credit_score"]) if c["credit_score"] else None,
            outstanding=max(principal - perf["cum_paid"], Decimal(0)),
            **perf))

    out = []
    for key in sorted(groups):
        g = groups[key]
        scores = [x["score"] for x in g if x["score"] is not None]
        tot_due = sum(x["cum_due"] for x in g)
        tot_paid = sum(x["cum_paid"] for x in g)
        out.append({
            "region": key[0], "product_type": key[1], "dq_bucket": key[2],
            "loan_count": len(g),
            "total_principal": q2(sum(x["principal"] for x in g)),
            "total_due": q2(tot_due),
            "total_paid": q2(tot_paid),
            "total_outstanding": q2(sum(x["outstanding"] for x in g)),
            "avg_credit_score": q2(Decimal(sum(scores)) / len(scores)) if scores else None,
            "worst_dpd": max(x["max_dpd"] for x in g),
            "missed_installments": sum(x["missed"] for x in g),
            "collection_rate": (tot_paid / tot_due).quantize(C4, rounding=ROUND_HALF_UP),
        })
    return out


def write_csv(path: Path, rows, fields=None):
    fields = fields or list(rows[0].keys())
    with path.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, lineterminator="\n")
        w.writeheader()
        for r in rows:
            w.writerow({k: "" if r[k] is None else r[k] for k in fields})


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out-dir", default=str(Path(__file__).resolve().parent))
    ap.add_argument("--seed", type=int, default=SEED)
    args = ap.parse_args(argv)
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)

    customers, loans, payments = generate(random.Random(args.seed))
    expected = sas_reference(customers, loans, payments)
    write_csv(out / "customers.csv", customers)
    write_csv(out / "loans.csv", loans)
    write_csv(out / "payments.csv", payments)
    write_csv(out / "expected_sas_output.csv", expected)
    print(f"customers={len(customers)} loans={len(loans)} payments={len(payments)} "
          f"expected_summary_rows={len(expected)} -> {out}")


if __name__ == "__main__":
    main()
