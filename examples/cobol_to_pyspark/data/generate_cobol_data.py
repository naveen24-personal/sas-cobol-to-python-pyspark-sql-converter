#!/usr/bin/env python3
"""Generate the fixed-width mainframe extract for the COBOL -> PySpark example.

Outputs (next to this script unless --out-dir is given):
  TXN_DAILY.dat              - 80-byte records per copybooks/TXNREC.cpy
                               (TXN-AMOUNT is zoned decimal with trailing overpunch sign)
  expected_cobol_output.csv  - golden reference output of TXN_BATCH_AGG.cbl

The golden output comes from an independent pure-Python re-implementation of
the COBOL control-break logic (exact Decimal arithmetic). When GnuCOBOL is
installed, `make cobol-golden` / tests also compile and run the real COBOL
program and confirm it produces byte-identical output.
"""
from __future__ import annotations

import argparse
import csv
import random
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

SEED = 1959  # the year COBOL was born
N_RECORDS = 1000
LRECL = 80
BRANCHES = ["BLR1", "CHN2", "HYD1", "MUM3", "PUN1"]
CHANNELS = ["ATM", "UPI", "NEF", "BRN", "IMP"]

# Trailing overpunch (EBCDIC convention): last digit + sign share one byte
POS = "{ABCDEFGHI"   # +0..+9
NEG = "}JKLMNOPQR"   # -0..-9


def zoned(value: Decimal, digits: int = 11, scale: int = 2) -> str:
    """Encode a Decimal as PIC S9(digits-scale)V9(scale) zoned decimal, sign trailing overpunch."""
    cents = int((abs(value) * (10 ** scale)).to_integral_value())
    s = f"{cents:0{digits}d}"
    if len(s) > digits:
        raise OverflowError(value)
    last = int(s[-1])
    return s[:-1] + (NEG[last] if value < 0 else POS[last])


def generate(rng: random.Random):
    accounts = []
    for b in BRANCHES:
        for _ in range(rng.randint(20, 30)):
            accounts.append((b, f"{rng.randint(10_000_000, 9_999_999_999):010d}"))
    # two dormant accounts that only ever have rejected items -> blank first/last dates
    dormant = set(accounts[:2])
    base = date(2025, 12, 1)
    recs = []
    for i in range(N_RECORDS):
        br, acct = accounts[i % len(accounts)] if i < len(accounts) else rng.choice(accounts)
        ttype = rng.choices(["CR", "DR", "FE", "RV"], weights=[42, 45, 8, 5])[0]
        if ttype == "FE":
            amt = Decimal(rng.choice([1180, 590, 2360, 11800])) / 100
        elif ttype == "RV":
            amt = -Decimal(rng.randint(100, 2_500_000)) / 100 if rng.random() < 0.8 \
                else Decimal(rng.randint(100, 500_000)) / 100
        else:
            amt = Decimal(rng.randint(100, 50_000_000)) / 100   # up to 5 lakh
        if rng.random() < 0.01:
            amt = Decimal(rng.randint(10_000_000, 5_000_000_000)) / 100  # rare RTGS-size items (1L-5Cr)
        status = "R" if ((br, acct) in dormant or rng.random() < 0.04) else "P"
        d = base + timedelta(days=rng.randint(0, 9))
        ref = f"TXN{i + 1:09d}"
        rec = (f"{br:<4}{acct}{ttype}{d:%Y%m%d}{zoned(amt)}"
               f"{rng.choice(CHANNELS)}{status}{ref:<12}").ljust(LRECL)
        assert len(rec) == LRECL
        recs.append(rec)
    rng.shuffle(recs)  # extract arrives unsorted; COBOL SORT / Spark groupBy handle ordering
    return recs


def decode_zoned(s: str, scale: int = 2) -> Decimal:
    last = s[-1]
    if last in POS:
        sign, d = 1, POS.index(last)
    elif last in NEG:
        sign, d = -1, NEG.index(last)
    else:
        sign, d = 1, int(last)
    return sign * Decimal(int(s[:-1] + str(d))) / (10 ** scale)


def cobol_reference(recs):
    """Pure-Python equivalent of TXN_BATCH_AGG.cbl (SORT + 2-level control break)."""
    parsed = [dict(branch=r[0:4], acct=r[4:14], type=r[14:16], date=r[16:24],
                   amt=decode_zoned(r[24:35]), status=r[38], ref=r[39:51]) for r in recs]
    parsed.sort(key=lambda x: (x["branch"], x["acct"], x["date"], x["ref"]))
    out, cur = [], None
    for x in parsed:
        key = (x["branch"], x["acct"])
        if cur is None or cur["key"] != key:              # control break
            cur = dict(key=key, n=0, posted=0, rej=0, cr=Decimal(0), dr=Decimal(0),
                       rv=Decimal(0), net=Decimal(0), first=None, last=None)
            out.append(cur)
        cur["n"] += 1
        if x["status"] == "R":
            cur["rej"] += 1
            continue
        cur["posted"] += 1
        if x["type"] == "CR":
            cur["cr"] += x["amt"]; cur["net"] += x["amt"]
        elif x["type"] in ("DR", "FE"):
            cur["dr"] += x["amt"]; cur["net"] -= x["amt"]
        elif x["type"] == "RV":
            cur["rv"] += x["amt"]; cur["net"] += x["amt"]
        cur["first"] = min(cur["first"] or x["date"], x["date"])
        cur["last"] = max(cur["last"] or x["date"], x["date"])
    return [{
        "branch_code": c["key"][0], "account_id": c["key"][1], "txn_count": c["n"],
        "posted_count": c["posted"], "rejected_count": c["rej"],
        "total_credits": f"{c['cr']:.2f}", "total_debits": f"{c['dr']:.2f}",
        "total_reversals": f"{c['rv']:.2f}", "net_amount": f"{c['net']:.2f}",
        "first_txn_date": c["first"] or "", "last_txn_date": c["last"] or "",
    } for c in out]


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out-dir", default=str(Path(__file__).resolve().parent))
    ap.add_argument("--seed", type=int, default=SEED)
    args = ap.parse_args(argv)
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    recs = generate(random.Random(args.seed))
    (out / "TXN_DAILY.dat").write_text("\n".join(recs) + "\n")
    expected = cobol_reference(recs)
    with (out / "expected_cobol_output.csv").open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(expected[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(expected)
    print(f"records={len(recs)} lrecl={LRECL} expected_account_rows={len(expected)} -> {out}")


if __name__ == "__main__":
    main()
