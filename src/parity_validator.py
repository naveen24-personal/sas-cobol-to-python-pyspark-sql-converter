#!/usr/bin/env python3
"""Automated data-parity validator: legacy (SAS/COBOL) output vs. PySpark output.

Checks
  1. row_count        exact row-count match
  2. schema           same columns, same order (missing / extra columns reported)
  3. null_counts      per-column null (empty) count parity
  4. numeric_profile  per numeric column: sum, min, max within tolerance
  5. primary_key      PK uniqueness on both sides; missing / extra keys
  6. row_diff         PK-aligned cell-by-cell diff (numeric within tolerance,
                      text exact) - 0 mismatches required

Numbers are compared as exact Decimals (no float drift). Reports are written as
Markdown + JSON. Exit code is 0 on PASS, 1 on FAIL - CI friendly.

usage:
  python src/parity_validator.py --name "SAS loan risk" \
      --expected expected.csv --actual pyspark_output.csv \
      --pk region,product_type,dq_bucket --report-dir reports/ [--tolerance 0]
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

MAX_DIFFS_IN_REPORT = 25


@dataclass
class Check:
    name: str
    passed: bool
    detail: str


@dataclass
class ParityResult:
    name: str
    expected_path: str
    actual_path: str
    primary_key: list[str]
    tolerance: str
    expected_rows: int = 0
    actual_rows: int = 0
    mismatched_cells: int = 0
    checks: list[Check] = field(default_factory=list)
    numeric_profile: dict = field(default_factory=dict)
    sample_diffs: list[dict] = field(default_factory=list)
    generated_at: str = ""

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)

    def to_dict(self) -> dict:
        d = asdict(self)
        d["status"] = "PASS" if self.passed else "FAIL"
        return d


def _read(path: Path) -> tuple[list[str], list[dict]]:
    with path.open(newline="") as fh:
        rdr = csv.DictReader(fh)
        rows = [{k: (v if v not in ("", None) else None) for k, v in r.items()} for r in rdr]
        return list(rdr.fieldnames or []), rows


def _dec(v):
    if v is None:
        return None
    try:
        return Decimal(v)
    except InvalidOperation:
        return None


def _numeric_columns(cols, *datasets) -> list[str]:
    out = []
    for c in cols:
        vals = [r.get(c) for rows in datasets for r in rows if r.get(c) is not None]
        if vals and all(_dec(v) is not None for v in vals):
            out.append(c)
    return out


def validate(expected: Path, actual: Path, pk: list[str], name: str = "parity",
             tolerance: Decimal = Decimal("0")) -> ParityResult:
    res = ParityResult(name, str(expected), str(actual), pk, str(tolerance),
                       generated_at=datetime.now(timezone.utc).isoformat(timespec="seconds"))
    e_cols, e_rows = _read(expected)
    a_cols, a_rows = _read(actual)
    res.expected_rows, res.actual_rows = len(e_rows), len(a_rows)

    # 1. row count
    res.checks.append(Check("Row count", len(e_rows) == len(a_rows),
                            f"expected={len(e_rows)} actual={len(a_rows)}"))

    # 2. schema
    missing = [c for c in e_cols if c not in a_cols]
    extra = [c for c in a_cols if c not in e_cols]
    order_ok = e_cols == a_cols
    res.checks.append(Check(
        "Schema & column presence", not missing and not extra and order_ok,
        f"{len(e_cols)} columns; missing={missing or 'none'} extra={extra or 'none'} "
        f"order_match={order_ok}"))
    common = [c for c in e_cols if c in a_cols]

    # 3. null counts
    null_diffs = {}
    for c in common:
        en = sum(r[c] is None for r in e_rows)
        an = sum(r[c] is None for r in a_rows)
        if en != an:
            null_diffs[c] = {"expected": en, "actual": an}
    total_nulls = sum(r[c] is None for r in e_rows for c in common)
    res.checks.append(Check("Per-column null counts", not null_diffs,
                            f"{len(common)} columns compared, {total_nulls} expected nulls; "
                            f"differences={null_diffs or 'none'}"))

    # 4. numeric profile
    numeric = [c for c in _numeric_columns(common, e_rows, a_rows) if c not in pk]
    # identifiers / yyyymmdd dates are compared exactly in the row diff, but summing them is meaningless
    profiled = [c for c in numeric if not (c.endswith("_date") or c.endswith("_id"))]
    prof_fail = []
    for c in profiled:
        stats = {}
        for side, rows in (("expected", e_rows), ("actual", a_rows)):
            vals = [_dec(r[c]) for r in rows if r[c] is not None]
            stats[side] = {"sum": sum(vals, Decimal(0)), "min": min(vals, default=None),
                           "max": max(vals, default=None)}
        ok = all(
            (stats["expected"][k] is None and stats["actual"][k] is None) or
            (stats["expected"][k] is not None and stats["actual"][k] is not None and
             abs(stats["expected"][k] - stats["actual"][k]) <= tolerance)
            for k in ("sum", "min", "max"))
        if not ok:
            prof_fail.append(c)
        res.numeric_profile[c] = {s: {k: (str(v) if v is not None else None) for k, v in d.items()}
                                  for s, d in stats.items()} | {"match": ok}
    res.checks.append(Check("Numeric sum / min / max (tolerance)", not prof_fail,
                            f"{len(profiled)} measure columns, tolerance={tolerance}; "
                            f"failing={prof_fail or 'none'}"))

    # 5. primary key
    def index(rows):
        idx, dups = {}, 0
        for r in rows:
            k = tuple(r.get(c) for c in pk)
            dups += k in idx
            idx[k] = r
        return idx, dups

    e_idx, e_dup = index(e_rows)
    a_idx, a_dup = index(a_rows)
    only_e = sorted(set(e_idx) - set(a_idx), key=str)
    only_a = sorted(set(a_idx) - set(e_idx), key=str)
    res.checks.append(Check(
        "Primary-key integrity", not (e_dup or a_dup or only_e or only_a),
        f"PK=({', '.join(pk)}); duplicates expected={e_dup} actual={a_dup}; "
        f"missing_in_actual={len(only_e)} unexpected_in_actual={len(only_a)}"))
    for k in only_e[:MAX_DIFFS_IN_REPORT]:
        res.sample_diffs.append({"key": list(k), "column": "*", "expected": "row present", "actual": "MISSING"})
    for k in only_a[:MAX_DIFFS_IN_REPORT]:
        res.sample_diffs.append({"key": list(k), "column": "*", "expected": "MISSING", "actual": "row present"})

    # 6. row-by-row diff
    mismatches = 0
    num_set = set(numeric)
    for k in sorted(set(e_idx) & set(a_idx), key=str):
        er, ar = e_idx[k], a_idx[k]
        for c in common:
            ev, av = er[c], ar[c]
            if c in num_set and ev is not None and av is not None:
                same = abs(_dec(ev) - _dec(av)) <= tolerance
            else:
                same = ev == av
            if not same:
                mismatches += 1
                if len(res.sample_diffs) < MAX_DIFFS_IN_REPORT:
                    res.sample_diffs.append({"key": list(k), "column": c, "expected": ev, "actual": av})
    res.mismatched_cells = mismatches
    compared = len(set(e_idx) & set(a_idx))
    res.checks.append(Check("Row-by-row PK diff", mismatches == 0 and not only_e and not only_a,
                            f"{compared} rows x {len(common)} columns = {compared * len(common)} "
                            f"cells compared; mismatched_cells={mismatches}"))
    return res


def to_markdown(res: ParityResult) -> str:
    status = "✅ PASS" if res.passed else "❌ FAIL"
    lines = [
        f"## Parity report: {res.name} — {status}",
        "",
        f"- Legacy (expected): `{res.expected_path}`",
        f"- PySpark (actual): `{res.actual_path}`",
        f"- Primary key: `{', '.join(res.primary_key)}` · numeric tolerance: `{res.tolerance}`",
        f"- Rows: expected **{res.expected_rows}** · actual **{res.actual_rows}** · "
        f"mismatched cells: **{res.mismatched_cells}**",
        "",
        "| # | Check | Result | Detail |",
        "|---|---|---|---|",
    ]
    for i, c in enumerate(res.checks, 1):
        lines.append(f"| {i} | {c.name} | {'PASS' if c.passed else 'FAIL'} | {c.detail} |")
    if res.numeric_profile:
        lines += ["", "| Numeric column | Legacy sum | PySpark sum | Legacy min / max | PySpark min / max | Match |",
                  "|---|---:|---:|---|---|---|"]
        for c, p in res.numeric_profile.items():
            e, a = p["expected"], p["actual"]
            lines.append(f"| {c} | {e['sum']} | {a['sum']} | {e['min']} / {e['max']} | "
                         f"{a['min']} / {a['max']} | {'✔' if p['match'] else '✘'} |")
    if res.sample_diffs:
        lines += ["", f"### First {len(res.sample_diffs)} differences", "",
                  "| Key | Column | Legacy | PySpark |", "|---|---|---|---|"]
        for d in res.sample_diffs:
            lines.append(f"| {' / '.join(map(str, d['key']))} | {d['column']} | {d['expected']} | {d['actual']} |")
    return "\n".join(lines) + "\n"


def write_reports(res: ParityResult, report_dir: Path, stem: str) -> tuple[Path, Path]:
    report_dir.mkdir(parents=True, exist_ok=True)
    md, js = report_dir / f"{stem}.md", report_dir / f"{stem}.json"
    md.write_text(to_markdown(res))
    js.write_text(json.dumps(res.to_dict(), indent=2, default=str))
    return md, js


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Legacy vs PySpark data-parity validator")
    ap.add_argument("--expected", required=True, help="legacy/golden CSV")
    ap.add_argument("--actual", required=True, help="PySpark output CSV")
    ap.add_argument("--pk", required=True, help="comma-separated primary-key columns")
    ap.add_argument("--name", default="parity")
    ap.add_argument("--tolerance", default="0", help="absolute numeric tolerance (default exact)")
    ap.add_argument("--report-dir", default="reports")
    ap.add_argument("--stem", default=None, help="report file name stem")
    args = ap.parse_args(argv)

    res = validate(Path(args.expected), Path(args.actual), args.pk.split(","), args.name,
                   Decimal(args.tolerance))
    stem = args.stem or args.name.lower().replace(" ", "_").replace("/", "_")
    md, js = write_reports(res, Path(args.report_dir), stem)
    print(to_markdown(res))
    print(f"Reports: {md} | {js}")
    return 0 if res.passed else 1


if __name__ == "__main__":
    sys.exit(main())
