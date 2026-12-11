"""End-to-end migration tests: regenerate data, run PySpark, assert 100% parity."""
import csv
import importlib.util
import shutil
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pytest

from src.copybook import parse_copybook, record_length
from src.parity_validator import validate, write_reports

ROOT = Path(__file__).resolve().parents[1]
SAS = ROOT / "examples" / "sas_to_pyspark"
COB = ROOT / "examples" / "cobol_to_pyspark"


def load(path: Path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


sas_gen = load(SAS / "data" / "generate_sas_data.py")
sas_mig = load(SAS / "pyspark_migration" / "loan_risk_summary.py")
cob_gen = load(COB / "data" / "generate_cobol_data.py")
cob_mig = load(COB / "pyspark_migration" / "txn_batch_agg.py")


def assert_full_parity(res):
    failed = [f"{c.name}: {c.detail}" for c in res.checks if not c.passed]
    assert res.passed, "parity failed:\n" + "\n".join(failed)
    assert res.mismatched_cells == 0
    assert res.expected_rows == res.actual_rows > 0


# ----------------------------------------------------------------- SAS
@pytest.fixture(scope="module")
def sas_run(tmp_path_factory, spark):
    d = tmp_path_factory.mktemp("sas")
    sas_gen.main(["--out-dir", str(d)])
    out = sas_mig.run(d, d / "pyspark_output.csv", spark)
    return d, out


def test_sas_migration_full_parity(sas_run, tmp_path):
    d, out = sas_run
    res = validate(d / "expected_sas_output.csv", out, ["region", "product_type", "dq_bucket"],
                   "SAS loan risk summary")
    write_reports(res, tmp_path, "sas")
    assert_full_parity(res)


def test_sas_business_rules(sas_run):
    d, out = sas_run
    rows = list(csv.DictReader(out.open()))
    buckets = {r["dq_bucket"] for r in rows}
    assert buckets <= {"CURRENT", "01-29 DPD", "30-59 DPD", "60-89 DPD", "90+ NPA"}
    loans = list(csv.DictReader((d / "loans.csv").open()))
    eligible = sum(int(r["loan_count"]) for r in rows)
    assert eligible < len(loans)  # write-offs, micro-loans, orphans excluded
    for r in rows:
        assert Decimal("0") <= Decimal(r["collection_rate"]) <= Decimal("1")
        if r["dq_bucket"] == "CURRENT":
            assert int(r["worst_dpd"]) == 0


# ----------------------------------------------------------------- COBOL
@pytest.fixture(scope="module")
def cobol_run(tmp_path_factory, spark):
    d = tmp_path_factory.mktemp("cobol")
    cob_gen.main(["--out-dir", str(d)])
    out = cob_mig.run(d / "TXN_DAILY.dat", d / "pyspark_output.csv", spark)
    return d, out


def test_cobol_migration_full_parity(cobol_run, tmp_path):
    d, out = cobol_run
    res = validate(d / "expected_cobol_output.csv", out, ["branch_code", "account_id"],
                   "COBOL txn batch aggregation")
    write_reports(res, tmp_path, "cobol")
    assert_full_parity(res)


@pytest.mark.skipif(shutil.which("cobc") is None, reason="GnuCOBOL (cobc) not installed")
def test_real_cobol_program_matches_pyspark(cobol_run, tmp_path):
    """Compile & run the actual legacy COBOL with GnuCOBOL; PySpark must match it exactly."""
    d, out = cobol_run
    cobol_out = tmp_path / "gnucobol_output.csv"
    subprocess.run([str(COB / "legacy_cobol" / "run_gnucobol.sh"), str(d / "TXN_DAILY.dat"),
                    str(cobol_out)], check=True, capture_output=True)
    assert cobol_out.read_text() == (d / "expected_cobol_output.csv").read_text()
    assert_full_parity(validate(cobol_out, out, ["branch_code", "account_id"], "GnuCOBOL vs PySpark"))


def test_copybook_layout():
    cpy = COB / "legacy_cobol" / "copybooks" / "TXNREC.cpy"
    layout = {f.name: f for f in parse_copybook(cpy)}
    assert record_length(cpy) == 80
    amt = layout["txn_amount"]
    assert (amt.offset, amt.length, amt.kind, amt.digits, amt.scale) == (24, 11, "signed", 11, 2)
    assert layout["txn_account_id"].offset == 4 and layout["txn_date"].length == 8


def test_overpunch_decoding(spark, tmp_path):
    cases = {Decimal("123.45"): "0000001234E", Decimal("-123.45"): "0000001234N",
             Decimal("0.00"): "0000000000{", Decimal("-10.00"): "0000000100}",
             Decimal("999999999.99"): "9999999999I"}
    recs = []
    for i, (val, z) in enumerate(cases.items()):
        assert cob_gen.zoned(val) == z
        recs.append(f"BLR1{i:010d}CR20251201{z}UPIPTXN{i:09d}".ljust(80))
    f = tmp_path / "t.dat"
    f.write_text("\n".join(recs) + "\n")
    got = [r.txn_amount for r in cob_mig.parse_fixed_width(spark, f).orderBy("txn_account_id").collect()]
    assert got == list(cases)


def test_malformed_record_is_rejected(spark, tmp_path):
    f = tmp_path / "bad.dat"
    f.write_text("BLR1ABCDEFGHIJCR2025120100000012345UPIPTXN000000001".ljust(80) + "\n")
    with pytest.raises(ValueError, match="malformed"):
        cob_mig.parse_fixed_width(spark, f)


# ----------------------------------------------------------------- validator
def test_validator_catches_regressions(cobol_run, tmp_path):
    d, out = cobol_run
    rows = list(csv.DictReader(out.open()))
    fields = list(rows[0])
    rows[5]["net_amount"] = str(Decimal(rows[5]["net_amount"]) + Decimal("0.01"))  # 1 paisa drift
    del rows[7]                                                                   # dropped row
    bad = tmp_path / "tampered.csv"
    with bad.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    res = validate(d / "expected_cobol_output.csv", bad, ["branch_code", "account_id"])
    assert not res.passed
    failed = {c.name for c in res.checks if not c.passed}
    assert {"Row count", "Primary-key integrity", "Row-by-row PK diff"} <= failed
    assert res.mismatched_cells == 1
    # the 1-paisa drift is accepted only when a tolerance is explicitly configured
    tol = validate(d / "expected_cobol_output.csv", bad, ["branch_code", "account_id"],
                   tolerance=Decimal("0.01"))
    assert tol.mismatched_cells == 0
