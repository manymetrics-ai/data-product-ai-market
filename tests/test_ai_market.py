"""Unit tests of the AI Market parsers and housekeeping (run in CI, no Spark needed)."""
import datetime as dt
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(os.path.join(ROOT, "10_product", "ai_market", "ingest"))
sys.path.append(os.path.join(ROOT, "10_product", "ai_market", "housekeeping"))
import parsers  # noqa: E402
import housekeeping  # noqa: E402

FIX = os.path.join(ROOT, "tests", "fixtures")


def _read(name):
    with open(os.path.join(FIX, name), encoding="utf-8-sig") as f:
        return f.read()


def test_eurostat_cells_and_low_reliability_flag():
    rows = parsers.parse("eurostat_jsonstat", _read("eurostat_small.json"), "eurostat_isoc_eb_ai")
    assert len(rows) == 8
    es_ge250_2025 = [r for r in rows if r["geo_code"] == "ES" and r["size_emp_code"] == "GE250" and r["time_code"] == "2025"][0]
    assert es_ge250_2025["value_pct"] is None and es_ge250_2025["low_reliability_flag"] is True
    es_10_49_2025 = [r for r in rows if r["geo_code"] == "ES" and r["size_emp_code"] == "10-49" and r["time_code"] == "2025"][0]
    assert es_10_49_2025["value_pct"] == 17.17 and es_10_49_2025["indic_is_code"] == "E_AI_TANY"


def test_dirce_reads_codes_and_ids_not_names():
    rows = parsers.parse("ine_tempus_dirce", _read("dirce_small.json"), "ine_dirce_39372")
    assert [r["territory_code"] for r in rows] == ["00", "13", "13"]
    assert rows[0]["territory_level_code"] == "national" and rows[1]["territory_level_code"] == "region"
    assert rows[1]["cnae_ine_code"] == "MBX" and rows[1]["employee_band_id"] == "15730"
    assert rows[0]["companies_cnt"] == 100 and isinstance(rows[0]["companies_cnt"], int)  # 100.0 in the file
    assert rows[2]["employee_band_id"] == "382512"          # band without INE code: the id is used
    assert rows[2]["companies_cnt"] is None and rows[2]["secret_flag"] is True


def test_eticce_csv_codes_decimals_and_period():
    rows = parsers.parse("ine_px_csv", _read("eticce_small.csv"), "ine_eticce_ccaa_82404", "2026-Q1")
    assert rows[0]["territory_name"] == "Total nacional" and rows[0]["indicator_code"] == "D.1"
    assert rows[0]["value_pct"] == 33.6 and rows[1]["value_pct"] == 42.15
    assert rows[2]["indicator_code"] == "D.1.A" and rows[2]["value_pct"] is None and rows[2]["value_text"] == ".."
    assert all(r["reference_period_code"] == "2026-Q1" for r in rows)


def test_housekeeping_keeps_three_good_runs_and_the_latest():
    runs = [{"name": f"2026{m:02d}01", "path": f"/x/2026{m:02d}01", "ok": True} for m in range(1, 7)]
    runs.append({"name": "20260115", "path": "/x/20260115", "ok": False})
    delete = housekeeping.plan(runs, dt.date(2026, 12, 30), keep_good=3)
    assert sorted(delete) == ["/x/20260101", "/x/20260115", "/x/20260201", "/x/20260301"]
