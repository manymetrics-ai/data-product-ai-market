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


# ---------- Correspondence tables (approved 30/12/2026) ----------
import csv  # noqa: E402

REF = os.path.join(ROOT, "10_product", "ai_market", "reference")


def _ref(name):
    with open(os.path.join(REF, name), encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_band_table_covers_the_13_dirce_bands():
    rows = _ref("employee_band_to_size_emp.csv")
    assert len(rows) == 13 and len({r["employee_band_id"] for r in rows}) == 13
    by = {r["employee_band_name"]: r["size_emp_code"] for r in rows}
    assert by["De 200 a 249"] == "50-249" and by["De 250 a 999"] == "GE250" and by["Total"] == ""


def test_cnae_table_scope_and_classification_versions():
    rows = _ref("cnae_ine_to_nace_eurostat.csv")
    assert len(rows) == 82 and len({r["cnae_ine_code"] for r in rows}) == 82
    scope = [r for r in rows if r["in_ai_survey_scope_flag"] == "true"]
    assert len(scope) == 63 and all(r["nace_eurostat_code"] for r in scope)
    assert all(r["source_classification_code"] == "CNAE_2009" and r["target_classification_code"] == "NACE_R2" for r in rows)
    by = {r["cnae_ine_code"]: r for r in rows}
    assert by["BJX"]["cnae_2009_code"] == "19" and by["BJX"]["nace_eurostat_code"] == "C19"
    assert by["BCX"]["cnae_2009_code"] == "12" and by["GCX"]["nace_eurostat_code"] == "J62_J63"
    assert by["GEX"]["in_ai_survey_scope_flag"] == "false" and by["JFB"]["nace_eurostat_code"] == "S951"


def test_territory_table_has_the_19_regions_and_the_national_total():
    rows = _ref("eticce_territory_to_ine.csv")
    codes = sorted(r["territory_code"] for r in rows)
    assert codes == [f"{i:02d}" for i in range(0, 20)]


# ---------- C4: INE table by size and capped raking (approved 30/12/2026) ----------
sys.path.append(os.path.join(ROOT, "10_product", "ai_market", "pipelines"))
import ipf  # noqa: E402


def test_eticce_size_levels_and_footer_skipped():
    rows = parsers.parse("ine_px_csv_size", _read("eticce_size_small.csv"), "ine_eticce_size_82382", "2026-Q1")
    assert [r["activity_level_code"] for r in rows] == ["total", "sector", "subgroup", "cross_cutting"]
    assert rows[0]["value_pct"] == 48.92 and rows[0]["size_name"] == "De 50 a 249"
    assert rows[3]["size_name"] == "De 250 y más"


def test_capped_ipf_matches_margins_and_never_exceeds_100():
    n = {("A", "s"): 100, ("A", "l"): 10, ("B", "s"): 200, ("B", "l"): 5}
    row_t = {"A": 100 * 0.40 + 10 * 0.95, "B": 200 * 0.25 + 5 * 0.90}       # region targets (companies)
    col_t = {"s": 100 * 0.40 + 200 * 0.25, "l": 10 * 0.95 + 5 * 0.90}         # size targets (companies)
    start = {k: v * 0.5 for k, v in n.items()}
    x, it, ok = ipf.capped_ipf(n, row_t, col_t, start)
    assert ok
    assert all(x[k] <= n[k] + 1e-9 for k in n)
    assert abs(x[("A", "s")] + x[("A", "l")] - row_t["A"]) / 110 * 100 <= 0.01
    assert abs(x[("A", "l")] + x[("B", "l")] - col_t["l"]) / 15 * 100 <= 0.02


def test_capped_ipf_saturated_cell_stays_at_cap():
    n = {("A", "s"): 10, ("A", "l"): 2, ("B", "s"): 10, ("B", "l"): 2}
    row_t = {"A": 8.0, "B": 4.0}
    col_t = {"s": 8.0, "l": 4.0}
    start = {("A", "s"): 5.0, ("A", "l"): 2.0, ("B", "s"): 3.0, ("B", "l"): 1.0}
    x, it, ok = ipf.capped_ipf(n, row_t, col_t, start)
    assert x[("A", "l")] <= 2 + 1e-9 and x[("B", "l")] <= 2 + 1e-9 and ok


# ---------- PLACSP exploration (approved 30/12/2026) ----------
import placsp  # noqa: E402  (10_product/ai_market/ingest, already on the path)


def test_placsp_keywords_capitals_and_boundaries():
    assert placsp.matched_terms("Servicio de asistente basado en IA (LLM)") == ["IA", "LLM"]
    assert placsp.matched_terms("REPARACIÓN DE LA VIA PÚBLICA Y DEL DÍA") == []
    assert placsp.matched_terms("Plataforma de Inteligencia Artificial generativa") == ["inteligencia artificial generativa"]
    assert placsp.matched_terms("la ia del proyecto") == []          # lower-case "ia" is not matched
    assert placsp.matched_terms("Expediente 2026-PLN-1-PAS") == []      # PLN removed (file codes)


def test_placsp_entry_winners_keep_only_legal_persons():
    with open(os.path.join(FIX, "placsp_small.atom"), "rb") as f:
        entries = list(placsp.scan_atom(f.read()))
    ai = [e for e in entries if e["matched_terms"]]
    assert len(entries) == 2 and len(ai) == 1
    e = ai[0]
    assert e["it_services_cpv_flag"] and e["status_code"] == "ADJ" and e["budget_amt"] == "100000"
    assert e["contracting_party_name"] == "Ayuntamiento de Ejemplo"
    company, person = e["winners"]
    assert company["entity_type_code"] == "company" and company["nif_code"] == "B12345678"
    assert company["winner_name"] == "EJEMPLO DATOS SL" and company["awarded_amt"] == "90000"
    assert person["entity_type_code"] == "natural_person" and person["nif_code"] is None and person["winner_name"] is None
    assert not entries[1]["matched_terms"] and entries[1]["it_services_cpv_flag"]   # CPV 72 alone is not enough
    assert placsp.entity_type("G12345678")[0] == "association_foundation"
    assert placsp.entity_type("E12345678")[0] == "other_entity"


# ---------- Step 4 loads: PLACSP monthly and BDNS (approved 30 and 31/12/2026) ----------
import placsp_monthly  # noqa: E402
import bdns  # noqa: E402

placsp_monthly.placsp = placsp


def test_placsp_months_to_process_skips_done_months_and_current_month():
    done = {"202601": placsp.RULE_VERSION, "202602": "old-rule"}
    todo = placsp_monthly.months_to_process("2026-01", dt.date(2026, 4, 15), done)
    assert todo == ["202602", "202603"]          # January done; February with an old rule; April still open
    assert placsp_monthly.months_to_process("2026-11", dt.date(2027, 1, 2), {}) == ["202611", "202612"]


def test_bdns_rows_dissociate_natural_persons_and_keep_companies():
    company = bdns.to_row({"id": 1, "beneficiario": "B75702589 SANTANA VALLEY CONSULTING, S.L.", "importe": 50000,
                           "convocatoria": "Subvenciones a empresas para implantar soluciones de inteligencia artificial",
                           "nivel1": "AUTONOMICA", "nivel2": "EXTREMADURA"}, placsp)
    assert company["entity_type_code"] == "company" and company["nif_code"] == "B75702589"
    assert company["beneficiary_name"] == "SANTANA VALLEY CONSULTING, S.L." and company["matched_terms"] == ["inteligencia artificial"]
    person = bdns.to_row({"id": 2, "beneficiario": "***2117** HECTOR EJEMPLO .", "importe": 34000,
                          "convocatoria": "Ayudas para proyectos de IA"}, placsp)
    assert person["entity_type_code"] == "natural_person" and person["nif_code"] is None and person["beneficiary_name"] is None
    assert person["matched_terms"] == ["IA"]


# ---------- C7 and C8 correspondence tables (approved 31/12/2026) ----------
def test_placsp_nuts_table_covers_every_region_and_the_non_regional_groups():
    rows = _ref("placsp_nuts_to_ine_ccaa.csv")
    regions = {r["territory_code"] for r in rows if r["territory_group_code"] == "region"}
    assert regions == {f"{i:02d}" for i in range(1, 20)}
    by = {r["nuts_prefix_code"]: r for r in rows}
    assert by["ES3"]["territory_code"] == "13" and by["ES30"]["territory_code"] == "13"
    assert by["ES"]["territory_group_code"] == "national_scope" and by["ES"]["territory_code"] == ""
    assert by["ESZZ"]["territory_group_code"] == by["(empty)"]["territory_group_code"] == "no_territory"
    assert all(r["source_classification_code"] == "NUTS_2024" and r["target_classification_code"] == "INE_CCAA" for r in rows)


def test_bdns_administration_table_levels_and_central_government():
    rows = _ref("bdns_administration_to_ine_ccaa.csv")
    assert len({(r["administration_level_code"], r["administration_name"]) for r in rows}) == len(rows) == 26
    by = {(r["administration_level_code"], r["administration_name"]): r for r in rows}
    assert by[("ESTADO", "*")]["territory_group_code"] == "central_government" and by[("ESTADO", "*")]["territory_code"] == ""
    assert by[("LOCAL", "CABILDO INSULAR DE GRAN CANARIA")]["territory_code"] == "05"
    assert by[("OTROS", "UNIVERSIDAD DE OVIEDO")]["territory_code"] == "03"
    regions = [r for r in rows if r["territory_group_code"] == "region"]
    assert all(r["territory_code"] in {f"{i:02d}" for i in range(1, 20)} for r in regions)
