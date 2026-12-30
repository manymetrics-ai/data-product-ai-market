"""Parsers of the AI Market sources: from the file as downloaded to one dict per published value.

They run in the ingest task (plain Python), which writes rows.jsonl next to the raw file. The Bronze pipeline then
reads rows.jsonl with Spark, so it never has to call collect() (the warning seen in the employability pipeline).
Dimensions are always taken from codes and ids in the metadata, never from labels (decision 30/12/2026, note 4.7).
"""
import csv
import io
import json
import re

# ---------- Eurostat JSON-stat 2.0 ----------

def parse_eurostat_jsonstat(text, source_name):
    """One row per cell that has a value or a status flag. Missing value with flag "u" = low reliability."""
    doc = json.loads(text)
    ids, sizes = doc["id"], doc["size"]
    cats = []
    for dim in ids:
        index = doc["dimension"][dim]["category"]["index"]
        labels = doc["dimension"][dim]["category"].get("label", {})
        ordered = sorted(index, key=index.get)
        cats.append([(code, labels.get(code, code)) for code in ordered])
    strides = [1] * len(sizes)
    for i in range(len(sizes) - 2, -1, -1):
        strides[i] = strides[i + 1] * sizes[i + 1]
    values = doc.get("value", {})
    status = doc.get("status", {})
    if isinstance(values, list):
        values = {str(i): v for i, v in enumerate(values) if v is not None}
    if isinstance(status, list):
        status = {str(i): s for i, s in enumerate(status) if s}
    rows = []
    for flat in sorted(set(values) | set(status), key=int):
        n, pos = int(flat), {}
        for dim, stride, cat in zip(ids, strides, cats):
            pos[dim] = cat[(n // stride) % len(cat)]
        st = status.get(flat)
        rows.append({
            "source_name": source_name,
            "freq_code": pos["freq"][0],
            "size_emp_code": pos["size_emp"][0],
            "size_emp_name": pos["size_emp"][1],
            "nace_r2_code": pos["nace_r2"][0],
            "nace_r2_name": pos["nace_r2"][1],
            "indic_is_code": pos["indic_is"][0],
            "indic_is_name": pos["indic_is"][1],
            "unit_code": pos["unit"][0],
            "geo_code": pos["geo"][0],
            "time_code": pos["time"][0],
            "value_pct": values.get(flat),
            "status_code": st,
            "low_reliability_flag": st == "u",
        })
    return rows


# ---------- INE Tempus, DIRCE table 39372 ----------

TERRITORY_VARS = {349, 70}     # 349 national total, 70 autonomous communities and cities
BAND_VAR = 336                 # employee band (estrato de asalariados)
LEGAL_FORM_VAR = 337           # legal form (only "Total" in this table)
CNAE_VARS = {393, 338}         # 393 total CNAE, 338 CNAE groups with INE alphabetic codes
DATA_TYPE_VAR = 3


def parse_ine_dirce(text, source_name):
    rows = []
    for series in json.loads(text):
        meta = {}
        for m in series.get("MetaData", []):
            meta[m["FK_Variable"]] = m
        terr = next((meta[v] for v in TERRITORY_VARS if v in meta), None)
        cnae = next((meta[v] for v in CNAE_VARS if v in meta), None)
        band = meta.get(BAND_VAR)
        legal = meta.get(LEGAL_FORM_VAR)
        for d in series.get("Data", []):
            rows.append({
                "source_name": source_name,
                "series_code": series.get("COD"),
                "territory_level_code": "national" if terr and terr["FK_Variable"] == 349 else "region",
                "territory_code": terr["Codigo"] if terr else None,
                "territory_name": terr["Nombre"] if terr else None,
                "employee_band_id": str(band["Id"]) if band else None,
                "employee_band_name": band["Nombre"] if band else None,
                "legal_form_id": str(legal["Id"]) if legal else None,
                "cnae_ine_code": cnae["Codigo"] if cnae else None,
                "cnae_name": cnae["Nombre"] if cnae else None,
                "year_code": str(d.get("Anyo")) if d.get("Anyo") is not None else None,
                # INE sends counts as decimals (3310824.0); written as integers so Spark reads them as long
                "companies_cnt": int(d["Valor"]) if d.get("Valor") is not None else None,
                "secret_flag": bool(d.get("Secreto")),
            })
    return rows


# ---------- INE PC-Axis CSV (ETICCE by region, table 82404) ----------

INDICATOR_CODE = re.compile(r"^([A-Z]\.[0-9]+(?:\.[A-Z0-9]+)*)\s")


def _number(text):
    text = (text or "").strip()
    if text in ("", ".", "..", "-"):
        return None
    try:
        return float(text.replace(".", "").replace(",", ".")) if "," in text else float(text)
    except ValueError:
        return None


def parse_ine_px_csv(text, source_name, reference_period=None):
    text = text.lstrip("\ufeff")
    reader = csv.reader(io.StringIO(text), delimiter=";")
    header = next(reader)
    rows = []
    for rec in reader:
        if len(rec) < 4:
            continue
        territory, indicator, activity, value = (c.strip() for c in rec[:4])
        m = INDICATOR_CODE.match(indicator)
        rows.append({
            "source_name": source_name,
            "territory_name": territory,
            "indicator_code": m.group(1) if m else None,
            "indicator_name": indicator,
            "activity_group_name": activity,
            "reference_period_code": reference_period,
            "value_text": value,
            "value_pct": _number(value),
        })
    return rows, header


def _activity_level(label):
    """Level of an activity group row of the ICT survey tables: rows are nested and must never be added across levels."""
    if label.lower().startswith("total empresas"):
        return "total"
    if re.match(r"^4\.\s", label):
        return "cross_cutting"          # ICT sector: overlaps the other groups
    if re.match(r"^[0-9]+\.[0-9]+\.\s", label):
        return "subgroup"
    if re.match(r"^[0-9]+\.\s", label):
        return "sector"
    return None


def parse_ine_px_csv_size(text, source_name, reference_period=None):
    """National ICT survey table by activity group and size band (table 82382). Footer rows are skipped."""
    text = text.lstrip("\ufeff")
    reader = csv.reader(io.StringIO(text), delimiter=";")
    next(reader)
    rows = []
    for rec in reader:
        if len(rec) < 4 or not rec[1].strip():
            continue
        activity, indicator, size, value = (c.strip() for c in rec[:4])
        m = INDICATOR_CODE.match(indicator)
        rows.append({
            "source_name": source_name,
            "activity_group_name": activity,
            "activity_level_code": _activity_level(activity),
            "indicator_code": m.group(1) if m else None,
            "indicator_name": indicator,
            "size_name": size,
            "reference_period_code": reference_period,
            "value_text": value,
            "value_pct": _number(value),
        })
    return rows


PARSERS = {"eurostat_jsonstat", "ine_tempus_dirce", "ine_px_csv", "ine_px_csv_size"}


def parse(parser, text, source_name, reference_period=None):
    if parser == "eurostat_jsonstat":
        return parse_eurostat_jsonstat(text, source_name)
    if parser == "ine_tempus_dirce":
        return parse_ine_dirce(text, source_name)
    if parser == "ine_px_csv":
        return parse_ine_px_csv(text, source_name, reference_period)[0]
    if parser == "ine_px_csv_size":
        return parse_ine_px_csv_size(text, source_name, reference_period)
    raise ValueError(f"unknown parser {parser}")
