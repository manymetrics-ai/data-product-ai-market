"""Lakeflow declarative pipeline of AI Market: landing Volume -> quality gate -> Bronze or quarantine.

For each source it reads rows.jsonl of the latest run (folders are named by run date), joins the run's
manifest.json and checks the rules of the source contract (contracts/*.odcs.yaml):
  - every rule passes  -> bronze_* table
  - any rule fails     -> quarantine_* table, with the failed rules in failed_rules_name
Everything is read with Spark (no collect()). The same rules are declared as expectations (warn), so their
pass rates appear in the pipeline event log.
"""
import os

import dlt
import yaml
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, LongType, StringType, StructField,
                               StructType)

LANDING = spark.conf.get("landing_path")  # noqa: F821 (spark is provided by the pipeline)
CONTRACTS = spark.conf.get("contracts_dir")  # noqa: F821
RULE_ENGINE = "databricks-lakeflow-expectations"


def _rules(contract_file):
    with open(os.path.join(CONTRACTS, contract_file), encoding="utf-8") as f:
        contract = yaml.safe_load(f)
    return {q["name"]: q["implementation"]
            for obj in contract.get("schema", []) for q in obj.get("quality", []) or []
            if q.get("engine") == RULE_ENGINE}


EUROSTAT_RULES = _rules("eurostat_ai.odcs.yaml")
DIRCE_RULES = _rules("ine_dirce.odcs.yaml")
ETICCE_RULES = _rules("ine_eticce_ccaa.odcs.yaml")
ETICCE_SIZE_RULES = _rules("ine_eticce_size.odcs.yaml")
PLACSP_RULES = _rules("placsp.odcs.yaml")
BDNS_RULES = _rules("bdns.odcs.yaml")

S = StringType()
EUROSTAT_SCHEMA = StructType([StructField(c, S) for c in (
    "source_name", "freq_code", "size_emp_code", "size_emp_name", "nace_r2_code", "nace_r2_name",
    "indic_is_code", "indic_is_name", "unit_code", "geo_code", "time_code")]
    + [StructField("value_pct", DoubleType()), StructField("status_code", S),
       StructField("low_reliability_flag", BooleanType())])
DIRCE_SCHEMA = StructType([StructField(c, S) for c in (
    "source_name", "series_code", "territory_level_code", "territory_code", "territory_name",
    "employee_band_id", "employee_band_name", "legal_form_id", "cnae_ine_code", "cnae_name", "year_code")]
    + [StructField("companies_cnt", LongType()), StructField("secret_flag", BooleanType())])
ETICCE_SCHEMA = StructType([StructField(c, S) for c in (
    "source_name", "territory_name", "indicator_code", "indicator_name", "activity_group_name",
    "reference_period_code", "value_text")] + [StructField("value_pct", DoubleType())])
ETICCE_SIZE_SCHEMA = StructType([StructField(c, S) for c in (
    "source_name", "activity_group_name", "activity_level_code", "indicator_code", "indicator_name", "size_name",
    "reference_period_code", "value_text")] + [StructField("value_pct", DoubleType())])
WINNER = StructType([StructField(c, S) for c in (
    "entity_type_code", "nif_code", "winner_name", "awarded_amt", "result_code", "lot_code")])
PLACSP_SCHEMA = StructType([StructField(c, S) for c in (
    "entry_id", "updated_at", "month_code", "title_name", "summary_text", "status_code", "folder_code",
    "contracting_party_name", "nuts_code", "budget_amt", "rule_version")]
    + [StructField("cpv_codes", ArrayType(S)), StructField("it_services_cpv_flag", BooleanType()),
       StructField("lots_cnt", LongType()), StructField("matched_terms", ArrayType(S)),
       StructField("winners", ArrayType(WINNER))])
BDNS_SCHEMA = StructType([StructField(c, S) for c in (
    "source_name", "grant_id", "grant_code", "grant_date", "entity_type_code", "nif_code", "beneficiary_name",
    "instrument_name", "call_id", "call_code", "call_title_name", "administration_level_code", "administration_name",
    "granting_body_name", "published_date", "rule_version")]
    + [StructField("amount_amt", DoubleType()), StructField("aid_equivalent_amt", DoubleType()),
       StructField("matched_terms", ArrayType(S))])
PLACSP_MANIFEST_SCHEMA = StructType([StructField(c, S) for c in ("url", "licence", "citation", "extracted_at", "sha256")]
                                    + [StructField("ai_rows", LongType()), StructField("ok", BooleanType())])
MANIFEST_SCHEMA = StructType([StructField(c, S) for c in (
    "source_name", "publisher", "url", "licence", "citation", "extracted_at", "sha256")]
    + [StructField("http_status", LongType()), StructField("bytes", LongType()),
       StructField("rows_cnt", LongType()), StructField("ok", BooleanType())])


def _manifests(source):
    return (spark.read.schema(MANIFEST_SCHEMA).option("multiLine", True)  # noqa: F821
            .json(f"{LANDING}/{source}/*/manifest.json")
            .select(F.regexp_replace(F.col("_metadata.file_path"), "/manifest.json$", "").alias("run_dir"),
                    F.col("url").alias("source_url"), F.col("licence").alias("licence_name"),
                    F.col("citation").alias("citation_name"), F.to_timestamp("extracted_at").alias("extracted_at"),
                    F.col("ok").alias("manifest_ok_flag"), F.col("sha256").alias("content_sha256_code"),
                    F.col("rows_cnt").alias("manifest_rows_cnt")))


def _latest_rows(sources, schema):
    """rows.jsonl of the latest good run of each source, with its manifest."""
    frames = []
    for source in sources:
        rows = (spark.read.schema(schema).json(f"{LANDING}/{source}/*/rows.jsonl")  # noqa: F821
                .withColumn("source_file_name", F.col("_metadata.file_path"))
                .withColumn("run_dir", F.regexp_replace("source_file_name", "/rows.jsonl$", "")))
        rows = rows.join(_manifests(source), "run_dir", "left")
        latest = F.max(F.when(F.col("manifest_ok_flag"), F.col("run_dir"))).over(Window.partitionBy("source_name"))
        frames.append(rows.withColumn("_latest", latest).where(F.col("run_dir") == F.col("_latest"))
                      .drop("_latest", "run_dir"))
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out


def _with_failed_rules(df, rules):
    checks = [F.when(~F.coalesce(F.expr(cond), F.lit(False)), F.lit(name)) for name, cond in rules.items()]
    return df.withColumn("failed_rules_name", F.array_compact(F.array(*checks)))


def _gate(name, df, rules, product_comment):
    """Declares stg_<name> (view), bronze_<name> and quarantine_<name>."""
    @dlt.view(name=f"stg_{name}", comment=f"{product_comment}, before the quality gate")
    @dlt.expect_all(rules)
    def _stg():
        return _with_failed_rules(df(), rules)

    @dlt.table(name=f"bronze_{name}", comment=f"{product_comment} that pass every rule of the quality gate",
               table_properties={"product": "ai_market", "layer": "bronze"})
    def _bronze():
        return dlt.read(f"stg_{name}").where(F.size("failed_rules_name") == 0).drop("failed_rules_name")

    @dlt.table(name=f"quarantine_{name}", comment=f"{product_comment} that fail at least one rule",
               table_properties={"product": "ai_market", "layer": "quarantine"})
    def _quarantine():
        return dlt.read(f"stg_{name}").where(F.size("failed_rules_name") > 0)


_gate("eurostat_ai_values",
      lambda: _latest_rows(["eurostat_isoc_eb_ai", "eurostat_isoc_eb_ain2"], EUROSTAT_SCHEMA),
      EUROSTAT_RULES, "Eurostat AI use by size band and by sector (isoc_eb_ai, isoc_eb_ain2)")
_gate("ine_dirce_companies",
      lambda: _latest_rows(["ine_dirce_39372"], DIRCE_SCHEMA),
      DIRCE_RULES, "INE DIRCE companies by region, employee band and CNAE group (table 39372)")
_gate("ine_eticce_ccaa_values",
      lambda: _latest_rows(["ine_eticce_ccaa_82404"], ETICCE_SCHEMA),
      ETICCE_RULES, "INE ICT survey by region (table 82404), firms with 10 or more employees")


_gate("ine_eticce_size_values",
      lambda: _latest_rows(["ine_eticce_size_82382"], ETICCE_SIZE_SCHEMA),
      ETICCE_SIZE_RULES, "INE ICT survey by activity group and size band (table 82382), national")


def _placsp_rows():
    """Every month file of PLACSP (each month is different data, so all of them are read), with its manifest."""
    rows = (spark.read.schema(PLACSP_SCHEMA).json(f"{LANDING}/placsp_ai/*/rows.jsonl")  # noqa: F821
            .withColumn("source_name", F.lit("placsp_ai"))
            .withColumn("source_file_name", F.col("_metadata.file_path"))
            .withColumn("run_dir", F.regexp_replace("source_file_name", "/rows.jsonl$", "")))
    man = (spark.read.schema(PLACSP_MANIFEST_SCHEMA).option("multiLine", True)  # noqa: F821
           .json(f"{LANDING}/placsp_ai/*/manifest.json")
           .select(F.regexp_replace(F.col("_metadata.file_path"), "/manifest.json$", "").alias("run_dir"),
                   F.col("url").alias("source_url"), F.col("licence").alias("licence_name"),
                   F.col("citation").alias("citation_name"), F.to_timestamp("extracted_at").alias("extracted_at"),
                   F.col("ok").alias("manifest_ok_flag"), F.col("sha256").alias("content_sha256_code"),
                   F.col("ai_rows").alias("manifest_rows_cnt")))
    return rows.join(man, "run_dir", "left").drop("run_dir")


_gate("placsp_ai_tenders", _placsp_rows, PLACSP_RULES,
      "PLACSP public tenders whose title matches the AI keyword rule, one row per tender version and month")
_gate("bdns_ai_grants", lambda: _latest_rows(["bdns_ai_grants"], BDNS_SCHEMA), BDNS_RULES,
      "BDNS grants whose call title matches the AI keyword rule; natural persons dissociated")


# ---------- Control: the employee bands of each region and CNAE group add up to its total ----------
TOTAL_BAND_ID = "15723"  # "Total" in variable 336, read from the INE metadata on 2026-12-30


@dlt.table(name="quarantine_ine_dirce_band_sum",
           comment="Control (decision 30/12/2026): region and CNAE group where the employee bands do not add up "
                   "to the total. Empty when the control passes.",
           table_properties={"product": "ai_market", "layer": "quarantine"})
@dlt.expect("bands_add_up_to_total", "band_sum_cnt = total_cnt")
def quarantine_ine_dirce_band_sum():
    b = dlt.read("bronze_ine_dirce_companies").where(~F.col("secret_flag"))
    keys = ["territory_code", "cnae_ine_code", "year_code"]
    total = b.where(F.col("employee_band_id") == TOTAL_BAND_ID).groupBy(keys).agg(F.sum("companies_cnt").alias("total_cnt"))
    bands = b.where(F.col("employee_band_id") != TOTAL_BAND_ID).groupBy(keys).agg(F.sum("companies_cnt").alias("band_sum_cnt"))
    return total.join(bands, keys, "full").where(~F.coalesce(F.col("band_sum_cnt") == F.col("total_cnt"), F.lit(False)))
