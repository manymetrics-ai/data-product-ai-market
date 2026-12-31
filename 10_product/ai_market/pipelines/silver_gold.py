"""Silver and Gold of AI Market (crossings C1 to C4 and C9 approved on 30/12/2026; C7 and C8 on 31/12/2026).

Silver: Bronze rows with the approved correspondence tables (reference/) and their controls.
Gold: the crossings. Every estimate says what it assumes; INE and Eurostat figures are never combined in one figure.
"""
import csv
import os

import dlt
from pyspark.sql import Window
from pyspark.sql import functions as F

REFERENCE = spark.conf.get("reference_dir")  # noqa: F821
# ipf.py is plain Python (tested in the CI). It is loaded into this module so that applyInPandas ships the
# function by value to the workers, which do not see the pipeline folder on their import path.
exec(compile(open(os.path.join(spark.conf.get("source_dir"), "ipf.py"), encoding="utf-8").read(), "ipf.py", "exec"))  # noqa: F821,S102
LAST_NACE_R2_YEAR = "2025"       # Eurostat years after this are NACE Rev. 2.1: quarantine until mapped
NON_SIGNIFICANT_MIN_CNT = 100    # own quality rule, not an official Eurostat threshold (decision 30/12/2026)
AI_ANY = "E_AI_TANY"             # enterprises using at least one AI technology
SIZES = ["10-49", "50-249", "GE250"]


def _ref(name):
    with open(os.path.join(REFERENCE, name), encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    return spark.createDataFrame(rows)  # noqa: F821 (small table read with Python, no collect needed)


def norm(col):
    """Label used for comparisons: lower case, no accents, single spaces."""
    c = F.lower(F.trim(F.regexp_replace(F.col(col), r"\s+", " ")))
    return F.translate(c, "áéíóúàèìòùäëïöüâêîôûñç", "aeiouaeiouaeiouaeiounc")


# ---------------- Silver ----------------

@dlt.view(comment="DIRCE rows at division level (and group 95.1) with the correspondence tables and the label check")
@dlt.expect("labels_and_codes_match_reference", "quarantine_reason_name IS NULL")
def stg_silver_ine_dirce():
    b = (dlt.read("bronze_ine_dirce_companies")
         .where(F.col("cnae_ine_code").rlike("^..X$") | (F.col("cnae_ine_code") == "JFB")))
    cnae = _ref("cnae_ine_to_nace_eurostat.csv").withColumnRenamed("cnae_name", "ref_cnae_name") \
        .withColumn("in_ai_survey_scope_flag", F.col("in_ai_survey_scope_flag") == "true")
    band = _ref("employee_band_to_size_emp.csv").select("employee_band_id", "size_emp_code")
    out = b.join(cnae, "cnae_ine_code", "left").join(band, "employee_band_id", "left")
    reason = (F.when(F.col("ref_cnae_name").isNull(), F.lit("cnae_code_not_in_reference"))
              .when(norm("cnae_name") != norm("ref_cnae_name"), F.lit("cnae_label_changed"))
              .when(F.col("size_emp_code").isNull(), F.lit("band_not_in_reference")))
    return out.withColumn("quarantine_reason_name", reason)


@dlt.table(comment="DIRCE companies by territory, CNAE 2009 division, Eurostat aggregate and size band (Total band excluded)",
           table_properties={"product": "ai_market", "layer": "silver"})
def silver_ine_dirce_companies():
    return (dlt.read("stg_silver_ine_dirce").where(F.col("quarantine_reason_name").isNull())
            .where(F.col("size_emp_code") != "")
            .select("year_code", "territory_level_code", "territory_code", "territory_name", "cnae_ine_code",
                    "cnae_2009_code", "cnae_name", "nace_eurostat_code", "in_ai_survey_scope_flag",
                    "employee_band_id", "employee_band_name", "size_emp_code", "companies_cnt", "secret_flag",
                    "source_classification_code", "target_classification_code", "source_url", "citation_name",
                    "licence_name", "extracted_at"))


@dlt.table(comment="DIRCE rows whose CNAE code or label no longer matches the correspondence table",
           table_properties={"product": "ai_market", "layer": "quarantine"})
def quarantine_silver_ine_dirce():
    return dlt.read("stg_silver_ine_dirce").where(F.col("quarantine_reason_name").isNotNull())


@dlt.view(comment="Eurostat percentages with the classification version")
def stg_silver_eurostat():
    return (dlt.read("bronze_eurostat_ai_values").where(F.col("unit_code") == "PC_ENT")
            .withColumn("classification_code", F.lit("NACE_R2"))
            .withColumn("quarantine_reason_name",
                        F.when(F.col("time_code") > LAST_NACE_R2_YEAR, F.lit("nace_rev_2_1_correspondence_pending"))))


@dlt.table(comment="Eurostat AI use by size band and sector, NACE Rev. 2 years only",
           table_properties={"product": "ai_market", "layer": "silver"})
def silver_eurostat_ai_rates():
    return dlt.read("stg_silver_eurostat").where(F.col("quarantine_reason_name").isNull()) \
        .drop("quarantine_reason_name")


@dlt.table(comment="Eurostat rows held back: years in NACE Rev. 2.1 without an official correspondence yet",
           table_properties={"product": "ai_market", "layer": "quarantine"})
def quarantine_silver_eurostat_ai_rates():
    return dlt.read("stg_silver_eurostat").where(F.col("quarantine_reason_name").isNotNull())


@dlt.view(comment="INE ICT survey by region with the INE region code")
def stg_silver_eticce():
    ter = _ref("eticce_territory_to_ine.csv").select(norm("territory_name").alias("ter_key"), "territory_code")
    b = dlt.read("bronze_ine_eticce_ccaa_values").withColumn("ter_key", norm("territory_name"))
    return (b.join(ter, "ter_key", "left").drop("ter_key")
            .withColumn("classification_code", F.lit("CNAE_2025"))
            .withColumn("quarantine_reason_name",
                        F.when(F.col("territory_code").isNull(), F.lit("territory_not_in_reference"))))


@dlt.table(comment="INE ICT survey indicators by region and activity group (CNAE-25, firms with 10 or more employees)",
           table_properties={"product": "ai_market", "layer": "silver"})
def silver_ine_eticce_ccaa_rates():
    return dlt.read("stg_silver_eticce").where(F.col("quarantine_reason_name").isNull()) \
        .drop("quarantine_reason_name")


@dlt.table(comment="INE ICT survey rows whose region label is not in the correspondence table",
           table_properties={"product": "ai_market", "layer": "quarantine"})
def quarantine_silver_ine_eticce_ccaa_rates():
    return dlt.read("stg_silver_eticce").where(F.col("quarantine_reason_name").isNotNull())


# ---------------- Gold ----------------

def _in_scope_companies():
    """DIRCE companies inside the Eurostat ICT survey scope, size bands of 10 or more."""
    return (dlt.read("silver_ine_dirce_companies")
            .where(F.col("in_ai_survey_scope_flag") & F.col("size_emp_code").isin(SIZES)))


def _es_eu(df, keys):
    es = df.where(F.col("geo_code") == "ES").select(*keys, "time_code", F.col("value_pct").alias("es_ai_use_pct"),
                                                   F.col("low_reliability_flag").alias("es_low_reliability_flag"))
    eu = df.where(F.col("geo_code") == "EU27_2020").select(*keys, "time_code",
                                                           F.col("value_pct").alias("eu27_ai_use_pct"))
    return es.join(eu, keys + ["time_code"], "full")


@dlt.table(name="fct_ai_companies_by_size",
           comment="C1: companies using AI in Spain by size band (estimate). DIRCE companies on 1 January of the "
                   "year inside the survey scope x Eurostat share of the same year. Assumes the same share for "
                   "every company of the band; DIRCE counts employees, Eurostat persons employed. The GE10 row is the "
                   "sum of the bands (tables always add up): es_ai_use_pct keeps the published Eurostat %, and "
                   "es_ai_use_implied_pct the % that results with the DIRCE size structure (decision 30/12/2026).",
           table_properties={"product": "ai_market", "layer": "gold"})
def fct_ai_companies_by_size():
    comp = (_in_scope_companies().where(F.col("territory_code") == "00")
            .groupBy("year_code", "size_emp_code").agg(F.sum("companies_cnt").alias("companies_in_scope_cnt")))
    rates = _es_eu(dlt.read("silver_eurostat_ai_rates").where(
        (F.col("source_name") == "eurostat_isoc_eb_ai") & (F.col("indic_is_code") == AI_ANY)
        & (F.col("nace_r2_code") == "C10-S951_X_K")), ["size_emp_code"]).withColumnRenamed("time_code", "year_code")
    bands = (comp.join(rates, ["year_code", "size_emp_code"])
             .withColumn("ai_companies_estimate_cnt",
                         F.round(F.col("companies_in_scope_cnt") * F.col("es_ai_use_pct") / 100).cast("long"))
             .withColumn("row_type_code", F.lit("band")))
    total = (bands.groupBy("year_code")
             .agg(F.sum("companies_in_scope_cnt").alias("companies_in_scope_cnt"),
                  F.sum("ai_companies_estimate_cnt").alias("ai_companies_estimate_cnt"))
             .withColumn("size_emp_code", F.lit("GE10"))
             .join(rates, ["year_code", "size_emp_code"], "left")
             .withColumn("row_type_code", F.lit("total")))
    return (bands.unionByName(total)
            .withColumn("es_ai_use_implied_pct",
                        F.round(F.col("ai_companies_estimate_cnt") / F.col("companies_in_scope_cnt") * 100, 2))
            .withColumn("estimate_flag", F.lit(True))
            .withColumn("source_citation_name", F.lit("Fuente: INE (DIRCE) y Eurostat (isoc_eb_ai); estimación de manymetrics.ai")))


@dlt.table(name="fct_ai_companies_by_sector",
           comment="C2: companies of 10 or more employees using AI in Spain by Eurostat sector aggregate (estimate). "
                   "Cells flagged low reliability by Eurostat or with fewer than 100 companies get no estimate.",
           table_properties={"product": "ai_market", "layer": "gold"})
def fct_ai_companies_by_sector():
    comp = (_in_scope_companies().where(F.col("territory_code") == "00")
            .groupBy("year_code", "nace_eurostat_code").agg(F.sum("companies_cnt").alias("companies_in_scope_cnt")))
    r = dlt.read("silver_eurostat_ai_rates").where(
        (F.col("source_name") == "eurostat_isoc_eb_ain2") & (F.col("indic_is_code") == AI_ANY))
    names = (r.groupBy("nace_r2_code").agg(F.max("nace_r2_name").alias("nace_eurostat_name"))
             .withColumnRenamed("nace_r2_code", "nace_eurostat_code"))
    rates = (_es_eu(r, ["nace_r2_code"]).withColumnRenamed("nace_r2_code", "nace_eurostat_code")
             .withColumnRenamed("time_code", "year_code"))
    out = (comp.join(rates, ["year_code", "nace_eurostat_code"], "left")
           .join(names, "nace_eurostat_code", "left")
           .withColumn("non_significant_flag", F.col("companies_in_scope_cnt") < NON_SIGNIFICANT_MIN_CNT)
           .withColumn("low_reliability_flag", F.coalesce(F.col("es_low_reliability_flag"), F.lit(False))))
    usable = ~F.col("non_significant_flag") & ~F.col("low_reliability_flag") & F.col("es_ai_use_pct").isNotNull()
    return (out.drop("es_low_reliability_flag")
            .withColumn("ai_companies_estimate_cnt",
                        F.when(usable, F.round(F.col("companies_in_scope_cnt") * F.col("es_ai_use_pct") / 100)).cast("long"))
            .withColumn("estimate_flag", F.lit(True))
            .withColumn("source_citation_name", F.lit("Fuente: INE (DIRCE) y Eurostat (isoc_eb_ain2); estimación de manymetrics.ai")))


@dlt.table(name="fct_ai_companies_by_region",
           comment="C3: companies of 10 or more employees using AI by region (estimate). DIRCE companies inside the "
                   "survey scope x INE ICT survey share of the region (first quarter of 2026, CNAE-25). DIRCE counts "
                   "companies on 1 January 2025; the period difference is declared. INE figures only. The national "
                   "row (00) is the sum of the regions; ai_use_pct keeps the published INE % and ai_use_implied_pct "
                   "the % that results from the regions (decision 30/12/2026). INE % are over companies with "
                   "Internet access (about 2 % fewer than in the DIRCE): declared assumption.",
           table_properties={"product": "ai_market", "layer": "gold"})
def fct_ai_companies_by_region():
    comp = (_in_scope_companies().groupBy("year_code", "territory_code")
            .agg(F.sum("companies_cnt").alias("companies_in_scope_cnt")))
    rate = (dlt.read("silver_ine_eticce_ccaa_rates")
            .where((F.col("indicator_code") == "D.1") & (F.col("activity_group_name") == "Total Empresas"))
            .select("territory_code", "territory_name", "reference_period_code", F.col("value_pct").alias("ai_use_pct")))
    regions = (comp.where(F.col("territory_code") != "00").join(rate, "territory_code")
               .withColumn("ai_companies_estimate_cnt",
                           F.round(F.col("companies_in_scope_cnt") * F.col("ai_use_pct") / 100).cast("long"))
               .withColumn("row_type_code", F.lit("region")))
    national = (regions.groupBy("year_code")
                .agg(F.sum("companies_in_scope_cnt").alias("companies_in_scope_cnt"),
                     F.sum("ai_companies_estimate_cnt").alias("ai_companies_estimate_cnt"))
                .withColumn("territory_code", F.lit("00"))
                .join(rate, "territory_code", "left")
                .withColumn("row_type_code", F.lit("total")))
    return (regions.unionByName(national)
            .withColumnRenamed("year_code", "companies_year_code")
            .withColumn("ai_use_implied_pct",
                        F.round(F.col("ai_companies_estimate_cnt") / F.col("companies_in_scope_cnt") * 100, 2))
            .withColumn("estimate_flag", F.lit(True))
            .withColumn("source_citation_name", F.lit("Fuente: INE (DIRCE y encuesta TIC); estimación de manymetrics.ai")))


@dlt.table(name="fct_ai_use_spain_vs_eu27",
           comment="C9: share of enterprises using AI, Spain against the EU27 average, by size band and by sector, "
                   "every published year. Eurostat published figures only (never the % implied by the DIRCE structure "
                   "in C1); the gap is in percentage points.",
           table_properties={"product": "ai_market", "layer": "gold"})
def fct_ai_use_spain_vs_eu27():
    r = dlt.read("silver_eurostat_ai_rates").where(F.col("indic_is_code") == AI_ANY)
    by_size = _es_eu(r.where((F.col("source_name") == "eurostat_isoc_eb_ai") & (F.col("nace_r2_code") == "C10-S951_X_K"))
                     .withColumnRenamed("size_emp_code", "breakdown_code"), ["breakdown_code"]) \
        .withColumn("breakdown_type_code", F.lit("size"))
    by_sector = _es_eu(r.where(F.col("source_name") == "eurostat_isoc_eb_ain2")
                       .withColumnRenamed("nace_r2_code", "breakdown_code"), ["breakdown_code"]) \
        .withColumn("breakdown_type_code", F.lit("sector"))
    return (by_size.unionByName(by_sector)
            .withColumnRenamed("time_code", "year_code")
            .withColumn("low_reliability_flag", F.coalesce(F.col("es_low_reliability_flag"), F.lit(False)))
            .drop("es_low_reliability_flag")
            .withColumn("gap_eu27_pct", F.round(F.col("es_ai_use_pct") - F.col("eu27_ai_use_pct"), 2))
            .withColumn("source_citation_name", F.lit("Source: Eurostat (isoc_eb_ai, isoc_eb_ain2)")))


# ---------------- C4 (INE figures only, approved 30/12/2026) ----------------

@dlt.view(comment="INE ICT survey by activity group and size band with the Eurostat size code")
def stg_silver_eticce_size():
    size = _ref("ine_size_to_size_emp.csv").select(norm("size_name").alias("size_key"), "size_emp_code")
    b = dlt.read("bronze_ine_eticce_size_values").withColumn("size_key", norm("size_name"))
    return (b.join(size, "size_key", "left").drop("size_key")
            .withColumn("classification_code", F.lit("CNAE_2025"))
            .withColumn("quarantine_reason_name",
                        F.when(F.col("size_emp_code").isNull(), F.lit("size_not_in_reference"))))


@dlt.table(comment="INE ICT survey indicators by activity group and size band (national, CNAE-25). Activity rows are "
                   "nested: never add rows of different activity_level_code; the ICT sector overlaps the others.",
           table_properties={"product": "ai_market", "layer": "silver"})
def silver_ine_eticce_size_rates():
    return dlt.read("stg_silver_eticce_size").where(F.col("quarantine_reason_name").isNull()) \
        .drop("quarantine_reason_name")


@dlt.table(comment="INE ICT survey rows by size whose size label is not in the correspondence table",
           table_properties={"product": "ai_market", "layer": "quarantine"})
def quarantine_silver_ine_eticce_size_rates():
    return dlt.read("stg_silver_eticce_size").where(F.col("quarantine_reason_name").isNotNull())


C4_SCHEMA = ("territory_code string, size_emp_code string, companies_in_scope_cnt long, region_ai_use_pct double, "
             "size_ai_use_pct double, national_ai_use_pct double, start_ai_use_pct double, ai_use_pct double, "
             "ai_companies_estimate_cnt long, ipf_iterations_cnt long, ipf_converged_flag boolean")


def _rake(pdf):
    import pandas as pd
    n = {(r.territory_code, r.size_emp_code): float(r.companies_in_scope_cnt or 0) for r in pdf.itertuples()}
    start = {(r.territory_code, r.size_emp_code): n[(r.territory_code, r.size_emp_code)] * r.size_ai_use_pct
             * r.region_ai_use_pct / r.national_ai_use_pct / 100 for r in pdf.itertuples()}
    reg = pdf.groupby("territory_code").agg(cnt=("companies_in_scope_cnt", "sum"), pct=("region_ai_use_pct", "first"))
    siz = pdf.groupby("size_emp_code").agg(cnt=("companies_in_scope_cnt", "sum"), pct=("size_ai_use_pct", "first"))
    row_t = {i: r.cnt * r.pct / 100 for i, r in reg.iterrows()}
    col_t = {j: r.cnt * r.pct / 100 for j, r in siz.iterrows()}
    x, it, ok = capped_ipf(n, row_t, col_t, start)  # noqa: F821 (loaded from ipf.py above)
    out = pdf.copy()
    out["start_ai_use_pct"] = [min(100.0, start[(t, s)] / n[(t, s)] * 100) if n[(t, s)] else None
                               for t, s in zip(out.territory_code, out.size_emp_code)]
    out["ai_use_pct"] = [round(x[(t, s)] / n[(t, s)] * 100, 2) if n[(t, s)] else None
                         for t, s in zip(out.territory_code, out.size_emp_code)]
    out["ai_companies_estimate_cnt"] = [int(round(x[(t, s)])) for t, s in zip(out.territory_code, out.size_emp_code)]
    out["ipf_iterations_cnt"] = it
    out["ipf_converged_flag"] = ok
    return out[[c.split()[0] for c in C4_SCHEMA.split(", ")]].astype({"companies_in_scope_cnt": "int64"})


@dlt.table(name="fct_ai_companies_by_region_size",
           comment="C4: companies using AI by region and size band (estimate, INE figures only). Start: national % of "
                   "the size band x % of the region / national %. Then capped raking so that each region matches its "
                   "published % and each size band the national %, no cell above 100 %. INE percentages are over "
                   "companies with Internet access (about 2 % fewer than in the DIRCE): declared assumption.",
           table_properties={"product": "ai_market", "layer": "gold"})
def fct_ai_companies_by_region_size():
    comp = (_in_scope_companies().where(F.col("territory_code") != "00")
            .groupBy("territory_code", "size_emp_code").agg(F.sum("companies_cnt").alias("companies_in_scope_cnt")))
    ccaa = (dlt.read("silver_ine_eticce_ccaa_rates")
            .where((F.col("indicator_code") == "D.1") & (F.col("activity_group_name") == "Total Empresas")))
    region = ccaa.where(F.col("territory_code") != "00").select("territory_code", F.col("value_pct").alias("region_ai_use_pct"))
    national = ccaa.where(F.col("territory_code") == "00").select(F.col("value_pct").alias("national_ai_use_pct"))
    size = (dlt.read("silver_ine_eticce_size_rates")
            .where((F.col("indicator_code") == "D.1") & (F.col("activity_level_code") == "total")
                   & F.col("size_emp_code").isin(SIZES))
            .select("size_emp_code", F.col("value_pct").alias("size_ai_use_pct")))
    cells = comp.join(region, "territory_code").join(size, "size_emp_code").crossJoin(national)
    raked = cells.groupBy(F.lit(1).alias("_all")).applyInPandas(lambda pdf: _rake(pdf.drop(columns=["_all"], errors="ignore")), C4_SCHEMA)
    names = (dlt.read("silver_ine_eticce_ccaa_rates").select("territory_code", "territory_name", "reference_period_code")
             .distinct())
    return (raked.join(names, "territory_code", "left")
            # Own rule (Guidelines, 30/12/2026): cells with fewer than 100 companies are kept, so totals still add
            # up, but flagged and left out of rankings and crossings.
            .withColumn("non_significant_flag", F.col("companies_in_scope_cnt") < NON_SIGNIFICANT_MIN_CNT)
            .withColumn("estimate_flag", F.lit(True))
            .withColumn("source_citation_name", F.lit("Fuente: INE (DIRCE y encuesta TIC, tablas 82404 y 82382); estimación de manymetrics.ai")))


# ---------------- Step 4: PLACSP and BDNS (approved 30 and 31/12/2026) ----------------

@dlt.view(comment="PLACSP lots of the latest version of each file, with the region of the place of execution")
@dlt.expect("nuts_in_reference", "quarantine_reason_name IS NULL")
def stg_silver_placsp_ai_lots():
    b = dlt.read("bronze_placsp_ai_tenders")
    # The latest version of each file holds all its lots, so the whole file is taken from that version. Keeping the
    # latest row per lot instead mixed versions: an early version without lot results (lot "") stayed next to the
    # awarded lots of a later one, and 22 files were counted twice in C8 (found on 31/12/2026).
    latest = Window.partitionBy("folder_key_code").orderBy(
        F.col("updated_at").desc_nulls_last(), F.col("month_code").desc(), F.col("entry_id").desc())
    x = (b.withColumn("folder_key_code", F.coalesce(F.col("folder_code"), F.col("entry_id")))
         .withColumn("_rn", F.row_number().over(latest)).where(F.col("_rn") == 1)
         .withColumn("w", F.explode_outer("winners"))
         .withColumn("lot_code", F.coalesce(F.col("w.lot_code"), F.lit(""))))
    return (x
            .select("folder_key_code", "lot_code", "entry_id", "title_name", "status_code", "contracting_party_name",
                    "nuts_code", "cpv_codes", "it_services_cpv_flag",
                    F.col("budget_amt").cast("double").alias("budget_amt"), "lots_cnt",
                    F.col("w.entity_type_code").alias("entity_type_code"), F.col("w.nif_code").alias("nif_code"),
                    F.col("w.winner_name").alias("winner_name"),
                    F.col("w.awarded_amt").cast("double").alias("awarded_amt"),
                    F.col("w.result_code").alias("result_code"), "matched_terms", "rule_version", "month_code",
                    "updated_at", "source_url", "citation_name", "licence_name", "extracted_at")
            .withColumn("nuts_prefix_code", F.coalesce(
                F.when(F.col("nuts_code").rlike("^ES[0-9]{2}"), F.substring("nuts_code", 1, 4)),
                F.when(F.col("nuts_code").rlike("^ES([0-9]|ZZ)$"), F.col("nuts_code")),
                F.when(F.col("nuts_code").startswith("ESZZ"), F.lit("ESZZ")),
                F.when(F.coalesce(F.trim("nuts_code"), F.lit("")) == "", F.lit("(empty)")),
                F.col("nuts_code")))
            # A lot can carry the award (result 8) and the formalised contract (9) with the same winner and amount:
            # only the most advanced result counts (3 lots on 31/12/2026, about 1.3 M EUR counted twice).
            .withColumn("current_result_flag", F.col("result_code").isNull() | (
                F.col("result_code").cast("int") ==
                F.max(F.col("result_code").cast("int")).over(Window.partitionBy("folder_key_code", "lot_code"))))
            .join(_ref("placsp_nuts_to_ine_ccaa.csv").select("nuts_prefix_code", "territory_group_code",
                                                              "territory_code"), "nuts_prefix_code", "left")
            .withColumn("territory_code", F.when(F.col("territory_code") != "", F.col("territory_code")))
            .withColumn("quarantine_reason_name",
                        F.when(F.col("territory_group_code").isNull(), F.lit("nuts_not_in_reference"))))


@dlt.table(comment="PLACSP AI-related tenders, one row per file (expediente) and lot, latest version. Lot is empty "
                   "when the tender has no lot results. Winners: legal persons only. Title-only search, so counts are "
                   "a conservative lower bound. Region = place of execution (NUTS), approved 31/12/2026.",
           table_properties={"product": "ai_market", "layer": "silver"})
def silver_placsp_ai_lots():
    return dlt.read("stg_silver_placsp_ai_lots").where(F.col("quarantine_reason_name").isNull()) \
        .drop("quarantine_reason_name")


@dlt.table(comment="PLACSP lots whose NUTS code is not in the correspondence table",
           table_properties={"product": "ai_market", "layer": "quarantine"})
def quarantine_silver_placsp_ai_lots():
    return dlt.read("stg_silver_placsp_ai_lots").where(F.col("quarantine_reason_name").isNotNull())


@dlt.view(comment="BDNS grants, one row per grant, with the region of the granting administration")
@dlt.expect("administration_in_reference", "quarantine_reason_name IS NULL")
def stg_silver_bdns_ai_grants():
    b = dlt.read("bronze_bdns_ai_grants")
    latest = Window.partitionBy("grant_id").orderBy(F.col("published_date").desc_nulls_last())
    ref = _ref("bdns_administration_to_ine_ccaa.csv")
    by_name = ref.where(F.col("administration_name") != "*").select(
        "administration_level_code", norm("administration_name").alias("adm_key"),
        F.col("territory_group_code").alias("g1"), F.col("territory_code").alias("t1"))
    by_level = ref.where(F.col("administration_name") == "*").select(
        "administration_level_code", F.col("territory_group_code").alias("g2"), F.col("territory_code").alias("t2"))
    return (b.withColumn("_rn", F.row_number().over(latest)).where(F.col("_rn") == 1).drop("_rn", "source_file_name")
            .withColumn("grant_date", F.to_date("grant_date")).withColumn("published_date", F.to_date("published_date"))
            .withColumn("adm_key", norm("administration_name"))
            .join(by_name, ["administration_level_code", "adm_key"], "left")
            .join(by_level, "administration_level_code", "left")
            .withColumn("territory_group_code", F.coalesce("g1", "g2"))
            .withColumn("territory_code", F.when(F.coalesce("t1", "t2") != "", F.coalesce("t1", "t2")))
            .drop("adm_key", "g1", "g2", "t1", "t2")
            .withColumn("quarantine_reason_name",
                        F.when(F.col("territory_group_code").isNull(), F.lit("administration_not_in_reference"))))


@dlt.table(comment="BDNS AI-related grants, one row per grant. Natural persons without name or ID. The region is that "
                   "of the granting administration, not of the beneficiary (approved 31/12/2026).",
           table_properties={"product": "ai_market", "layer": "silver"})
def silver_bdns_ai_grants():
    return dlt.read("stg_silver_bdns_ai_grants").where(F.col("quarantine_reason_name").isNull()) \
        .drop("quarantine_reason_name")


@dlt.table(comment="BDNS grants whose granting administration is not in the correspondence table",
           table_properties={"product": "ai_market", "layer": "quarantine"})
def quarantine_silver_bdns_ai_grants():
    return dlt.read("stg_silver_bdns_ai_grants").where(F.col("quarantine_reason_name").isNotNull())


# ---------------- Gold C7 and C8 (approved 31/12/2026) ----------------

def _territory_names():
    return _ref("eticce_territory_to_ine.csv").select("territory_code", "territory_name")


CURRENT_YEAR = F.year(F.current_date()).cast("string")


@dlt.table(name="fct_ai_public_grants_by_region",
           comment="C7: BDNS grants whose call title mentions AI, by year, region of the granting administration and "
                   "administration level. Central government (ESTADO) is its own group and is not shared out between "
                   "regions. The BDNS searches the call title only, so grants whose AI mention is only in the "
                   "regulatory bases are missing: conservative lower bound. The current year is partial. Shown next "
                   "to C3 without any ratio between them. Origen de los datos: Intervención General de la "
                   "Administración del Estado.",
           table_properties={"product": "ai_market", "layer": "gold"})
def fct_ai_public_grants_by_region():
    g = dlt.read("silver_bdns_ai_grants").withColumn("grant_year_code", F.year("grant_date").cast("string"))
    out = (g.groupBy("grant_year_code", "territory_group_code", "territory_code", "administration_level_code")
           .agg(F.count("*").alias("grants_cnt"), F.countDistinct("call_id").alias("calls_cnt"),
                F.countDistinct(F.when(F.col("entity_type_code") == "company", F.col("nif_code"))).alias("companies_cnt"),
                F.sum(F.when(F.col("entity_type_code") == "natural_person", 1).otherwise(0)).alias("natural_persons_cnt"),
                F.round(F.sum("amount_amt"), 2).alias("amount_amt")))
    year_total = Window.partitionBy("grant_year_code")
    return (out.join(_territory_names(), "territory_code", "left")
            .withColumn("year_amount_share_pct",
                        F.round(F.col("amount_amt") / F.sum("amount_amt").over(year_total) * 100, 2))
            .withColumn("partial_year_flag", F.col("grant_year_code") == CURRENT_YEAR)
            .withColumn("source_citation_name", F.lit("Origen de los datos: Intervención General de la "
                                                      "Administración del Estado (BDNS); elaboración de manymetrics.ai")))


@dlt.table(name="fct_ai_public_tenders_by_region",
           comment="C8: PLACSP tenders whose title mentions AI, by year, region of the place of execution (NUTS), "
                   "contracting body and status, counted once per file (expediente). Awarded amount only for ADJ and "
                   "RES, from the most advanced result of each lot (formalised over awarded). Spain-wide tenders (ES) and those without territory are their own groups. Central bodies "
                   "often declare Madrid as the place of execution, so Madrid is inflated by state demand. Title-only "
                   "search: conservative lower bound. The current year is partial.",
           table_properties={"product": "ai_market", "layer": "gold"})
def fct_ai_public_tenders_by_region():
    lots = dlt.read("silver_placsp_ai_lots").withColumn("tender_year_code", F.substring("month_code", 1, 4))
    files = (lots.groupBy("tender_year_code", "folder_key_code", "territory_group_code", "territory_code",
                          "contracting_party_name", "status_code")
             .agg(F.max("budget_amt").alias("budget_amt"),          # file-level value, repeated on every lot
                  F.countDistinct("lot_code").alias("lots_cnt"),
                  F.sum(F.when(F.col("status_code").isin("ADJ", "RES") & F.col("current_result_flag"),
                               F.col("awarded_amt"))).alias("awarded_amt"),
                  F.max(F.col("it_services_cpv_flag").cast("int")).alias("it_cpv_int")))
    return (files.groupBy("tender_year_code", "territory_group_code", "territory_code", "contracting_party_name",
                          "status_code")
            .agg(F.count("*").alias("files_cnt"), F.sum("lots_cnt").alias("lots_cnt"),
                 F.sum("it_cpv_int").alias("it_services_cpv_files_cnt"),
                 F.round(F.sum("budget_amt"), 2).alias("budget_amt"), F.round(F.sum("awarded_amt"), 2).alias("awarded_amt"))
            .join(_territory_names(), "territory_code", "left")
            .withColumn("partial_year_flag", F.col("tender_year_code") == CURRENT_YEAR)
            .withColumn("source_citation_name", F.lit("Fuente: Plataforma de Contratación del Sector Público; "
                                                      "elaboración de manymetrics.ai")))


@dlt.table(name="fct_ai_grant_calls",
           comment="BDNS calls whose title mentions AI, one row per call, with the granting body, its region and the "
                   "years with grants. Public bodies only, no beneficiaries named. Built from the grants already loaded "
                   "(opening and closing dates and regulatory bases need a new load from the BDNS calls API). "
                   "Origen de los datos: Intervención General de la Administración del Estado (approved 31/12/2026).",
           table_properties={"product": "ai_market", "layer": "gold"})
def fct_ai_grant_calls():
    g = dlt.read("silver_bdns_ai_grants")
    return (g.groupBy("call_id", "call_code", "call_title_name", "administration_level_code", "administration_name",
                      "granting_body_name", "territory_group_code", "territory_code")
            .agg(F.count("*").alias("grants_cnt"),
                 F.countDistinct(F.when(F.col("entity_type_code") == "company", F.col("nif_code"))).alias("companies_cnt"),
                 F.round(F.sum("amount_amt"), 2).alias("amount_amt"),
                 F.min("grant_date").alias("first_grant_date"), F.max("grant_date").alias("last_grant_date"),
                 F.array_sort(F.collect_set(F.year("grant_date").cast("string"))).alias("grant_year_codes"))
            .withColumn("grant_years_cnt", F.size("grant_year_codes"))
            .join(_territory_names(), "territory_code", "left")
            .withColumn("source_citation_name", F.lit("Origen de los datos: Intervención General de la "
                                                      "Administración del Estado (BDNS); elaboración de manymetrics.ai")))
