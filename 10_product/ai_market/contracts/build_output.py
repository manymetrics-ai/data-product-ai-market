"""Builds the Gold output contract (ODCS v3.2.0) and the product card (ODPS v1.1.0) of AI Market (MAN-67).
Run from the repository root:  python 10_product/ai_market/contracts/build_output.py
The CI validates both files against the schemas pinned from manymetrics-standards."""
import os
import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
S, L, D, B = "string", "long", "double", "boolean"
COMMON_EST = [
    ("estimate_flag", B, "Always true: the count is an estimate, not an official statistic"),
    ("source_citation_name", S, "Citation to show next to every figure"),
]
TABLES = [
    ("fct_ai_companies_by_size", "Companies using AI in Spain by size band (C1)",
     "DIRCE companies on 1 January inside the Eurostat ICT survey scope x Eurostat share of the same year. The GE10 row is "
     "the sum of the bands; es_ai_use_pct keeps the published Eurostat %, es_ai_use_implied_pct the % with the DIRCE structure.",
     "One row per year and size band (10-49, 50-249, GE250) plus one total row (GE10)",
     [("year_code", S, "Reference year (DIRCE on 1 January, Eurostat survey of the same year)", True),
      ("size_emp_code", S, "Eurostat size band: 10-49, 50-249, GE250 or GE10 (total)", True),
      ("row_type_code", S, "band or total", True),
      ("companies_in_scope_cnt", L, "DIRCE companies inside the survey scope (C to N without K, plus 95.1)", True),
      ("es_ai_use_pct", D, "Spain, % of enterprises using any AI technology (Eurostat, published)", False),
      ("eu27_ai_use_pct", D, "EU27, % of enterprises using any AI technology (Eurostat, published)", False),
      ("es_low_reliability_flag", B, "Eurostat flags the Spanish cell as low reliability", False),
      ("ai_companies_estimate_cnt", L, "Estimated companies using AI", False),
      ("es_ai_use_implied_pct", D, "% that results from the estimate with the DIRCE size structure", False)] ,
     [("total_is_sum_of_bands", "The total row equals the sum of the bands",
       "SELECT year_code FROM fct_ai_companies_by_size GROUP BY year_code HAVING sum(CASE WHEN row_type_code = 'band' THEN ai_companies_estimate_cnt END) <> sum(CASE WHEN row_type_code = 'total' THEN ai_companies_estimate_cnt END)")]),
    ("fct_ai_companies_by_sector", "Companies of 10 or more employees using AI in Spain by sector (C2)",
     "DIRCE companies inside the survey scope x Eurostat share by NACE aggregate. This table has no total row, so cells "
     "flagged low reliability by Eurostat or with fewer than 100 companies (own rule) keep their row and their published % "
     "but get no estimate. In C4, where rows add up to regional totals, small cells keep their estimate and only carry the flag.",
     "One row per year and Eurostat NACE aggregate",
     [("year_code", S, "Reference year", True),
      ("nace_eurostat_code", S, "Eurostat NACE Rev. 2 aggregate (C10-C12, J62_J63...)", True),
      ("nace_eurostat_name", S, "Aggregate label (Eurostat, English)", False),
      ("companies_in_scope_cnt", L, "DIRCE companies of 10 or more employees in the aggregate", True),
      ("es_ai_use_pct", D, "Spain, % using AI (Eurostat, published)", False),
      ("eu27_ai_use_pct", D, "EU27, % using AI (Eurostat, published)", False),
      ("low_reliability_flag", B, "Eurostat flags the Spanish cell as low reliability", True),
      ("non_significant_flag", B, "Fewer than 100 companies: kept, but out of rankings and crossings", True),
      ("ai_companies_estimate_cnt", L, "Estimated companies using AI; empty when flagged", False)],
     [("flagged_cells_have_no_estimate", "Flagged sector cells carry no estimate (this table has no total row)",
       "SELECT * FROM fct_ai_companies_by_sector WHERE (low_reliability_flag OR non_significant_flag) AND ai_companies_estimate_cnt IS NOT NULL")]),
    ("fct_ai_companies_by_region", "Companies of 10 or more employees using AI by region (C3)",
     "DIRCE companies inside the survey scope x INE ICT survey share of the region (CNAE-25). INE figures only. The national "
     "row (00) is the sum of the regions; ai_use_pct keeps the published INE %, ai_use_implied_pct the resulting %. INE % are "
     "over companies with Internet access (about 2 % fewer than in the DIRCE).",
     "One row per region plus one national row (00)",
     [("territory_code", S, "INE region code (01 to 19) or 00 for Spain", True),
      ("territory_name", S, "Region label as published by INE", False),
      ("row_type_code", S, "region or total", True),
      ("companies_year_code", S, "Year of the DIRCE count (companies on 1 January)", True),
      ("reference_period_code", S, "Period of the INE share (2026-Q1)", True),
      ("companies_in_scope_cnt", L, "DIRCE companies of 10 or more employees inside the scope", True),
      ("ai_use_pct", D, "% using AI (INE, published)", False),
      ("ai_companies_estimate_cnt", L, "Estimated companies using AI", False),
      ("ai_use_implied_pct", D, "% that results from the estimate", False)],
     [("national_is_sum_of_regions", "The national row equals the sum of the regions",
       "SELECT 1 FROM fct_ai_companies_by_region HAVING sum(CASE WHEN row_type_code = 'region' THEN ai_companies_estimate_cnt END) <> sum(CASE WHEN row_type_code = 'total' THEN ai_companies_estimate_cnt END)")]),
    ("fct_ai_companies_by_region_size", "Companies using AI by region and size band (C4)",
     "INE figures only. Start: national % of the size band x % of the region / national %. Then capped raking: each region "
     "matches its published %, size bands follow the national % rescaled to the regional total, no cell above 100 %. "
     "Converged means every region within 0.01 points of its published % and every size band within 0.01 points of its "
     "rescaled target; the gap against the published national % of each size band (for example 29.71 against 29.14 for "
     "10-49) comes from that rescaling and is not a failure. Cells with fewer than 100 companies keep their estimate, so "
     "regional totals still add up, and carry non_significant_flag: never rank or quote them alone.",
     "One row per region and size band",
     [("territory_code", S, "INE region code (01 to 19)", True),
      ("territory_name", S, "Region label as published by INE", False),
      ("reference_period_code", S, "Period of the INE shares (2026-Q1)", True),
      ("size_emp_code", S, "10-49, 50-249 or GE250", True),
      ("companies_in_scope_cnt", L, "DIRCE companies inside the scope", True),
      ("region_ai_use_pct", D, "% of the region (INE, published)", False),
      ("size_ai_use_pct", D, "National % of the size band (INE, published)", False),
      ("national_ai_use_pct", D, "National % (INE, published)", False),
      ("start_ai_use_pct", D, "Starting % before raking", False),
      ("ai_use_pct", D, "Estimated % after raking", False),
      ("ai_companies_estimate_cnt", L, "Estimated companies using AI", False),
      ("ipf_iterations_cnt", L, "Raking rounds", False),
      ("ipf_converged_flag", B, "Raking reached the tolerance of 0.01 points", True),
      ("non_significant_flag", B, "Fewer than 100 companies: kept, but out of rankings and crossings", True)],
     [("raking_converged", "The raking converged: regions and rescaled size targets within 0.01 points", "SELECT * FROM fct_ai_companies_by_region_size WHERE NOT ipf_converged_flag"),
      ("no_cell_above_100", "No cell above 100 %", "SELECT * FROM fct_ai_companies_by_region_size WHERE ai_use_pct > 100")]),
    ("fct_ai_use_spain_vs_eu27", "Spain against the EU27 in AI use (C9)",
     "Eurostat published figures only, every published year, by size band and by sector. Gap in percentage points. Never "
     "uses the % implied by the DIRCE structure in C1.",
     "One row per breakdown, code and year",
     [("breakdown_type_code", S, "size or sector", True),
      ("breakdown_code", S, "Size band or NACE aggregate", True),
      ("year_code", S, "Reference year", True),
      ("es_ai_use_pct", D, "Spain, %", False),
      ("eu27_ai_use_pct", D, "EU27, %", False),
      ("gap_eu27_pct", D, "Spain minus EU27, percentage points", False),
      ("low_reliability_flag", B, "Eurostat flags the Spanish cell as low reliability", True)],
     []),
    ("fct_ai_public_grants_by_region", "Public grants for AI projects by region of the granting administration (C7)",
     "BDNS grants whose call title mentions AI. Region of the granting administration, not of the beneficiary; central "
     "government is its own group. Title-only search: conservative lower bound. Natural persons are counted, never named. "
     "Shown next to C3 with no ratio between them.",
     "One row per grant year, territory group, region and administration level",
     [("grant_year_code", S, "Year of the grant", True),
      ("territory_group_code", S, "region, or central_government (not shared out)", True),
      ("territory_code", S, "INE region code (01 to 19); empty for central_government", False),
      ("territory_name", S, "Region label as published by INE", False),
      ("administration_level_code", S, "BDNS level: AUTONOMICA, LOCAL, OTROS or ESTADO", True),
      ("grants_cnt", L, "Grants", True),
      ("calls_cnt", L, "Distinct calls", True),
      ("companies_cnt", L, "Distinct companies among the beneficiaries", True),
      ("natural_persons_cnt", L, "Grants to natural persons (dissociated)", True),
      ("amount_amt", D, "Granted amount, EUR", False),
      ("year_amount_share_pct", D, "Share of the year's amount", False),
      ("partial_year_flag", B, "The year is still open", True)],
     [("central_government_has_no_region", "Central government rows carry no region code",
       "SELECT * FROM fct_ai_public_grants_by_region WHERE territory_group_code = 'central_government' AND territory_code IS NOT NULL")]),
    ("fct_ai_public_tenders_by_region", "Public tenders for AI by region of the place of execution (C8)",
     "PLACSP tenders whose title mentions AI, counted once per file. Region of the place of execution (NUTS); Spain-wide and "
     "no-territory tenders are their own groups. Awarded amount only for ADJ and RES. Central bodies often declare Madrid, "
     "so Madrid includes state demand. Title-only search: conservative lower bound.",
     "One row per tender year, territory group, region, contracting body and status",
     [("tender_year_code", S, "Year of the PLACSP month file of the latest version", True),
      ("territory_group_code", S, "region, national_scope or no_territory", True),
      ("territory_code", S, "INE region code (01 to 19); empty outside region", False),
      ("territory_name", S, "Region label as published by INE", False),
      ("contracting_party_name", S, "Contracting body", False),
      ("status_code", S, "PUB, EV, ADJ, RES, PRE or ANUL", False),
      ("files_cnt", L, "Files (expedientes)", True),
      ("lots_cnt", L, "Lots", True),
      ("it_services_cpv_files_cnt", L, "Files with an IT services CPV (72*)", False),
      ("budget_amt", D, "Budget without taxes, EUR, once per file", False),
      ("awarded_amt", D, "Awarded amount without taxes, EUR, ADJ and RES only, most advanced result of each lot (formalised over awarded)", False),
      ("partial_year_flag", B, "The year is still open", True)],
     [("awarded_only_when_awarded", "Awarded amounts only for ADJ and RES",
       "SELECT * FROM fct_ai_public_tenders_by_region WHERE awarded_amt IS NOT NULL AND status_code NOT IN ('ADJ', 'RES')")]),
    ("fct_ai_grant_calls", "AI grant calls and their granting bodies",
     "BDNS calls whose title mentions AI, with the granting body, its region and the years with grants, to prepare before a "
     "call opens. Public bodies only. Opening and closing dates are not loaded yet.",
     "One row per call",
     [("call_id", S, "BDNS call id", True),
      ("call_code", S, "BDNS call number", False),
      ("call_title_name", S, "Call title", True),
      ("administration_level_code", S, "BDNS level: ESTADO, AUTONOMICA, LOCAL or OTROS", True),
      ("administration_name", S, "Administration (nivel2)", False),
      ("granting_body_name", S, "Granting body (nivel3)", False),
      ("territory_group_code", S, "region or central_government", True),
      ("territory_code", S, "INE region code; empty for central_government", False),
      ("territory_name", S, "Region label as published by INE", False),
      ("grants_cnt", L, "Grants", True),
      ("companies_cnt", L, "Distinct companies among the beneficiaries", True),
      ("amount_amt", D, "Granted amount, EUR", False),
      ("first_grant_date", S, "First grant date", False),
      ("last_grant_date", S, "Last grant date", False),
      ("grant_years_cnt", L, "Number of years with grants (recurring calls)", True)],
     []),
]


def prop(n, t, d, req):
    lt = {"long": "integer", "double": "number", "boolean": "boolean", "string": "string"}[t]
    p = {"name": n, "logicalType": lt, "physicalType": t, "description": d}
    if req:
        p["required"] = True
    return p


schema = []
for name, business, desc, gran, cols, rules in TABLES:
    extra = [] if name in ("fct_ai_use_spain_vs_eu27", "fct_ai_public_grants_by_region", "fct_ai_public_tenders_by_region", "fct_ai_grant_calls") else COMMON_EST
    obj = {"name": name, "physicalName": name, "physicalType": "table", "businessName": business,
           "description": desc, "dataGranularityDescription": gran,
           "properties": [prop(*c) for c in cols] + [prop(n, t, d, False) for n, t, d in extra]
           + ([prop("source_citation_name", S, "Citation to show next to every figure", False)] if not extra else [])}
    if rules:
        obj["quality"] = [{"name": r, "description": d, "type": "sql", "dimension": "consistency", "severity": "error",
                           "businessImpact": "operational", "query": q, "mustBe": 0} for r, d, q in rules]
    schema.append(obj)

contract = {
    "apiVersion": "v3.2.0", "kind": "DataContract", "id": "ai_market_output_gold", "name": "AI Market, Gold",
    "version": "1.0.0", "status": "active", "domain": "ai_adoption",
    "description": {
        "purpose": "Estimates of companies using AI in Spain by size band, sector and region, Spain against the EU27, and public grants and tenders for AI by region.",
        "usage": "Output contract of the Gold layer. Consumed by the Genie agent, the dashboard and the AgentOps pilot.",
        "limitations": "Estimates built from public aggregated statistics (INE DIRCE, INE ICT survey, Eurostat). INE and "
                       "Eurostat figures are never combined in one figure. Grants (BDNS) and tenders (PLACSP) are found by the "
                       "title only, so they are a lower bound; natural persons are never named. Cells with fewer than 100 companies or low "
                       "reliability are flagged. Not an official statistic."},
    "tags": ["ai_market", "gold", "estimate"],
    "servers": [{"server": "dev", "type": "databricks", "host": "https://dbc-603e49c2-97a5.cloud.databricks.com",
                 "catalog": "workspace", "schema": "data_product_ai_market"}],
    "schema": schema,
    "team": {"name": "manymetrics.ai", "members": [{"username": "manymetrics.ai", "role": "owner"}]},
    "support": [{"channel": "issues", "url": "https://github.com/manymetrics-ai/data-product-ai-market/issues"}],
    "customProperties": [{"property": "layer", "value": "gold"}],
}

dims = [
    ("d1_business_value", "met", "Ten crossings approved by the owner (C1 to C10); C1, C2, C3, C4, C7, C8 and C9 built"),
    ("d2_ownership", "met", "Single owner manymetrics.ai in the card and every contract"),
    ("d3_data_architecture", "met", "Landing, Bronze with quarantine, Silver with correspondence checks, Gold; housekeeping keeps three good runs per source"),
    ("d4_data_quality", "met", "Source contract rules before Bronze; label check against correspondence tables; band-sum control; additive totals; non-significant and low-reliability flags"),
    ("d5_data_ai_governance", "partial", "Genie agent and AgentOps pilot pending (MAN-63)"),
    ("d6_metadata_semantics", "partial", "Shared glossary pinned; product terms pending"),
    ("d7_contracts_interoperability", "met", "ODCS v3.2.0 contracts for seven sources and the Gold output, validated in CI; classification version in every correspondence table"),
    ("d8_security_privacy", "met", "Public data; BDNS natural persons dissociated before Bronze (contract rule); HubSpot crossing (C10) and the lead list kept private"),
    ("d9_operations_performance", "met", "Serverless job of three tasks, about 5 minutes; monthly schedule for annual sources"),
    ("ar_ai_readiness", "partial", "Gold facts and eight metric views ready (01/01/2027); Genie verified questions pending"),
]
card = {
    "apiVersion": "v1.1.0", "kind": "DataProduct", "id": "ai_market", "name": "ai_market", "version": "1.0.0",
    "status": "active", "domain": "ai_adoption", "type": "aggregate",
    "description": {
        "purpose": "How many companies use AI in Spain by size band, sector and region, and how far Spain is from the EU27.",
        "usage": "Query the Gold facts or the Genie agent. Name the source and period next to every figure and say that counts are estimates.",
        "limitations": contract["description"]["limitations"]},
    "tags": ["ai_market", "ai_adoption", "public_data"],
    "context": {
        "instructions": "Use fct_ai_companies_by_size and fct_ai_companies_by_sector for Spain (Eurostat 2025), "
                        "fct_ai_companies_by_region and fct_ai_companies_by_region_size for regions (INE, first quarter of "
                        "2026) and fct_ai_use_spain_vs_eu27 for the EU comparison. Never compare figures of the two periods.",
        "verifiedStatements": [
            {"question": "How many companies of 10 or more employees use AI in Spain (2025)?",
             "answer": "About 26,365 of 131,809 inside the survey scope (estimate; Eurostat publishes 20.27 %)."},
            {"question": "Which region has the highest share of companies using AI?",
             "answer": "Cataluña, 40.49 % (INE, first quarter of 2026), about 10,235 companies; Madrid 40.07 %."},
            {"question": "How does Spain compare with the EU27 in 2025?",
             "answer": "20.27 % against 19.95 % for companies of 10 or more employees (+0.32 points, Eurostat)."}],
        "constraints": [
            {"constraint": "Never combine INE and Eurostat figures in one figure."},
            {"constraint": "Do not rank or quote alone cells flagged non-significant or low reliability; in C4 they keep their estimate so totals add up."},
            {"constraint": "Say that company counts are estimates, not official statistics."},
            {"constraint": "Grants (C7) and tenders (C8): never name natural persons; central government and Spain-wide groups are not shared out between regions; compare C7 with C8 only for the same year."}]},
    "inputPorts": [{"name": n, "version": "1.0.0", "contractId": c} for n, c in [
        ("eurostat_ai", "ai_market_source_eurostat_ai"), ("ine_dirce", "ai_market_source_ine_dirce"),
        ("ine_eticce_ccaa", "ai_market_source_ine_eticce_ccaa"), ("ine_eticce_size", "ai_market_source_ine_eticce_size"),
        ("placsp", "ai_market_source_placsp"), ("bdns", "ai_market_source_bdns")]],
    "outputPorts": [{"name": "gold", "description": "Gold facts C1, C2, C3, C4, C7, C8 and C9", "type": "tables",
                     "version": "1.0.0", "contractId": "ai_market_output_gold"}],
    "team": {"name": "manymetrics.ai"},
    "support": contract["support"],
    "customProperties": [{"property": p, "value": {"status": s, "evidence": e}} for p, s, e in dims],
}

with open(os.path.join(HERE, "output_gold.odcs.yaml"), "w", encoding="utf-8") as f:
    f.write("# Data contract (ODCS v3.2.0) of the Gold layer (MAN-67). Generated by contracts/build_output.py.\n")
    yaml.safe_dump(contract, f, sort_keys=False, allow_unicode=True, width=120)
with open(os.path.join(os.path.dirname(HERE), "odps.yaml"), "w", encoding="utf-8") as f:
    f.write("# Product card in Open Data Product Standard (ODPS) v1.1.0 format (MAN-67). Generated by contracts/build_output.py.\n")
    yaml.safe_dump(card, f, sort_keys=False, allow_unicode=True, width=120)
print("ok")
