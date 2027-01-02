# data-product-ai-market

[Versión en español](README_ES.md)

Which Spanish companies use AI, by size, sector and region, and where the public money for AI goes. Built on Databricks Free Edition from open data (Eurostat, INE, BDNS and PLACSP), with data contracts, quality gates before Bronze, governance as code and metric views.

> **Prototype.** Public prototype by manymetrics.ai. It uses only public, aggregated statistics. It is not an official statistic and it is not affiliated with any of the data publishers listed below.

![AI/BI dashboard, page 1: AI adoption in Spain](10_product/ai_market/report/figures/ai_market_dashboard_adoption.jpg)

*AI/BI dashboard built on the metric views of this product (page 1 of 3, in Spanish).*

## Products

| Folder | Product | Question it answers | Status |
|---|---|---|---|
| `10_product/ai_market` | AI Market | How many Spanish companies use AI by size band, sector and region, how Spain compares with the EU-27, and how much public money goes to AI in grants and tenders | Built (first release, January 2027) |

## Data sources

Every figure is shown next to its reference period.

| Source | Role | Access | Licence and citation |
|---|---|---|---|
| Eurostat `isoc_eb_ai`, `isoc_eb_ain2` | AI use by size band and by sector, Spain and EU-27 | Eurostat API (JSON-stat) | Reuse allowed with acknowledgement. "Source: Eurostat" |
| INE DIRCE, table 39372 | Companies by region, employee band and CNAE group | INE API | CC BY 4.0. "Fuente: INE" |
| INE ICT survey, tables 82404 and 82382 | AI use by region and by size band, first quarter of 2026 | CSV download | CC BY 4.0. "Fuente: INE" |
| BDNS, national grants database | Grants for AI projects, by granting administration | BDNS API | "Origen de los datos: Intervención General de la Administración del Estado", with the extraction date |
| PLACSP, public procurement platform | Tenders for AI, by region of execution | Open data feed (Atom) | "Fuente: Plataforma de Contratación del Sector Público" |

Eurostat figures are used for EU comparisons and INE figures for the latest picture of Spain; they are never combined in one figure. Grants and tenders are found by their title only, so their figures are a lower bound. Natural persons who receive grants are never named.

## How it is built

1. A monthly job in Databricks downloads each source into a landing Volume, with a manifest per download.
2. A declarative pipeline applies the source contract as expectations. Rows that fail go to quarantine with the rule they broke; rows that pass go to Bronze.
3. Silver checks every code and label against versioned correspondence tables (CNAE, NACE, size bands, regions, NUTS, administrations). Rows that do not match go to quarantine instead of being left with empty codes.
4. Gold holds one fact table per question. Metric views define each figure once and feed an AI/BI dashboard and a Genie space.
5. Housekeeping keeps the last three good downloads of each source and deletes the rest.
6. Every pull request runs the checks: pinned standards, data contracts and unit tests.

## Architecture

Logical view: where the data comes from, what the product guarantees and who uses it.

```mermaid
flowchart LR
  subgraph S["Public sources"]
    EU["Eurostat<br/>AI use, ES and EU-27"]
    INE["INE<br/>DIRCE and ICT survey"]
    BD["BDNS<br/>grants"]
    PL["PLACSP<br/>tenders"]
  end
  subgraph P["Data product: AI Market"]
    C["Source contracts (ODCS)<br/>and product card (ODPS)"]
    Q["Quality gates, correspondence tables<br/>and quarantine"]
    M["Metric views<br/>one definition per figure"]
    O["Output contract<br/>Gold, version 1.0.0"]
  end
  subgraph U["Who uses it"]
    D["AI/BI dashboard"]
    G["Genie: questions in Spanish"]
    R["Study and public page"]
    X["Other products and agents<br/>through the output contract"]
  end
  EU --> C
  INE --> C
  BD --> C
  PL --> C
  C --> Q --> M
  M --> D
  M --> G
  M --> R
  Q --> O --> X
```

Technical view: how it runs in Databricks and how every change is checked.

```mermaid
flowchart LR
  subgraph GH["GitHub"]
    PR["Pull request"] --> CI["CI<br/>pinned standards,<br/>contracts, unit tests"]
  end
  CI -- "merge, then manual deploy:<br/>databricks bundle deploy" --> BUN["Bundle · 90_deploy/databricks.yml"]
  subgraph DBX["Databricks · Unity Catalog · schema data_product_ai_market"]
    JOB["Job ai_market_ingest<br/>monthly"]
    T1["ingest_sources · ingest_bdns · ingest_placsp"] --> VOL[("Volume landing<br/>raw file + manifest")]
    VOL --> PIPE["Declarative pipeline ai_market_bronze<br/>contract as expectations"]
    PIPE --> QU[("quarantine_*")]
    PIPE --> B[("Bronze · bronze_*")] --> SI[("Silver · silver_*")] --> GO[("Gold · fct_*")]
    SI -. "code or label not in<br/>correspondence table" .-> QU
    GO --> MV["Metric views · metric_*"]
    MV --> GEN["Genie"]
    MV --> DASH["AI/BI"]
    HK["housekeeping<br/>keeps last 3 good downloads"] -.-> VOL
    JOB --> T1
    JOB --> PIPE
    JOB --> MV
    JOB --> HK
  end
  BUN --> JOB
```

## Data model

Conceptual model: the business entities and how they relate.

```mermaid
erDiagram
  TERRITORY ||--o{ COMPANY_POPULATION : "where"
  SIZE_BAND ||--o{ COMPANY_POPULATION : "how big"
  SECTOR ||--o{ COMPANY_POPULATION : "what activity"
  COMPANY_POPULATION ||--o{ AI_USE : "share that uses AI"
  TERRITORY ||--o{ AI_USE : "where"
  SIZE_BAND ||--o{ AI_USE : "how big"
  SECTOR ||--o{ AI_USE : "what activity"
  ADMINISTRATION ||--o{ GRANT_CALL : "publishes"
  GRANT_CALL ||--o{ GRANT : "awards"
  TERRITORY ||--o{ GRANT : "region of the administration"
  TERRITORY ||--o{ TENDER : "region of execution"
```

Logical model: Gold tables in `data_product_ai_market`, with keys and main columns. Codes follow the correspondence tables in `10_product/ai_market/reference` (the `ref_*` entities), each with its source and target classification version. Every fact also carries an estimate flag and its citation. The full list is in the output contract `10_product/ai_market/contracts/output_gold.odcs.yaml`, version 1.0.0.

```mermaid
erDiagram
  ref_territory ||--o{ fct_ai_companies_by_region : "territory_code"
  ref_territory ||--o{ fct_ai_public_grants_by_region : "territory_code"
  ref_territory ||--o{ fct_ai_public_tenders_by_region : "territory_code"
  ref_size_band ||--o{ fct_ai_companies_by_size : "size_emp_code"
  ref_sector ||--o{ fct_ai_companies_by_sector : "nace_eurostat_code"
  ref_territory {
    string territory_code PK "INE region code"
    string territory_name
    string nuts_prefix_code "PLACSP"
  }
  ref_size_band {
    string size_emp_code PK "Eurostat size class"
    string employee_band_name "INE DIRCE band"
  }
  ref_sector {
    string nace_eurostat_code PK "NACE Rev. 2 aggregate"
    string cnae_2009_code "INE CNAE 2009"
    boolean in_ai_survey_scope_flag
  }
  fct_ai_companies_by_size {
    string year_code PK
    string size_emp_code PK,FK
    integer companies_in_scope_cnt "INE DIRCE"
    number es_ai_use_pct "Eurostat"
    number eu27_ai_use_pct "Eurostat"
    integer ai_companies_estimate_cnt "estimate"
  }
  fct_ai_companies_by_sector {
    string year_code PK
    string nace_eurostat_code PK,FK
    number es_ai_use_pct "Eurostat"
    number eu27_ai_use_pct "Eurostat"
    boolean non_significant_flag "fewer than 100 companies"
  }
  fct_ai_companies_by_region {
    string territory_code PK,FK
    string reference_period_code PK
    number ai_use_pct "INE ICT survey"
    integer ai_companies_estimate_cnt "estimate"
  }
  fct_ai_use_spain_vs_eu27 {
    string breakdown_type_code PK
    string breakdown_code PK
    string year_code PK
    number gap_eu27_pct "Eurostat"
  }
  fct_ai_public_grants_by_region {
    string grant_year_code PK
    string territory_code PK,FK
    string administration_level_code PK
    integer grants_cnt "BDNS"
    number amount_amt "BDNS"
  }
  fct_ai_grant_calls {
    string call_id PK
    string administration_name
    integer companies_cnt "BDNS"
    number amount_amt "BDNS"
  }
  fct_ai_public_tenders_by_region {
    string tender_year_code PK
    string territory_code PK,FK
    string status_code PK
    integer files_cnt "PLACSP"
    number budget_amt "PLACSP"
  }
```

## Findings

**AI is already in 1 of every 5 Spanish companies with 10 or more employees, the same level as the EU-27.** In 2025, 20.27 % in Spain against 19.95 % in the EU-27 (Eurostat). The gap is by size: 57.46 % of large companies use AI and 17.17 % of small ones.

![Sectors and size](10_product/ai_market/report/figures/ai_market_dashboard_sectors.jpg)

**AI is concentrated in digital and professional services.** Programming and information services (65.83 %), pharmaceuticals (64.36 %) and advertising and market research (51.68 %) lead; retail (14.00 %), metals (13.38 %) and construction (11.26 %) are at the bottom (Eurostat, 2025).

**Cataluña and Madrid lead among the regions** with 40.49 % and 40.07 % (INE ICT survey, first quarter of 2026; the INE survey measures AI use differently from Eurostat, so these figures are not compared with the ones above).

**Central government concentrates the grants for AI and Madrid the tenders.** In 2026 the State awarded 171.07 M€ in grants for AI, 95.5 % of what was published that year. Madrid holds 144 of the 409 AI tenders found. Origen de los datos: Intervención General de la Administración del Estado (BDNS), extracción del 01/01/2027. Fuente: Plataforma de Contratación del Sector Público (PLACSP).

## How the 26,365 estimate is built

Neither Eurostat nor INE publishes how many companies use AI, only the share. The product estimates the number:

1. INE DIRCE gives the companies on 1 January 2025 in the sectors covered by the Eurostat survey, by employee band (10 to 49, 50 to 249, 250 or more).
2. Each band is multiplied by the Eurostat share of the same band and year.
3. The total is the sum of the bands, so the table always adds up.

| Size band (employees) | Companies in scope (DIRCE) | Share using AI (Eurostat 2025) | Companies using AI (estimate) |
|---|---:|---:|---:|
| 10 to 49 | 111,597 | 17.17 % | 19,161 |
| 50 to 249 | 16,119 | 30.10 % | 4,852 |
| 250 or more | 4,093 | 57.46 % | 2,352 |
| **Total** | **131,809** | 20.27 % published, 20.00 % implied | **26,365** |

**Range.** Applying the published total share (20.27 %) to all 131,809 companies gives 26,718 instead. The two methods differ by 353 companies (1.3 %), so the estimate is read as about 26,400 to 26,700. The product keeps the band method because the bands add up to the total. This range compares two methods; it is not a sampling error, which Eurostat does not publish for these cells.

Assumptions, stated in the Gold table: every company of a band has the same chance of using AI; DIRCE counts employees and Eurostat persons employed. The figure is labelled as an estimate wherever it appears.

## Data quality

Row counts checked on 2 January 2027. Each source contract defines the rules of the quality gate before Bronze; Silver adds the check of codes and labels against the correspondence tables.

| Source | Rules before Bronze | Rows in Bronze | Rows in quarantine |
|---|---:|---:|---:|
| Eurostat `isoc_eb_ai`, `isoc_eb_ain2` | 7 | 19,048 | 0 |
| INE DIRCE | 8, plus bands add up to the total | 86,840 | 0 |
| INE ICT survey by region | 7 | 2,480 | 0 |
| INE ICT survey by size | 8 | 2,356 | 0 |
| BDNS | 6, including natural persons dissociated | 1,102 | 0 |
| PLACSP | 7 | 1,587 | 0 |

No row failed the Silver check against the correspondence tables. Cells that cannot be used are kept and flagged, not deleted: in the 2025 sector table, 5 of the 32 rows have a low-reliability flag from Eurostat and 2 are based on fewer than 100 companies (own rule, not an official one). Flagged cells stay out of rankings and estimates.

## Report

[AI in Spanish companies, January 2027 (PDF, in Spanish)](10_product/ai_market/report/ai_adoption_spain_report_2027.pdf). Every figure comes from the metric views above.

## Repository layout

| Folder | Contents |
|---|---|
| `00_policies/`, `01_glossary/` | Copies of the pinned version of [manymetrics-standards](https://github.com/manymetrics-ai/manymetrics-standards) (v1.0.0 in `standards.lock.yaml`); the CI checks that they match |
| `10_product/ai_market/` | Product card (ODPS), contracts (ODCS), ingestion, pipelines, correspondence tables, metric views, housekeeping and the report |
| `tests/` | Unit tests of the parsers and housekeeping, run by the CI |
| `90_deploy/` | Databricks bundle (job, pipeline, dashboard) |

## Standards

- Data contracts: Open Data Contract Standard (ODCS) v3.
- Product card: Open Data Product Standard (ODPS).

## Licence

Code and documentation in this repository: [MIT](LICENSE). The data keep the licence of each source, listed above.
