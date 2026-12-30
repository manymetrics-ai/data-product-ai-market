# data-product-ai-market

Data product on AI adoption in Spanish companies by size, sector and region, built from open data: Eurostat (ICT usage in enterprises), the INE company register (DIRCE) and the INE ICT survey. [Versión en español](README_ES.md).

## What it answers

- How many companies use AI by size band (10 to 49, 50 to 249, 250 or more employees).
- Which sectors use AI most and least.
- How each region compares with the Spanish total.
- How far Spain is from the EU average, by size and by sector.

## How it is built

Independent product: its own repository, its own Databricks schema (`data_product_ai_market`) and its own permissions. Common rules (naming, glossary, reference codes, contract schemas) come from [manymetrics-standards](https://github.com/manymetrics-ai/manymetrics-standards), pinned at v1.0.0 in `standards.lock.yaml`; the CI checks that local copies match.

| Folder | Content |
|---|---|
| `00_policies/`, `01_glossary/` | Copies of the pinned version of manymetrics-standards |
| `10_product/ai_market/` | Sources, contracts, pipelines and checks |
| `tests/` | Unit tests of the parsers and housekeeping, run by the CI |
| `90_deploy/` | Databricks bundle |

## Sources (Bronze)

| Source | Content | Format | Size per download |
|---|---|---|---|
| Eurostat `isoc_eb_ai` | AI use by size band, Spain and EU27 | JSON-stat | ~36 KB |
| Eurostat `isoc_eb_ain2` | AI use by economic activity, Spain and EU27 | JSON-stat | ~233 KB |
| INE DIRCE, table 39372 | Companies by region, employee band and CNAE group | JSON (INE API) | ~58 MB |
| INE ICT survey by region, table 82404 | AI use by region and activity group, firms with 10 or more employees | CSV | ~373 KB |
| INE ICT survey by size, table 82382 | AI use by activity group and size band, national | CSV | ~531 KB |

The job `ai_market_ingest` downloads each file into the landing Volume, writes its rows and a manifest, refreshes the pipeline `ai_market_bronze` (quality gate from the source contracts: rows that pass go to `bronze_*`, the rest to `quarantine_*`) and deletes superseded downloads.

This repository holds the open-data loading code and the methodology. Estimates built from crossing tables are labelled as estimates and state their assumptions. Eurostat figures are used for EU comparisons and INE figures for the latest picture of Spain; they are never combined in one figure.

Status: under construction. Prototype with aggregated public statistics; not an official statistic.
