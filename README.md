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
| `90_deploy/` | Databricks bundle |

This repository holds the open-data loading code and the methodology. Estimates built from crossing tables are labelled as estimates and state their assumptions. Eurostat figures are used for EU comparisons and INE figures for the latest picture of Spain; they are never combined in one figure.

Status: under construction. Prototype with aggregated public statistics; not an official statistic.
