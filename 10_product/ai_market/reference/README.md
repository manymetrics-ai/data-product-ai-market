# reference

Correspondence tables used by Silver (approved by the owner on 30/12/2026, note 03 section 4.11).

| File | Rows | From | To |
|---|---|---|---|
| `employee_band_to_size_emp.csv` | 13 | DIRCE employee band id (INE variable 336) | Eurostat `size_emp` (`10-49`, `50-249`, `GE250`; `0-9` out of the main scope; Total excluded) |
| `cnae_ine_to_nace_eurostat.csv` | 82 | INE alphabetic CNAE 2009 division code (`BAX` = 10) and group 95.1 (`JFB`) | Finest Eurostat NACE Rev. 2 aggregate of the ICT survey (`C10-C12`, `J62_J63`...); `in_ai_survey_scope_flag` marks the survey scope (C to N without K, plus 95.1) |
| `eticce_territory_to_ine.csv` | 20 | Region label of the INE ICT survey | INE region code (`00` national, `01` to `19`) |

Rules:
- `source_classification_code` and `target_classification_code` state the classification version. Eurostat years after 2025 (NACE Rev. 2.1) go to quarantine until the official NACE Rev. 2.1 correspondence is loaded; it is not assumed to be one to one.
- Silver compares the INE label of each code with the label stored here, after removing extra spaces, accents and case. A different label, or a code that is not here, sends the row to quarantine.
| `placsp_nuts_to_ine_ccaa.csv` | 23 | First 4 characters of the PLACSP place-of-execution NUTS code (`ES3`, the NUTS 1 that only holds Madrid, as is) | INE region code; `ES` goes to `national_scope`, `ESZZ` and empty to `no_territory`, neither shared out (approved 31/12/2026) |
| `bdns_administration_to_ine_ccaa.csv` | 26 | BDNS granting administration (`nivel1`, `nivel2`) | INE region code of the granting administration, not of the beneficiary. Regional governments by name, local bodies by province or island, universities by seat; every `ESTADO` row (`*`) goes to `central_government`, not shared out (approved 31/12/2026) |

PLACSP and BDNS: a NUTS code or an administration that is not here sends the row to quarantine; a code is never left empty by mistake (only the non-regional groups above have no region code, on purpose).
