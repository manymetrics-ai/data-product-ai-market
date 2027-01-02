# data-product-ai-market

[English version](README.md)

Qué empresas españolas usan IA, por tamaño, sector y comunidad autónoma, y adónde va el dinero público para IA. Construido en Databricks Free Edition con datos abiertos (Eurostat, INE, BDNS y PLACSP), con contratos de datos, controles de calidad antes de Bronze, gobierno como código y vistas de métricas.

> **Prototipo.** Prototipo público de manymetrics.ai. Usa solo estadísticas públicas y agregadas. No es una estadística oficial y no tiene relación con ninguno de los organismos que publican los datos.

![Panel AI/BI, página 1: adopción de IA en España](10_product/ai_market/report/figures/ai_market_dashboard_adoption.jpg)

*Panel AI/BI construido sobre las vistas de métricas de este producto (página 1 de 3).*

## Productos

| Carpeta | Producto | Pregunta que responde | Estado |
|---|---|---|---|
| `10_product/ai_market` | AI Market | Cuántas empresas españolas usan IA por tamaño, sector y comunidad, cómo está España frente a la UE-27 y cuánto dinero público va a la IA en ayudas y licitaciones | Construido (primera versión, enero de 2027) |

## Fuentes de datos

Cada cifra se muestra junto a su periodo de referencia.

| Fuente | Papel | Acceso | Licencia y cita |
|---|---|---|---|
| Eurostat `isoc_eb_ai`, `isoc_eb_ain2` | Uso de IA por tamaño y por sector, España y UE-27 | API de Eurostat (JSON-stat) | Reutilización permitida citando la fuente. "Fuente: Eurostat" |
| INE DIRCE, tabla 39372 | Empresas por comunidad, tramo de asalariados y grupo CNAE | API del INE | CC BY 4.0. "Fuente: INE" |
| INE encuesta TIC, tablas 82404 y 82382 | Uso de IA por comunidad y por tamaño, primer trimestre de 2026 | Descarga CSV | CC BY 4.0. "Fuente: INE" |
| BDNS, Base de Datos Nacional de Subvenciones | Ayudas para proyectos de IA, por administración concedente | API de la BDNS | "Origen de los datos: Intervención General de la Administración del Estado", con la fecha de extracción |
| PLACSP, Plataforma de Contratación del Sector Público | Licitaciones de IA, por comunidad de ejecución | Datos abiertos (Atom) | "Fuente: Plataforma de Contratación del Sector Público" |

Las cifras de Eurostat se usan para comparar con la UE y las del INE para la foto más reciente de España; nunca se combinan en una misma cifra. Las ayudas y licitaciones se buscan solo por el título, así que sus cifras son un mínimo. Las personas físicas que reciben ayudas nunca se nombran.

## Cómo se construye

1. Un trabajo mensual en Databricks descarga cada fuente en un volumen landing, con un manifiesto por descarga.
2. Un pipeline declarativo aplica el contrato de la fuente como expectativas. Las filas que fallan van a cuarentena con la regla que incumplen; las que pasan van a Bronze.
3. Silver comprueba cada código y cada etiqueta contra tablas de correspondencia versionadas (CNAE, NACE, tramos de tamaño, comunidades, NUTS, administraciones). Las filas que no coinciden van a cuarentena en lugar de quedarse con códigos vacíos.
4. Gold tiene una tabla de hechos por pregunta. Las vistas de métricas definen cada cifra una sola vez y alimentan un panel AI/BI y un espacio de Genie.
5. La limpieza conserva las tres últimas descargas correctas de cada fuente y borra el resto.
6. Cada pull request pasa los controles: estándares fijados, contratos de datos y pruebas unitarias.

## Arquitectura

Vista lógica: de dónde vienen los datos, qué garantiza el producto y quién lo usa.

```mermaid
flowchart LR
  subgraph S["Fuentes públicas"]
    EU["Eurostat<br/>uso de IA, ES y UE-27"]
    INE["INE<br/>DIRCE y encuesta TIC"]
    BD["BDNS<br/>ayudas"]
    PL["PLACSP<br/>licitaciones"]
  end
  subgraph P["Producto de datos: AI Market"]
    C["Contratos de fuente (ODCS)<br/>y ficha del producto (ODPS)"]
    Q["Controles de calidad, tablas de<br/>correspondencia y cuarentena"]
    M["Vistas de métricas<br/>una definición por cifra"]
    O["Contrato de salida<br/>Gold, versión 1.0.0"]
  end
  subgraph U["Quién lo usa"]
    D["Panel AI/BI"]
    G["Genie: preguntas en español"]
    R["Estudio y página pública"]
    X["Otros productos y agentes<br/>a través del contrato de salida"]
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

Vista técnica: cómo se ejecuta en Databricks y cómo se comprueba cada cambio.

```mermaid
flowchart LR
  subgraph GH["GitHub"]
    PR["Pull request"] --> CI["CI<br/>estándares fijados,<br/>contratos, pruebas unitarias"]
  end
  CI -- "merge y despliegue manual:<br/>databricks bundle deploy" --> BUN["Bundle · 90_deploy/databricks.yml"]
  subgraph DBX["Databricks · Unity Catalog · esquema data_product_ai_market"]
    JOB["Trabajo ai_market_ingest<br/>mensual"]
    T1["ingest_sources · ingest_bdns · ingest_placsp"] --> VOL[("Volumen landing<br/>fichero original + manifiesto")]
    VOL --> PIPE["Pipeline declarativo ai_market_bronze<br/>contrato como expectativas"]
    PIPE --> QU[("quarantine_*")]
    PIPE --> B[("Bronze · bronze_*")] --> SI[("Silver · silver_*")] --> GO[("Gold · fct_*")]
    SI -. "código o etiqueta fuera de<br/>la tabla de correspondencia" .-> QU
    GO --> MV["Vistas de métricas · metric_*"]
    MV --> GEN["Genie"]
    MV --> DASH["AI/BI"]
    HK["limpieza<br/>conserva las 3 últimas descargas correctas"] -.-> VOL
    JOB --> T1
    JOB --> PIPE
    JOB --> MV
    JOB --> HK
  end
  BUN --> JOB
```

## Modelo de datos

Modelo conceptual: las entidades de negocio y cómo se relacionan.

```mermaid
erDiagram
  TERRITORIO ||--o{ POBLACION_DE_EMPRESAS : "dónde"
  TRAMO_DE_TAMANO ||--o{ POBLACION_DE_EMPRESAS : "qué tamaño"
  SECTOR ||--o{ POBLACION_DE_EMPRESAS : "qué actividad"
  POBLACION_DE_EMPRESAS ||--o{ USO_DE_IA : "parte que usa IA"
  TERRITORIO ||--o{ USO_DE_IA : "dónde"
  TRAMO_DE_TAMANO ||--o{ USO_DE_IA : "qué tamaño"
  SECTOR ||--o{ USO_DE_IA : "qué actividad"
  ADMINISTRACION ||--o{ CONVOCATORIA : "publica"
  CONVOCATORIA ||--o{ AYUDA : "concede"
  TERRITORIO ||--o{ AYUDA : "comunidad de la administración"
  TERRITORIO ||--o{ LICITACION : "comunidad de ejecución"
```

Modelo lógico: tablas Gold de `data_product_ai_market`, con sus claves y columnas principales. Los códigos siguen las tablas de correspondencia de `10_product/ai_market/reference` (las entidades `ref_*`), cada una con la versión de la clasificación de origen y de destino. Cada hecho lleva además una marca de estimación y su cita. La lista completa está en el contrato de salida `10_product/ai_market/contracts/output_gold.odcs.yaml`, versión 1.0.0.

```mermaid
erDiagram
  ref_territory ||--o{ fct_ai_companies_by_region : "territory_code"
  ref_territory ||--o{ fct_ai_public_grants_by_region : "territory_code"
  ref_territory ||--o{ fct_ai_public_tenders_by_region : "territory_code"
  ref_size_band ||--o{ fct_ai_companies_by_size : "size_emp_code"
  ref_sector ||--o{ fct_ai_companies_by_sector : "nace_eurostat_code"
  ref_territory {
    string territory_code PK "código de comunidad del INE"
    string territory_name
    string nuts_prefix_code "PLACSP"
  }
  ref_size_band {
    string size_emp_code PK "tramo de tamaño de Eurostat"
    string employee_band_name "tramo del DIRCE"
  }
  ref_sector {
    string nace_eurostat_code PK "agregado NACE Rev. 2"
    string cnae_2009_code "CNAE 2009 del INE"
    boolean in_ai_survey_scope_flag
  }
  fct_ai_companies_by_size {
    string year_code PK
    string size_emp_code PK,FK
    integer companies_in_scope_cnt "INE DIRCE"
    number es_ai_use_pct "Eurostat"
    number eu27_ai_use_pct "Eurostat"
    integer ai_companies_estimate_cnt "estimación"
  }
  fct_ai_companies_by_sector {
    string year_code PK
    string nace_eurostat_code PK,FK
    number es_ai_use_pct "Eurostat"
    number eu27_ai_use_pct "Eurostat"
    boolean non_significant_flag "menos de 100 empresas"
  }
  fct_ai_companies_by_region {
    string territory_code PK,FK
    string reference_period_code PK
    number ai_use_pct "encuesta TIC del INE"
    integer ai_companies_estimate_cnt "estimación"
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

## Hallazgos

**La IA ya está en 1 de cada 5 empresas españolas de 10 o más empleados, al mismo nivel que la UE-27.** En 2025, el 20,27 % en España frente al 19,95 % en la UE-27 (Eurostat). La diferencia está en el tamaño: usa IA el 57,46 % de las grandes empresas y el 17,17 % de las pequeñas.

![Sectores y tamaño](10_product/ai_market/report/figures/ai_market_dashboard_sectors.jpg)

**La IA se concentra en los servicios digitales y profesionales.** Encabezan programación y servicios de información (65,83 %), farmacéutica (64,36 %) y publicidad y estudios de mercado (51,68 %); en la parte baja están el comercio al por menor (14,00 %), la metalurgia (13,38 %) y la construcción (11,26 %) (Eurostat, 2025).

**Cataluña y Madrid lideran entre las comunidades**, con el 40,49 % y el 40,07 % (encuesta TIC del INE, primer trimestre de 2026; el INE mide el uso de IA de otra forma que Eurostat, así que estas cifras no se comparan con las anteriores).

**El Estado concentra las ayudas para IA y Madrid, las licitaciones.** En 2026 el Estado concedió 171,07 M€ en ayudas para IA, el 95,5 % de lo publicado ese año. Madrid reúne 144 de las 409 licitaciones de IA encontradas. Origen de los datos: Intervención General de la Administración del Estado (BDNS), extracción del 01/01/2027. Fuente: Plataforma de Contratación del Sector Público (PLACSP).

## Cómo se calcula la estimación de 26.365 empresas

Ni Eurostat ni el INE publican cuántas empresas usan IA, solo el porcentaje. El producto estima el número:

1. El DIRCE del INE da las empresas a 1 de enero de 2025 de los sectores que cubre la encuesta de Eurostat, por tramo de asalariados (de 10 a 49, de 50 a 249, 250 o más).
2. Cada tramo se multiplica por el porcentaje de Eurostat del mismo tramo y año.
3. El total es la suma de los tramos, así que la tabla siempre cuadra.

| Tramo (asalariados) | Empresas en el ámbito (DIRCE) | Usan IA (Eurostat 2025) | Empresas que usan IA (estimación) |
|---|---:|---:|---:|
| De 10 a 49 | 111.597 | 17,17 % | 19.161 |
| De 50 a 249 | 16.119 | 30,10 % | 4.852 |
| 250 o más | 4.093 | 57,46 % | 2.352 |
| **Total** | **131.809** | 20,27 % publicado, 20,00 % resultante | **26.365** |

**Horquilla.** Si se aplica el porcentaje total publicado (20,27 %) a las 131.809 empresas, salen 26.718. Los dos métodos difieren en 353 empresas (1,3 %), así que la estimación se lee como entre unas 26.400 y 26.700. El producto se queda con el cálculo por tramos porque los tramos suman el total. Esta horquilla compara dos métodos; no es un error de muestreo, que Eurostat no publica para estas celdas.

Supuestos, escritos en la tabla Gold: todas las empresas de un tramo tienen la misma probabilidad de usar IA; el DIRCE cuenta asalariados y Eurostat personas ocupadas. La cifra aparece marcada como estimación en todos los sitios donde se usa.

## Calidad de los datos

Filas contadas el 2 de enero de 2027. El contrato de cada fuente define las reglas del control de calidad antes de Bronze; Silver añade la comprobación de códigos y etiquetas contra las tablas de correspondencia.

| Fuente | Reglas antes de Bronze | Filas en Bronze | Filas en cuarentena |
|---|---:|---:|---:|
| Eurostat `isoc_eb_ai`, `isoc_eb_ain2` | 7 | 19.048 | 0 |
| INE DIRCE | 8, más que los tramos sumen el total | 86.840 | 0 |
| INE encuesta TIC por comunidad | 7 | 2.480 | 0 |
| INE encuesta TIC por tamaño | 8 | 2.356 | 0 |
| BDNS | 6, entre ellas que las personas físicas estén disociadas | 1.102 | 0 |
| PLACSP | 7 | 1.587 | 0 |

Ninguna fila falló la comprobación de Silver contra las tablas de correspondencia. Las celdas que no se pueden usar se conservan marcadas, no se borran: en la tabla de sectores de 2025, 5 de las 32 filas tienen la marca de baja fiabilidad de Eurostat y 2 se basan en menos de 100 empresas (regla propia, no oficial). Las celdas marcadas quedan fuera de rankings y estimaciones.

## Estudio

[La IA en las empresas españolas, enero de 2027 (PDF)](10_product/ai_market/report/ai_adoption_spain_report_2027.pdf). Cada cifra sale de las vistas de métricas anteriores.

## Organización del repositorio

| Carpeta | Contenido |
|---|---|
| `00_policies/`, `01_glossary/` | Copias de la versión fijada de [manymetrics-standards](https://github.com/manymetrics-ai/manymetrics-standards) (v1.0.0 en `standards.lock.yaml`); la CI comprueba que coinciden |
| `10_product/ai_market/` | Ficha del producto (ODPS), contratos (ODCS), ingesta, pipelines, tablas de correspondencia, vistas de métricas, limpieza y el estudio |
| `tests/` | Pruebas unitarias de los lectores de fuentes y de la limpieza, que ejecuta la CI |
| `90_deploy/` | Bundle de Databricks (trabajo, pipeline, panel) |

## Estándares

- Contratos de datos: Open Data Contract Standard (ODCS) v3.
- Ficha del producto: Open Data Product Standard (ODPS).

## Licencia

Código y documentación de este repositorio: [MIT](LICENSE). Los datos mantienen la licencia de cada fuente, indicada arriba.
