# data-product-ai-market

Producto de datos sobre el uso de la IA en las empresas españolas por tamaño, sector y comunidad autónoma, construido con datos abiertos: Eurostat (uso de las TIC en las empresas), el Directorio Central de Empresas del INE (DIRCE) y la encuesta TIC del INE. [English version](README.md).

## Qué responde

- Cuántas empresas usan IA por tramo de tamaño (de 10 a 49, de 50 a 249, y 250 o más empleados).
- Qué sectores usan más y menos la IA.
- Cómo está cada comunidad frente al total de España.
- A qué distancia está España de la media de la UE, por tamaño y por sector.

## Cómo se construye

Producto independiente: su propio repositorio, su propio esquema en Databricks (`data_product_ai_market`) y sus propios permisos. Las reglas comunes (nombres, glosario, códigos de referencia, esquemas de contratos) vienen de [manymetrics-standards](https://github.com/manymetrics-ai/manymetrics-standards), en la versión v1.0.0 fijada en `standards.lock.yaml`; la CI comprueba que las copias locales coinciden.

| Carpeta | Contenido |
|---|---|
| `00_policies/`, `01_glossary/` | Copias de la versión fijada de manymetrics-standards |
| `10_product/ai_market/` | Fuentes, contratos, pipelines y controles |
| `tests/` | Pruebas de los lectores de fuentes y de la limpieza, que ejecuta la CI |
| `90_deploy/` | Bundle de Databricks |

## Fuentes (Bronze)

| Fuente | Contenido | Formato | Tamaño por descarga |
|---|---|---|---|
| Eurostat `isoc_eb_ai` | Uso de IA por tramo de tamaño, España y UE-27 | JSON-stat | ~36 KB |
| Eurostat `isoc_eb_ain2` | Uso de IA por actividad económica, España y UE-27 | JSON-stat | ~233 KB |
| INE DIRCE, tabla 39372 | Empresas por comunidad, tramo de asalariados y grupo CNAE | JSON (API del INE) | ~58 MB |
| INE encuesta TIC por comunidad, tabla 82404 | Uso de IA por comunidad y agrupación de actividad, empresas de 10 o más empleados | CSV | ~373 KB |
| INE encuesta TIC por tamaño, tabla 82382 | Uso de IA por agrupación de actividad y tramo de tamaño, nacional | CSV | ~531 KB |

El trabajo `ai_market_ingest` descarga cada fichero en el volumen landing, escribe sus filas y un manifiesto, refresca el pipeline `ai_market_bronze` (control de calidad con las reglas de los contratos de fuente: las filas que pasan van a `bronze_*` y el resto a `quarantine_*`) y borra las descargas superadas.

Este repositorio contiene el código de carga de los datos abiertos y la metodología. Las estimaciones que salen de cruzar tablas se marcan como estimaciones y dicen qué suponen. Las cifras de Eurostat se usan para comparar con la UE y las del INE para la foto más reciente de España; nunca se combinan en una misma cifra.

Estado: en construcción. Prototipo con estadísticas públicas agregadas; no es una estadística oficial.
