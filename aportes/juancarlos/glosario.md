# Glosario del proyecto – Stablecoin Depeg Detection

**Responsable:** Juan Carlos Vilca Jimenez
**Curso:** Big Data y Analítica de Datos – UPAO

Términos usados en el informe, el código y el tablero, con el archivo del repositorio donde se definen o se usan.

## Problema y eventos

| Término | Significado | Dónde se usa |
|---|---|---|
| Stablecoin | Criptoactivo diseñado para valer 1 dólar (USDC, USDT, BUSD). | Todo el proyecto |
| Depeg / pérdida de paridad | Cuando el precio de una stablecoin se aleja de 1.0. | Todo el proyecto |
| Terra/UST | Colapso de mayo de 2022 (falla algorítmica). | `notebooks/06_linea_base`, `07_validacion_fuga` |
| FTX | Colapso de noviembre de 2022 (falla de un exchange). | `notebooks/06_linea_base`, `07_validacion_fuga` |
| SVB | Colapso de marzo de 2023 (falla bancaria que afectó las reservas de USDC). | `notebooks/06_linea_base`, `07_validacion_fuga` |

## Variables y niveles

| Término | Significado | Dónde se usa |
|---|---|---|
| `desviacion_paridad` | Distancia del precio a la paridad: `abs(close - 1.0)`. | `notebooks/04_features`, `src/capa_consumo.py` |
| Normal | `desviacion_paridad` menor a 0.0011. | `src/capa_consumo.py`, `src/live_paridad.py` |
| Alerta | `desviacion_paridad` desde 0.0011. | `src/capa_consumo.py`, `src/live_paridad.py` |
| Estrés | `desviacion_paridad` desde 0.0034. | `src/capa_consumo.py`, `src/live_paridad.py` |
| Umbrales | Se derivan de percentiles de la distribución histórica, no de valores arbitrarios. | `notebooks/04_features` |
| Referencia de 1 % | Desviación de 0.01, usada para medir cuánto se adelanta la alerta. | `notebooks/06_linea_base` |

## Datos

| Término | Significado | Dónde se usa |
|---|---|---|
| Klines | Velas OHLC (apertura, máximo, mínimo, cierre) por hora publicadas por Binance. | `scripts/download_klines.py`, `src/quality.py` |
| aggTrades | Operaciones agregadas de Binance, usadas en las ventanas de los eventos. | `scripts/download_aggtrades.py`, `src/ingest_aggtrades.py` |
| Proxy BUSD | Entre el 27-09-2022 y el 10-03-2023 Binance no publicó pares USDC; en ese tramo se usan BUSDUSDT (por USDCUSDT) y BTCBUSD (por BTCUSDC). | `docs/decisiones_abiertas.md` (B.1 y B.2) |
| `fuente_paridad` / `fuente_btc_usdc` | Columnas que indican si cada fila viene del par original o del proxy. | `data/klines_clean/` |
| Datos de muestra | Primeras 100 filas reales por símbolo, para revisar sin el conjunto completo. | `data/sample/` |

## Arquitectura

| Término | Significado | Dónde se usa |
|---|---|---|
| Data Lake | Almacenamiento en HDFS separado por zonas. | `README.md` (sección 6) |
| Zona cruda | Datos tal como se descargan: `/datalake/raw/`. | `README.md` (sección 6) |
| Zona procesada | Datos limpios y transformados: `/datalake/processed/`. | `README.md` (sección 6) |
| Capa por lotes | Procesamiento histórico con Spark sobre YARN. | `src/` |
| Capa de velocidad | Lectura en vivo de Binance por WebSocket y clasificación con los mismos umbrales. | `src/live_paridad.py` |
| Capa de consumo | Modelo en estrella para el tablero: `fact_paridad_hora` y las dimensiones tiempo, fuente, evento y severidad. | `src/capa_consumo.py`, `data/consumo/` |
| Broadcast join / sort-merge join | Dos estrategias de unión en Spark comparadas en los benchmarks. | `src/benchmark_join.py`, `benchmarks/resultados/` |
| Réplicas de escalabilidad | Copias de los datos reales (2x, 3x, 5x) solo para medir rendimiento; no entran al análisis ni al modelo. | `/datalake/benchmark/`, `src/replicate_aggtrades.py` |

## Evaluación

| Término | Significado | Dónde se usa |
|---|---|---|
| Línea base | Horas entre la primera alerta y la desviación de 1 %: hasta 18 h en Terra, 24 h en FTX y 17 h en SVB. | `notebooks/06_linea_base` |
| Persistencia | Predice que la próxima hora tendrá el mismo nivel que la última hora cerrada. | `notebooks/07_validacion_fuga`, `src/live_paridad.py` |
| Fuga de información | `spread_btc_usdc_usdt` deriva de la etiqueta, por eso se retiraron las cifras de `05_modelo_definitivo`. | `notebooks/07_validacion_fuga` |
| Validación temporal | Evaluación entre eventos; F1 macro promedio: persistencia 0.943, random forest + SMOTE 0.533, regresión logística 0.301. | `notebooks/07_validacion_fuga` |
