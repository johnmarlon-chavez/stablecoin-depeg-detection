# Verificación independiente de la capa de consumo

**Responsable:** Adriel Zumaeta Calderón
**Fecha:** 1 de diciembre de 2026
**Objeto revisado:** `data/consumo/` (modelo en estrella que usa el tablero), contrastado con `data/features.parquet` y `data/klines_clean/`
**Herramienta:** `aportes/adriel/verificar_consumo.py` (pandas; solo lectura, no reutiliza `src/capa_consumo.py`)

## 1. Por qué una segunda verificación

`src/capa_consumo.py` ya imprime sus propios controles (`benchmarks/resultados/consumo/validacion_consumo.log`), pero los calcula el mismo código que escribe las tablas y sobre el Parquet de HDFS. Esta verificación parte de lo que realmente consume el tablero, los CSV de `data/consumo/`, y los vuelve a contrastar con sus dos fuentes sin pasar por Spark. Si ambas verificaciones coinciden, el resultado ya no depende de un solo código.

## 2. Cómo reproducir

Desde la raíz del repositorio:

```bash
python aportes/adriel/verificar_consumo.py
```

El script no modifica ningún archivo del proyecto. Sus salidas quedan en `aportes/adriel/resultados_consumo/`:

| Archivo | Contenido |
|---|---|
| `chequeos_consumo.json` | Resultado de los 25 chequeos y conteos de resumen |
| `huecos_dim_tiempo.csv` | Tramos de horas con `tiene_dato = 0` en `dim_tiempo` |
| `consulta_prueba_recalculada.csv` | Consulta de prueba recalculada con pandas desde los CSV |
| `salida_consola.txt` | Salida completa de la última ejecución |

## 3. Resultado: 25 de 25 chequeos conformes

| Grupo | Chequeos | Resultado |
|---|---|---|
| Formato | Los 6 CSV en UTF-8 con BOM, como declara `data/consumo/README.md` | Conforme |
| Llaves primarias | Únicas y no nulas en la tabla de hechos y en las 4 dimensiones | Conforme (5/5) |
| Llaves foráneas | Sin huérfanos ni nulos en `id_tiempo`, `id_fuente`, `id_evento`, `id_severidad` | Conforme (4/4) |
| `dim_tiempo` | Calendario continuo de 17 520 horas; fecha, hora, mes, año, día y nombre del día coinciden con `id_tiempo`; `tiene_dato` coincide con la tabla de hechos | Conforme (3/3) |
| Medidas derivadas | `desviacion_paridad = \|close − 1\|`; severidad según umbrales 0.0011 y 0.0034; `en_alerta_o_estres` y `supera_1pct` coherentes | Conforme (4/4) |
| Episodios | `id_evento` coincide con las fechas de `dim_evento` | Conforme |
| Contra `features.parquet` | Mismas 17 172 horas; mismas medidas, fuente y severidad; `spread_btc_usdc_usdt` excluido | Conforme (4/4) |
| Contra `klines_clean` | Precio de cierre y volumen idénticos a la vela del símbolo de origen; el proxy BUSDUSDT solo aparece en horas sin USDCUSDT (decisión B.1) | Conforme (2/2) |
| Consulta de prueba | `consulta_prueba_horas_por_evento_fuente.csv` se reproduce exactamente desde los CSV | Conforme |

Los conteos coinciden con los de `validacion_consumo.log` y con la Tabla 17 y el texto de la sección 4.4 del informe:

| Medida | Verificación independiente | Log de `capa_consumo.py` / informe |
|---|---|---|
| Filas de hechos / `dim_tiempo` | 17 172 / 17 520 | 17 172 / 17 520 |
| Normal / alerta / estrés | 15 412 / 1 587 / 173 | 15 412 / 1 587 / 173 |
| Horas en alerta o estrés / sobre 1 % | 1 760 / 54 | 1 760 / 54 |
| Horas por episodio (Terra / FTX / SVB) | 241 / 241 / 179 | 241 / 241 / 179 |
| SVB en USDCUSDT: horas, % en alerta o estrés, sobre 1 %, desviación máx. | 155, 100 %, 46, 0.0872 | 155, 100 %, 46, 0.0872 |
| Fuera de episodio USDCUSDT: alerta o estrés | 1 161 + 31 = 1 192 de 13 128 (9.1 %) | 1 192 de 13 128 (9.1 %) |
| Fuera de episodio proxy: alerta o estrés | 144 de 3 383 (4.3 %) | 144 de 3 383 (4.3 %) |

## 4. Observaciones

Ninguna es un error de datos; son precisiones para el informe y el tablero.

**O1. Las horas sin dato confirman la verificación de octubre.** Los 348 huecos de `dim_tiempo` forman exactamente los mismos cuatro tramos que el hallazgo H1 de `reporte_verificacion.md`, calculado en octubre sobre `klines_clean` con otro script: 117 horas (26 al 30 de septiembre de 2022), 216 (1 al 9 de marzo de 2023), 14 (11 de marzo de 2023, 00:00 a 13:00 UTC) y 1 (24 de marzo de 2023, 13:00 UTC). Que dos verificaciones independientes, sobre capas distintas del pipeline, lleguen a los mismos tramos respalda que los huecos vienen de la fuente y no del procesamiento.

**O2. La ventana de cada episodio termina a las 00:00 del último día.** `dim_evento` registra, por ejemplo, Terra del 2022-05-07 al 2022-05-17, pero la tabla de hechos incluye del día 17 solo la hora 00:00 (de ahí las 241 horas = 10 días + 1 hora). Es la misma convención del notebook 03, así que es coherente, pero quien lea solo `dim_evento` o el tablero podría pensar que el día 17 entra completo. Conviene aclararlo en una nota de la Tabla 17 o en `data/consumo/README.md`.

**O3. La anticipación de 17 horas en SVB incluye 14 horas sin dato.** El indicador "Anticipación de la alerta" de la Tabla 18 (Terra 18, FTX 24 y SVB 17 horas) se reproduce exactamente. En Terra y FTX las alertas son continuas hasta el cruce del 1 %. En SVB, la primera alerta es el 10 de marzo a las 21:00 UTC (todavía con el proxy BUSDUSDT) y el primer cruce *observado* es el 11 a las 14:00, pero entre ambos solo hay 3 horas con dato: las 14 horas del 11 de marzo de 00:00 a 13:00 no existen en la fuente. El cruce real pudo ocurrir dentro de ese hueco. El informe ya dice "como máximo", lo cual es correcto; se recomienda explicar en el texto que ese máximo se debe al hueco.

**O4. El grano de la tabla de hechos es una fila por hora.** La sección 4.4 declara "una fila por hora y por fuente de precio". En los datos nunca hay dos fuentes en la misma hora (`id_tiempo` es único y el proxy solo cubre horas sin USDCUSDT), así que el grano efectivo es una fila por hora y la fuente es un atributo de esa hora. Así lo describe `data/consumo/README.md`. Se sugiere unificar la redacción.
