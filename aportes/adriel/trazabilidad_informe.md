# Matriz de trazabilidad informe ↔ repositorio

**Responsable:** Adriel Zumaeta Calderón (Coordinación, semanas 8 a 14)
**Fecha:** 1 de diciembre de 2026
**Versión del informe revisada:** `Guía y Estructura del Proyecto Integrador Big Data y Analítica de Datos.docx` (26-nov-2026)
**Versión del repositorio:** `main` en el commit `f991ef7` (30-nov-2026)

## Propósito

Responder, sección por sección, a una pregunta del Anexo B del informe: *¿las métricas del informe coinciden con las que produce el código del repositorio?* Para cada sección se indica qué la respalda en el repo y si se comprobó. Es un documento de revisión: no modifica el informe ni el código, solo deja constancia de lo verificado.

**Leyenda**

| Estado | Significado |
|---|---|
| ✅ Recalculado | Las cifras del informe se recalcularon desde los datos del repo y coinciden |
| 🔗 Respaldado | La evidencia existe en el repo y coincide con lo citado, sin recalcular las cifras |
| 📝 Texto | Sección conceptual o de gestión; no requiere artefacto en el repo |
| ⚠️ Ajuste | Hay una diferencia o falta algo; ver la columna de observaciones |

## 1. Archivos citados en el informe

Se extrajeron del informe todas las rutas de archivos citadas (scripts, notebooks, figuras, tablero) y se buscaron en el repo. **Las 35 rutas existen.** Entre ellas: los 9 notebooks de la sección 7.1, los scripts de `src/` y `scripts/`, las 7 figuras enlazadas a `informe/` y `tablero/tablero_paridad_usdc.html`.

## 2. Matriz por sección

| Sección | Evidencia en el repositorio | Estado | Observaciones |
|---|---|---|---|
| 0.1–0.4 Gestión del equipo | Historial de commits; `aportes/` | 📝 Texto | Los roles de las Tablas 1 y 2 coinciden con los aportes de cada integrante en `aportes/` |
| 1.1–1.3 Empresa y problema | — | 📝 Texto | |
| 1.4 Línea base del negocio | `notebooks/06_linea_base.ipynb`, `informe/fig_linea_base.png` | 🔗 Respaldado | |
| 1.5–1.7 Objetivos, alcance, justificación | — | 📝 Texto | Figuras 4 a 8 son de fuentes externas |
| 2.1 Arquitectura | `architecture/system_architecture.png`, `informe/fig_arquitectura.png` | 🔗 Respaldado | Actualizada el 30-nov con la capa de velocidad |
| 2.2–2.4 Calidad del diseño, sustitución, stack | `requirements.txt`, README §1–2 | 🔗 Respaldado | |
| 3.1 Fuentes y procedencia | `scripts/download_klines.py`, `scripts/download_aggtrades.py`, `data/sample/` | 🔗 Respaldado | |
| 3.2 Ingesta y data lake | `notebooks/01_ingesta.ipynb`, README §6 (rutas HDFS) | 🔗 Respaldado | |
| 3.3 Procesamiento y limpieza | `src/quality.py`, `src/ingest_aggtrades.py`, `src/aggtrades_hourly.py`, `data/features.parquet` | ✅ Recalculado | SVB: 241 − 48 (8 y 9 de marzo) − 14 (11 de marzo) = 179 horas con paridad, igual a la tabla de hechos. Las 163 horas del conjunto de modelado dependen además de la brecha de arbitraje, que no se recalculó |
| 3.4 Control de calidad | `aportes/adriel/verificar_calidad.py`, `aportes/adriel/reporte_verificacion.md`, `notebooks/02_calidad_datos.ipynb` | ⚠️ Ajuste | 51 919 registros, 0 duplicados, 0 rechazos y los 7 huecos (3 995, 3 939, 216, 216 y 1 × 3) coinciden. El texto sigue llamando "hallazgo abierto" al hueco del 24-mar-2023, que ya está explicado por la vela truncada a las 12:39, y dice "entre el 28 de febrero y el 10 de marzo" para el tramo del 1 al 9 de marzo. La propuesta `aportes/adriel/seccion_3_4.md` (octubre) aún no se incorporó al informe |
| 3.5 Almacenamiento | `data/klines_clean/` (Parquet particionado `simbolo/anio/mes`) | ⚠️ Ajuste | Estructura correcta. Las particiones `anio/mes` se calcularon en UTC−5 (hallazgo H3 de `reporte_verificacion.md`): las 5 primeras horas de cada mes quedan en la partición del mes anterior. No afecta al EDA ni al modelo. `src/quality.py` sigue sin fijar `spark.sql.session.timeZone=UTC` |
| 3.6 Optimización (broadcast join) | `src/benchmark_join.py`, `benchmarks/resultados/pedido2_*.log`, `informe/fig_broadcast_join.png` | 🔗 Respaldado | |
| 3.7 Escalabilidad | `benchmarks/resultados/escalabilidad/`, `benchmarks/resultados/pedido5/`, `benchmarks/resultados/escalabilidad_aggtrades/`, `informe/fig_escalabilidad_aggtrades_*.png` | ⚠️ Ajuste | Máquina sola recalculada desde los resúmenes: 10x = 235.6 + 80.2 = 315.9 s y 100x = 934.3 + 472.9 = 1 407.2 s, iguales al informe. Las Figuras 18 y 19 están en `informe/`, pero **las Figuras 16 y 17 (escalabilidad de klines) no tienen archivo en el repo**, aunque sus datos sí están en `benchmarks/resultados/escalabilidad/` |
| 3.8 Seguridad | — | 📝 Texto | |
| 4.1 EDA | `notebooks/03_eda.ipynb`, `informe/fig_serie_paridad.png`, `fig_umbrales_severidad.png`, `fig_volumen_comparacion.png`, `fig_huecos_tiempo.png` | 🔗 Respaldado | |
| 4.2 Modelo base | `notebooks/05_modelo_baseline.ipynb`, `notebooks/07_validacion_fuga.ipynb` | 🔗 Respaldado | README aclara que `fig_matrices_confusion.png` corresponde a cifras retiradas |
| 4.3 Modelo definitivo | `notebooks/05_modelo_definitivo.ipynb`, `notebooks/07_validacion_fuga.ipynb`, `informe/fig_matrices_validacion_temporal.png` | 🔗 Respaldado | Figura vigente: `fig_matrices_validacion_temporal.png` |
| 4.4 Modelo dimensional y consumo | `src/capa_consumo.py`, `data/consumo/`, `benchmarks/resultados/consumo/validacion_consumo.log`, `aportes/adriel/verificar_consumo.py` | ✅ Recalculado | Tablas 17 y 18 y todas las cifras del texto se reproducen (25/25 chequeos; ver `reporte_capa_consumo.md`). Precisiones: grano efectivo de una fila por hora (O4) y la anticipación de 17 h en SVB incluye 14 h sin dato (O3) |
| 4.4 Tablero | `tablero/tablero_paridad_usdc.html`, `tablero/README.md` | 🔗 Respaldado | |
| 5.1–5.5 Ética, privacidad y gobierno | `docs/decisiones_abiertas.md`, `data/consumo/README.md` | 📝 Texto | 5.2 (linaje) se apoya en la trazabilidad de esta matriz |
| 6.1 Trazabilidad del valor | Indicadores de la Tabla 18 sobre `data/consumo/` | ✅ Recalculado | Anticipación Terra 18 h, FTX 24 h, SVB 17 h (como máximo) |
| 6.2–6.4 Conclusiones, recomendaciones, trabajo futuro | `src/live_paridad.py`, `tests/test_live_paridad.py` (capa de velocidad, base del trabajo futuro) | 📝 Texto | |
| 7.1 Repositorio | Estructura de carpetas y README | 🔗 Respaldado | Las 35 rutas citadas existen |
| 7.2–7.3, Anexo A | — | 📝 Texto | |
| 7.4 Evidencias de ejecución | `benchmarks/resultados/`, logs de `src/` | 🔗 Respaldado | Figuras 35–37 son capturas del clúster |
