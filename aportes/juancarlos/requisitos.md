# Documento de coordinación – Stablecoin Depeg Detection

**Responsable:** Juan Carlos Vilca Jimenez (Coordinación, semanas 2 a 7)
**Curso:** Big Data y Analítica de Datos – UPAO
**Fecha de actualización:** 02/12/2026

## 1. Equipo y roles (semanas 2 a 7)

| Integrante | Rol |
|---|---|
| Vilca | Coordinación |
| Zumaeta | Calidad y documentación |
| Chávez | Ingeniería de datos |
| Pagán | Análisis y modelado |

Desde la Semana 8, con la rotación de roles, la coordinación pasó a Adriel Zumaeta (ver `aportes/adriel/trazabilidad_informe.md`).

## 2. Cronograma de entregables

| Semana | Entregable planificado | Sección del informe | Responsable | Estado |
|---|---|---|---|---|
| 2 | Empresa confirmada, problema de negocio definido con línea base cuantificada; Ruta A declarada | 1.2 – 1.6 | Vilca / Zumaeta | Cerrado |
| 3 | Ficha de procedencia de las fuentes de datos; diseño inicial de arquitectura | 3.1 / 2.1 | Chávez / Pagán | Cerrado |
| 4 | Entorno de trabajo operativo (HDFS/YARN/Spark/JupyterLab); ingesta a zona cruda | 3.2 | Chávez | Cerrado |
| 5 | Procesamiento y limpieza; integración de fuentes mediante unión | 3.3 | Chávez | Cerrado |
| 6 | Control de calidad; almacenamiento en zona procesada; EDA (4.1) y modelo base (4.2) cerrados; informe consolidado para revisión | 3.4, 3.5, 4.1, 4.2 | Zumaeta / Chávez | Cerrado |
| 7 | **Hito 1 — Exposición y sustentación individual** (se presenta lo cerrado en la Semana 6) | 0–3, 4.1, 4.2 | Todo el equipo | Cerrado |
| 8 | Retroalimentación del Hito 1 incorporada; rotación de roles | — | Todo el equipo | Cerrado |

## 3. Funciones de coordinación (semanas 2 a 7)

- Definir el problema de negocio y la línea base junto con Calidad (Semana 2).
- Armar y mantener el cronograma, y asignar responsables por sección del informe.
- Hacer seguimiento semanal del avance y de los entregables de cada integrante.
- Consolidar el informe para revisión (Semana 6) y preparar al equipo para el Hito 1.
- Organizar el repositorio de aportes por integrante (`aportes/<nombre>/`).

## 4. Acuerdos del equipo

- Cada integrante sube su aporte real a `aportes/<nombre>/` con al menos un commit propio en `main`.
- En la Semana 7 no se agrega entregable técnico nuevo: se sustenta lo cerrado en la Semana 6.
- La retroalimentación del Hito 1 se incorpora en la Semana 8, junto con la rotación de roles.
- Los aportes de documentación se integran a `main` mediante Pull Request, con el formato de commits de `aportes/juancarlos/guia_contribucion.md`.

## 5. Avance registrado en el repositorio (desde la Semana 8)

Tomado del historial de commits de `main`.

| Fecha | Entregable | Responsable | Evidencia en el repositorio |
|---|---|---|---|
| 03–04/11/2026 | Pedido 9: réplicas y prueba de escalabilidad sobre aggTrades; verificación de fuga y validación temporal | Chávez | `src/replicate_aggtrades.py`, `benchmarks/resultados/escalabilidad_aggtrades/`, `notebooks/07_validacion_fuga.ipynb` |
| 04/11/2026 | Pedido 10: capa de consumo (modelo en estrella) y CSV para el tablero | Chávez | `src/capa_consumo.py`, `data/consumo/` |
| 11/11/2026 | Pedido 11: figura de arquitectura actualizada y README | Chávez | `architecture/system_architecture.png`, `README.md` |
| 18/11/2026 | Pedidos 13 y 15: notebooks de ingesta y benchmarks; README alineado con la ejecución en el clúster | Chávez | `notebooks/01_ingesta.ipynb`, `notebooks/06_benchmarks.ipynb`, `README.md` |
| 18/11/2026 | README por carpeta y documentación en scripts y notebooks | Pagán | `*/README.md` |
| 28/11/2026 | Pedido 16: capa de velocidad, pestaña En vivo del tablero y pruebas | Chávez | `src/live_paridad.py`, `tablero/`, `tests/` |
| 30/11/2026 | Diagrama de arquitectura con la capa de velocidad | Pagán | `architecture/system_architecture.png` |
| 01/12/2026 | Verificación independiente de la capa de consumo; matriz de trazabilidad informe ↔ repositorio | Zumaeta | `aportes/adriel/verificar_consumo.py`, `aportes/adriel/trazabilidad_informe.md` |
| 02/12/2026 | Glosario, guía de contribución, diagrama de flujo del pipeline y mejoras del README (inicio rápido, índice, proxy BUSD) | Vilca | `aportes/juancarlos/`, `README.md` (Pull Request #1) |
