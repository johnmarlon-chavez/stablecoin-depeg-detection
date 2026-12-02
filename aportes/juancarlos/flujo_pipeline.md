# Flujo del pipeline – Stablecoin Depeg Detection

**Responsable:** Juan Carlos Vilca Jimenez
**Curso:** Big Data y Analítica de Datos – UPAO

Recorrido de los datos desde Binance hasta el tablero, con el script o notebook de cada paso y la ruta donde queda el resultado. Complementa la figura de arquitectura (`architecture/system_architecture.png`): aquí se ve qué archivo del repositorio ejecuta cada etapa.

## Diagrama

```mermaid
flowchart TD
    BV["Binance<br/>data.binance.vision"]
    API["Binance Spot<br/>REST y WebSocket"]

    subgraph LOTES["Capa por lotes"]
        DK["scripts/download_klines.py"]
        DA["scripts/download_aggtrades.py<br/>scripts/upload_aggtrades.sh"]
        RK[("/datalake/raw/binance/klines")]
        RA[("/datalake/raw/binance/aggtrades")]
        Q["src/quality.py"]
        KC[("/datalake/processed/binance/klines_clean")]
        IA["src/ingest_aggtrades.py"]
        AC[("/datalake/processed/binance/aggtrades_clean")]
        AH["src/aggtrades_hourly.py"]
        AJ[("aggtrades_hourly<br/>aggtrades_klines_join")]
    end

    subgraph ANALISIS["Analisis y modelo"]
        NB["notebooks 02 a 04<br/>calidad, EDA, features"]
        FP[("data/features.parquet")]
        EV["notebooks 06 y 07<br/>linea base y validacion temporal"]
    end

    subgraph CONSUMO["Capa de consumo"]
        CC["src/capa_consumo.py"]
        CO[("/datalake/processed/binance/consumo<br/>data/consumo/*.csv")]
    end

    subgraph VELOCIDAD["Capa de velocidad"]
        LP["src/live_paridad.py"]
        LB[("~/live_buffer")]
        LH[("/datalake/raw/binance/live<br/>/datalake/processed/binance/live")]
        EJ[("tablero/en_vivo.json")]
    end

    TB["tablero/tablero_paridad_usdc.html<br/>pestanas historicas y En vivo"]

    BV --> DK --> RK --> Q --> KC
    BV --> DA --> RA --> IA --> AC --> AH --> AJ
    KC --> AH
    KC --> NB --> FP --> EV
    FP --> CC
    KC --> CC
    CC --> CO --> TB
    API --> LP
    LP --> LB --> LH
    LP --> EJ --> TB

    BM[("/datalake/benchmark<br/>replicas solo para rendimiento")]
    AC -.-> BM
```

Rectángulos: scripts o notebooks. Cilindros: datos almacenados. La línea punteada lleva a las réplicas de escalabilidad, que solo sirven para medir rendimiento y no alimentan el análisis ni el modelo.

## Etapas

| # | Etapa | Script o notebook | Entrada | Salida |
|---|---|---|---|---|
| 1 | Descarga de klines | `scripts/download_klines.py` | data.binance.vision | `zona_cruda/` → `/datalake/raw/binance/klines` |
| 2 | Calidad y limpieza de klines | `src/quality.py` | `/datalake/raw/binance/klines` | `/datalake/processed/binance/klines_clean` |
| 3 | Descarga y carga de aggTrades | `scripts/download_aggtrades.py`, `scripts/upload_aggtrades.sh` | data.binance.vision | `/datalake/raw/binance/aggtrades` |
| 4 | Limpieza de aggTrades | `src/ingest_aggtrades.py` | `/datalake/raw/binance/aggtrades` | `/datalake/processed/binance/aggtrades_clean` |
| 5 | Resumen horario y cruce con klines | `src/aggtrades_hourly.py` | `aggtrades_clean`, `klines_clean` | `aggtrades_hourly`, `aggtrades_klines_join` |
| 6 | Calidad, EDA y features | `notebooks/02` a `04` | `data/klines_clean/` | `data/features.parquet` |
| 7 | Línea base y validación temporal | `notebooks/06_linea_base`, `07_validacion_fuga` | `data/features.parquet` | Resultados en los notebooks |
| 8 | Capa de consumo (modelo en estrella) | `src/capa_consumo.py` | `features.parquet`, `klines_clean` | `/datalake/processed/binance/consumo`, `data/consumo/*.csv` |
| 9 | Tablero, pestañas históricas | `tablero/tablero_paridad_usdc.html` | `data/consumo/` | Vista en el navegador |
| 10 | Capa de velocidad | `src/live_paridad.py` | Binance Spot (REST y WebSocket) | `tablero/en_vivo.json`, `~/live_buffer`, carga diaria a `/datalake/.../live` |
| — | Escalabilidad | `src/replicate_aggtrades.py` | `aggtrades_clean` | `/datalake/benchmark/` |

Los comandos exactos de cada etapa están en la sección 5 del `README.md` principal.
