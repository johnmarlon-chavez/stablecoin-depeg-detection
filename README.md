# Deteccion temprana de perdida de paridad en stablecoins

Proyecto del curso **Big Data y Analitica de Datos** (UPAO, NRC 9770). Se procesan velas (klines) y operaciones agregadas (aggTrades) de Binance sobre un cluster Hadoop/YARN/Spark para detectar de forma temprana la perdida de paridad (depeg) de stablecoins en tres eventos: **Terra/UST (mayo 2022)**, **FTX (noviembre 2022)** y **SVB (marzo 2023)**.

## Indice

- [Inicio rapido](#inicio-rapido-reproducir-en-local-sin-cluster)
- [1. Requisitos](#1-requisitos)
- [2. Cluster](#2-cluster)
- [3. Estructura de carpetas](#3-estructura-de-carpetas)
- [4. Arquitectura del sistema](#4-arquitectura-del-sistema)
- [5. Orden de ejecucion](#5-orden-de-ejecucion)
- [5b. Tablero en vivo](#5b-tablero-en-vivo-pedido-16-capa-de-velocidad)
- [6. Rutas en HDFS](#6-rutas-en-hdfs)
- [7. Resultados](#7-resultados)
- [8. Datos de muestra](#8-datos-de-muestra)
- [9. Fuente y licencia de los datos](#9-fuente-y-licencia-de-los-datos)
- [10. Integrantes](#10-integrantes)

## Inicio rapido: reproducir en local (sin cluster)

Los notebooks 02 a 07 usan pandas y leen `data/klines_clean/` y `data/features.parquet`, que ya estan en el repositorio. Para revisar los resultados no hace falta HDFS, YARN ni Spark. Requiere Python 3.11 o superior.

```bash
git clone https://github.com/johnmarlon-chavez/stablecoin-depeg-detection.git
cd stablecoin-depeg-detection
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt pytest

# 1. Verificacion de calidad independiente (seccion 5.10)
python aportes/adriel/verificar_calidad.py

# 2. Notebooks en orden (seccion 5.6)
cd notebooks
for nb in 02_calidad_datos 03_eda 04_features 05_modelo_baseline 06_linea_base 07_validacion_fuga 06_benchmarks; do
  jupyter nbconvert --to notebook --execute $nb.ipynb --ExecutePreprocessor.timeout=-1 --output-dir /tmp/repro
done
cd ..

# 3. Pruebas de la capa de velocidad (Binance y HDFS simulados, sin red)
python -m pytest tests/test_live_paridad.py

# 4. Tablero (pestanas historicas)
cd tablero && python3 -m http.server 8080 --bind 127.0.0.1
```

Abrir http://127.0.0.1:8080/tablero_paridad_usdc.html. La pestana En vivo necesita `src/live_paridad.py` en marcha (seccion 5b).

Para correr el pipeline completo desde los datos crudos se necesita el cluster: secciones 1 a 6.

## 1. Requisitos

| Componente | Version |
|---|---|
| Java | 17 |
| Hadoop (HDFS + YARN) | 3.3.6 |
| Spark | 3.5.1 |
| Python | 3.11 |

Librerias de Python (se recomienda un entorno virtual; `requirements.txt` incluye `nbconvert`, con el que se ejecutan los notebooks):
```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
```

Para las pruebas de `tests/` instalar tambien pytest (no esta en `requirements.txt`): `pip install pytest`.

## 2. Cluster

- Master: VM Debian (2 vCPU, 3.8 GiB RAM) con NameNode, ResourceManager y DataNode.
- Worker: nodo de Andres Pagan (24 GB de RAM), registrado en YARN con 20 GB y 20 vcores.
- Los nodos se unen por Tailscale.
- Spark sobre YARN con 2 ejecutores de 4 GB y 2 nucleos cada uno (`--master yarn --deploy-mode client --num-executors 2 --executor-memory 4g --executor-cores 2`) y `spark.yarn.archive` apuntando a las librerias de Spark en HDFS (evita subirlas en cada ejecucion).
- Spark en modo local para los jobs pequenos: `--master 'local[*]' --driver-memory 2g`.
- Zona horaria de sesion de Spark: UTC en los jobs que la fijan (`ingest_aggtrades.py`, `aggtrades_hourly.py`, `capa_consumo.py`, `bench_aggtrades.py`, `replicate_aggtrades.py`). `quality.py` y `quality_opt.py` no la fijan y usan la del sistema (UTC-5); por eso las particiones `anio`/`mes` de `klines_clean` estan desplazadas 5 h (hay una particion `anio=2021`). Para filtrar por fecha, usar `open_time` (ver `data/README.md`).
- Particiones de shuffle: 8 en los jobs de aggTrades y de la capa de consumo.

### 2.1 Ejecucion en el cluster

- Todo lo que leen los ejecutores debe estar en HDFS o en la misma ruta en cada nodo.
- Entorno de Python comun en todos los nodos: `/opt/bigdata_env` (Python 3.11, numpy 2.4.6, pandas 3.0.5, pyarrow 25.0.1), declarado en `spark-defaults.conf`:

```
spark.pyspark.python          /opt/bigdata_env/bin/python
spark.pyspark.driver.python   /opt/bigdata_env/bin/python
```

- Configuracion de los trabajos: `--master yarn --deploy-mode client --num-executors 2 --executor-memory 4g --executor-cores 2`.
- Replicacion 2 en todo `/datalake` (con dos nodos no puede haber mas copias).
- En modo cliente, YARN marca `SUCCEEDED` aunque el trabajo falle en el driver: el resultado se verifica con el codigo de salida de `spark-submit`.

## 3. Estructura de carpetas

```
scripts/        descarga y carga de datos (download_klines.py, download_aggtrades.py, upload_aggtrades.sh) y servicio
                de la capa de velocidad (instalar_live_paridad.sh, live_paridad.service, live_paridad.env.example)
src/            jobs de Spark (quality.py, quality_opt.py, benchmark_join.py, ingest_aggtrades.py, aggtrades_hourly.py,
                capa_consumo.py, replicate_aggtrades.py, bench_aggtrades.py) y la capa de velocidad (live_paridad.py, no es de Spark)
notebooks/      01_ingesta, 02_calidad_datos, 03_eda, 04_features, 05_modelo_baseline, 05_modelo_definitivo (historico),
                06_linea_base, 07_validacion_fuga, 06_benchmarks
tablero/        tablero_paridad_usdc.html (tablero; la pestana En vivo lee en_vivo.json, que no se versiona)
tests/          pruebas de la capa de velocidad con Binance y HDFS simulados (test_live_paridad.py, fake_binance.py, fake_hdfs.sh)
benchmarks/     resultados de benchmarks (resultados/pedido5, escalabilidad, aggtrades, escalabilidad_aggtrades, consumo)
./              scripts de benchmark (run_pedido5.sh, bench_scale.sh, bench_local.sh, bench_opt.sh, bench_join.sh,
                run_escalabilidad_aggtrades.sh)
aportes/        aportes individuales (aportes/adriel: verificacion de calidad de klines_clean)
informe/        figuras del informe
architecture/   figura de arquitectura (system_architecture.png; copia en informe/fig_arquitectura.png)
data/sample/    muestras reales (100 filas por simbolo)
data/consumo/   CSV de la capa de consumo para el tablero (tabla de hechos y 4 dimensiones, mas la consulta de prueba)
data/           klines_clean y features.parquet usados por los notebooks
docs/           decisiones del equipo (decisiones_abiertas.md: proxy BUSD, decision B.1)
./              generadores de notebooks (build_notebook.py, build_features_notebook.py, build_modelo_notebook.py)
                y descargar_dataset.py (primera version del descargador; el vigente esta en scripts/)
```

Cada carpeta tiene su propio `README.md` que explica para que sirve y que contiene cada archivo.

## 4. Arquitectura del sistema
![Arquitectura del sistema](./architecture/system_architecture.png)

Linea continua = flujo de datos implementado: capa por lotes, capa de velocidad (Pedido 16, seccion 5b), capa de consumo y tablero. El unico recuadro punteado es la zona de replicas (`/datalake/benchmark/`), que esta aparte y es solo para medir rendimiento.

## 5. Orden de ejecucion

### 5.1 Descargar klines
```bash
python3 scripts/download_klines.py
# opciones: --solo-proxy  --solo-proxy-svb  --solo-proxy-btc  --solo-proxy-btc-svb  --solo-marzo
```
Los .zip se descargan a `zona_cruda/` y se extraen con `unzip`.

### 5.2 Cargar klines a HDFS
```bash
hdfs dfs -mkdir -p /datalake/raw/binance/klines
hdfs dfs -put -f zona_cruda/klines/* /datalake/raw/binance/klines/
```

### 5.3 Calidad y limpieza de klines
```bash
spark-submit --master yarn --deploy-mode client src/quality.py \
  --input hdfs:///datalake/raw/binance/klines \
  --output hdfs:///datalake/processed/binance/klines_clean
```
`src/quality_opt.py` es la version optimizada (ver encabezado del script).

### 5.4 Benchmarks de join y escalabilidad
```bash
spark-submit src/benchmark_join.py
bash run_pedido5.sh
bash bench_scale.sh <E>
bash bench_local.sh <orig|opt> <10|100|150|200>
```
Resultados en `benchmarks/resultados/`.

### 5.5 aggTrades de las ventanas de eventos
```bash
python3 scripts/download_aggtrades.py      # descarga, verifica SHA-256 y extrae
bash scripts/upload_aggtrades.sh           # sube a HDFS
spark-submit --master 'local[*]' --driver-memory 2g src/ingest_aggtrades.py
spark-submit --master 'local[*]' --driver-memory 2g src/aggtrades_hourly.py
```

### 5.6 Notebooks (orden de lectura)
`notebooks/01_ingesta` (con la variable `EJECUTAR_DESCARGA`, en `False` por defecto: no descarga ni sube nada; con `True` llama a los scripts de 5.1 y 5.5) -> `02_calidad_datos` -> `03_eda` -> `04_features` -> `05_modelo_baseline` -> `05_modelo_definitivo` (historico) -> `06_linea_base` -> `07_validacion_fuga`. `06_benchmarks` lee los resultados que ya estan en `benchmarks/resultados/` (broadcast frente a sort-merge, original frente a optimizada, escalabilidad local y de aggTrades) y los muestra en tablas y graficos; no vuelve a correr ningun benchmark.
Los notebooks 02 a 07 leen `data/klines_clean/` y `data/features.parquet`.

Para ejecutar un notebook desde la carpeta `notebooks/` (las rutas son relativas a ella), con el tiempo limite desactivado (por defecto `nbconvert` corta cada celda a los 30 s y los notebooks largos fallan):
```bash
cd notebooks
jupyter nbconvert --to notebook --execute <notebook>.ipynb --ExecutePreprocessor.timeout=-1 --output-dir /tmp/repro
cd ..
```

`05_modelo_definitivo` queda como **historico**: sus cifras se retiraron por la fuga de la brecha de arbitraje (`spread_btc_usdc_usdt` deriva de la etiqueta). La evaluacion vigente esta en `07_validacion_fuga`.

### 5.7 Linea base y validacion temporal
Ejecutar desde la carpeta `notebooks/` (las rutas son relativas a ella):
```bash
cd notebooks
jupyter nbconvert --to notebook --execute 06_linea_base.ipynb --output-dir /tmp/repro
jupyter nbconvert --to notebook --execute 07_validacion_fuga.ipynb --output-dir /tmp/repro
cd ..
```
Los resultados quedan en los notebooks ejecutados de `/tmp/repro/`.

### 5.8 Prueba de escalabilidad sobre aggTrades
```bash
spark-submit src/replicate_aggtrades.py --factor <2|3|5> --output hdfs:///datalake/benchmark/aggtrades_<N>x   # replicas de aggtrades_clean
bash run_escalabilidad_aggtrades.sh <local|cluster> <1|2|3|5> <repeticion 1..3>
```
Las replicas son datos sinteticos y solo existen en `/datalake/benchmark/`. Resultados en `benchmarks/resultados/escalabilidad_aggtrades/`. Se midieron 3 repeticiones de 1x y 2x (local y cluster) y una sola de 3x y 5x en el cluster; en local no se midio 3x ni 5x porque 2x ya falla por memoria. `config_inicial_1x/` guarda tres corridas de 1x en el cluster antes de usar `spark.yarn.archive`; no entran en las cifras.

### 5.9 Capa de consumo (modelo dimensional)
```bash
hdfs dfs -put -f data/features.parquet /datalake/processed/binance/features.parquet
spark-submit --master 'local[*]' src/capa_consumo.py \
  --features hdfs:///datalake/processed/binance/features.parquet \
  --salida hdfs:///datalake/processed/binance/consumo \
  --klines hdfs:///datalake/processed/binance/klines_clean \
  --csv-dir data/consumo
```
Escribe en modo `overwrite`: para repetir la prueba sin tocar la zona procesada, usar otra ruta en `--salida`; el script exige que contenga `/consumo` (por ejemplo `hdfs:///tmp/repro/consumo`, que luego se borra con `hdfs dfs -rm -r -skipTrash /tmp/repro`). Imprime las lineas `QC ...` de validacion y la consulta de prueba.

### 5.10 Verificacion de calidad (sin cluster)
```bash
python aportes/adriel/verificar_calidad.py
```
Revisa `data/klines_clean/` con pandas (esquema, nulos, duplicados, OHLC, huecos, particiones, proxy) y deja resultados en `aportes/adriel/resultados/`. Hallazgos en `aportes/adriel/reporte_verificacion.md`.

### 5.11 Informe
Las figuras del informe estan en `informe/`. `fig_matrices_confusion.png` y `fig_matrices_confusion_definitivo.png` corresponden a cifras **retiradas**; la figura vigente es `fig_matrices_validacion_temporal.png`.

### 5.12 Tablero
`tablero/tablero_paridad_usdc.html` tiene dos partes:

- **Pestanas historicas**: autocontenidas. Los datos van dentro del propio HTML y se generaron a partir de `data/consumo/` (tabla de hechos y dimensiones de la capa de consumo).
- **Pestana En vivo** (seccion 5b): cada 30 s lee `en_vivo.json` de la misma carpeta, que escribe `src/live_paridad.py`. Si el archivo no existe o el HTML se abre directamente con `file://`, esta pestana no muestra datos; las historicas funcionan igual.

El navegador no consulta HDFS, YARN ni JupyterLab. La unica referencia externa es la fuente tipografica de Google Fonts; sin red el navegador usa una fuente del sistema. SHA-256 del archivo: `d8ad324cf55df898be2c22b9c65b7ce9adc52d99b493aaf23ece1c289582127c`.

Para verlo en local o publicarlo (solo la carpeta `tablero/`, **nunca la raiz del repositorio**, y solo el puerto 8080; no se expone 9870, 8088 ni 8888):
```bash
cd tablero
python3 -m http.server 8080 --bind 127.0.0.1
ngrok http 8080     # en otra terminal
```
Local: http://127.0.0.1:8080/tablero_paridad_usdc.html. La URL publica que muestra ngrok es temporal y se cierra con Ctrl+C.

## 5b. Tablero en vivo (Pedido 16, capa de velocidad)

`src/live_paridad.py` lee datos publicos de Binance Spot (sin API key ni cuenta): REST `/api/v3/klines` al arrancar y para rellenar huecos, y WebSocket de velas de USDCUSDT (1 m y 1 h) y BTCUSDT (1 h). Aplica las mismas reglas por umbrales del pipeline por lotes (alerta 0.0011, estres 0.0034, referencia 1 % = 0.01; no se cambian) y reescribe de forma atomica `tablero/en_vivo.json`. El tablero lo lee desde la pestana **En vivo** cada 30 s; las pestanas historicas no cambian. El navegador no accede a HDFS, YARN ni JupyterLab.

- **Nivel oficial** = ultima hora cerrada. La hora en curso se muestra como *provisional*.
- **Nivel esperado, hora siguiente** = persistencia del nivel de la ultima hora cerrada, segun la regla por umbrales validada; no anticipa el inicio de un episodio. No se usa ningun modelo aprendido.
- **Sin datos**: si pasan mas de 3 minutos (`LIVE_STALE_SECS`) sin ningun mensaje ni respuesta REST, `estado_stream` pasa a `sin_datos` y el tablero muestra un aviso. Al volver la red se reconecta (espera 1 a 30 s, alterna a `data-stream.binance.vision`) y se rellenan los huecos por REST.
- **Buffer local** `~/live_buffer/` (no se versiona): CSV por dia y simbolo. Tras un reinicio se recupera sin duplicar velas.
- **Carga diaria a HDFS** (un archivo por dia y simbolo, nunca uno por minuto, replicacion 2, reintento cada 10 min si falla), despues del cierre del dia UTC:
  - `/datalake/raw/binance/live/klines_1m/fecha=AAAA-MM-DD/USDCUSDT.csv`
  - `/datalake/raw/binance/live/klines_1h/fecha=AAAA-MM-DD/{USDCUSDT,BTCUSDT}.csv`
  - `/datalake/processed/binance/live/paridad_hora/anio=AAAA/mes=M/paridad_AAAA-MM-DD.parquet`

  No se toca `/datalake/processed/binance/` existente.

Puesta en marcha (en la maquina del cluster, tras `git pull`):

```bash
/opt/bigdata_env/bin/pip install -r requirements.txt     # agrega websockets
/opt/bigdata_env/bin/python src/live_paridad.py --probar # verifica la API: imprime las 2 ultimas horas
sudo bash scripts/instalar_live_paridad.sh               # instala y arranca el servicio systemd
systemctl status live_paridad; tail -50 ~/live_paridad.log
```

Ajusta `HADOOP_HOME`, `JAVA_HOME` y `PATH` en `/etc/default/live_paridad` (plantilla: `scripts/live_paridad.env.example`). Pruebas sin red: `python -m pytest tests/test_live_paridad.py` (Binance y HDFS simulados).

## 6. Rutas en HDFS

```
/datalake/raw/binance/klines/<SIMBOLO>/
/datalake/raw/binance/aggtrades/<SIMBOLO>/*.zip   y   .../csv/*.csv
/datalake/processed/binance/klines_clean
/datalake/processed/binance/aggtrades_clean       (particionado simbolo/anio/mes)
/datalake/processed/binance/aggtrades_hourly
/datalake/processed/binance/aggtrades_klines_join
/datalake/processed/binance/consumo/              (fact_paridad_hora, dim_tiempo, dim_fuente, dim_evento, dim_severidad)
/datalake/benchmark/                              (replicas sinteticas de aggTrades, solo para medir rendimiento)
```

## 7. Resultados

- aggTrades: 14 archivos diarios, 7,965,158 registros, 0 violaciones de calidad, resumen horario de 322 horas y cruce 322/322 con klines.
- Hueco real: USDCUSDT 2023-03-11 00:00-13:00 UTC sin operaciones.
- Linea base (`06_linea_base`): la desviacion de 1 % se alcanza 18 h despues de la primera alerta en Terra, 24 h en FTX y 17 h en SVB (como maximo).
- Validacion temporal (`07_validacion_fuga`): F1 macro promedio entre eventos: persistencia 0.943, random forest + SMOTE 0.533, regresion logistica 0.301, clase mayoritaria 0.161. Sistema adoptado: alerta por umbrales.
- Escalabilidad aggTrades: la maquina sola falla en 2x; el cluster llega hasta 5x en ~75 s.
- Capa de consumo: 17,172 filas en `fact_paridad_hora`, 0 duplicados, 0 huerfanos (15,412 normal, 1,587 alerta, 173 estres).
- Logs y tablas en `benchmarks/resultados/`.

## 8. Datos de muestra

`data/sample/` contiene las primeras 100 filas reales de klines y aggTrades. Los datos completos no se versionan.

## 9. Fuente y licencia de los datos

Datos publicos de Binance (https://data.binance.vision), publicados bajo licencia **MIT**.

Entre 2022-09-27 y 2023-03-10 Binance no publico datos de USDCUSDT ni BTCUSDC, por la conversion automatica de saldos USDC a BUSD de septiembre de 2022. En ese tramo, que incluye el colapso de FTX y el dia del colapso de SVB, se usan los pares BUSD (BUSDUSDT y BTCBUSD) como proxy, tambien descargados de Binance. Detalle en `docs/decisiones_abiertas.md`.

## 10. Integrantes

- John Marlon Chavez Vargas - ingenieria de datos
- Andres Antonio Pagan Roncall - analisis y modelado
- Juan Carlos Vilca Jimenez - coordinacion (`aportes/juancarlos/`)
- Adriel Augusto Zumaeta Calderon - calidad y documentacion (`aportes/adriel/`)
