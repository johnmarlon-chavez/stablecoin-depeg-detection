# architecture/ — Arquitectura del sistema

`system_architecture.png` es el diagrama de la arquitectura: ingesta desde data.binance.vision, zonas raw y processed en HDFS, procesamiento con Spark sobre YARN, capa de consumo y tablero.

- **Línea continua** = flujo de datos implementado: capa por lotes, capa de velocidad (Pedido 16, `src/live_paridad.py`), capa de consumo y tablero.
- **Recuadro punteado** = zona de réplicas (`/datalake/benchmark/`): va aparte y solo sirve para medir el rendimiento; no alimenta la analítica.
- Los números 1 a 6 son los contratos entre capas (formato, ruta, esquema y clave).

Hay una copia en `informe/fig_arquitectura.png`. Si se actualiza el diagrama, hay que actualizar las dos.
