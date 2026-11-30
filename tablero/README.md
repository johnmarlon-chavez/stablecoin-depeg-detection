# tablero/ — Tablero de paridad USDC

`tablero_paridad_usdc.html` es el tablero de riesgo de paridad USDC del proyecto: una página **autocontenida** con los indicadores de la serie horaria (por ejemplo, horas en alerta o estrés, anticipación de la alerta, calidad del dato y alertas fuera de los episodios).

- **Pestañas históricas**: los datos van dentro del propio HTML y se generaron a partir de [`data/consumo/`](../data/consumo/README.md), la salida de `src/capa_consumo.py`.
- **Pestaña En vivo** (Pedido 16): cada 30 s lee `en_vivo.json` de esta misma carpeta. Lo escribe `src/live_paridad.py` y no se versiona (está en `.gitignore`). Sin ese archivo, la pestaña muestra un aviso y las históricas siguen funcionando.
- El navegador no consulta HDFS, YARN ni JupyterLab. La única referencia externa es la fuente tipográfica de Google Fonts.
- Las pestañas históricas se ven abriendo el archivo en el navegador. La pestaña En vivo necesita que se sirva **solo esta carpeta** por HTTP (con `file://` el navegador bloquea la lectura de `en_vivo.json`):

```bash
cd tablero
python3 -m http.server 8080 --bind 127.0.0.1
# http://127.0.0.1:8080/tablero_paridad_usdc.html
```

Las instrucciones para publicarlo temporalmente con ngrok y el SHA-256 del archivo están en la sección 5.12 del [README principal](../README.md). Si se edita el HTML, hay que actualizar ese SHA-256.
