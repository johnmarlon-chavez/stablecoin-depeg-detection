#!/usr/bin/env python3
"""
Pedido 16 - Capa de velocidad: nivel de riesgo de paridad de USDC con datos reales de Binance, en vivo.

Que hace (solo datos publicos de mercado de Binance Spot, sin cuenta ni API key):
  1. Al arrancar (y tras cada reconexion) carga por REST las velas recientes y rellena los huecos.
  2. Escucha por WebSocket las velas de USDCUSDT (1 minuto y 1 hora) y de BTCUSDT (1 hora).
  3. Aplica las mismas reglas del pipeline por lotes (umbrales de src/capa_consumo.py, no se cambian).
  4. Reescribe de forma atomica tablero/en_vivo.json con el estado actual y las ultimas 48 horas.
  5. Guarda las velas cerradas en un buffer local (~/live_buffer) y, al cerrar cada dia UTC, sube a HDFS:
       /datalake/raw/binance/live/klines_1m/fecha=AAAA-MM-DD/USDCUSDT.csv
       /datalake/raw/binance/live/klines_1h/fecha=AAAA-MM-DD/{USDCUSDT,BTCUSDT}.csv
       /datalake/processed/binance/live/paridad_hora/anio=AAAA/mes=M/paridad_AAAA-MM-DD.parquet

Que NO hace: no cambia umbrales, no toca /datalake/processed/binance/ existente, no usa modelos aprendidos.
El "nivel esperado para la hora siguiente" es la persistencia del nivel oficial de la ultima hora cerrada.

Uso:
  python src/live_paridad.py            # servicio continuo (lo normal es correrlo con systemd)
  python src/live_paridad.py --probar   # consulta la API una vez, imprime las 2 ultimas horas y sale

Variables de entorno opcionales (todas tienen valor por defecto):
  LIVE_REST_BASES   bases REST separadas por coma  (api.binance.com, data-api.binance.vision)
  LIVE_WS_BASES     bases WebSocket separadas por coma (stream.binance.com:9443, data-stream.binance.vision)
  LIVE_JSON         ruta de en_vivo.json            (<repo>/tablero/en_vivo.json)
  LIVE_BUFFER       carpeta del buffer local        (~/live_buffer)
  LIVE_LOG          archivo de log                  (~/live_paridad.log)
  LIVE_HDFS_CMD     comando hdfs                    (hdfs)
  LIVE_STALE_SECS   segundos sin datos para "sin_datos" (180)
  LIVE_WRITE_EVERY  segundos minimos entre escrituras por vela en curso (10)
"""
import argparse
import asyncio
import csv
import json
import logging
import logging.handlers
import os
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
import websockets

# ---------------------------------------------------------------------------------------------------------------
# Umbrales: mismos valores y misma logica que src/capa_consumo.py (Pedido 10, seccion 5). NO SE CAMBIAN.
# ---------------------------------------------------------------------------------------------------------------
UMBRAL_ALERTA = 0.0011
UMBRAL_ESTRES = 0.0034
UMBRAL_1PCT = 0.01
TOL = 1e-9               # el umbral real de estres del notebook 04 difiere de 0.0034 en ~1e-16 (ver capa_consumo.py)
VENTANA_VOLUMEN = 24     # horas, igual que VENTANA_VOLUMEN de features (media movil con min_periods=1)

SIMBOLO = "USDCUSDT"
SIMBOLO_BTC = "BTCUSDT"
M1 = 60_000
H1 = 3_600_000
HORAS_SERIE = 48

REPO = Path(__file__).resolve().parent.parent


def _env(nombre, defecto):
    return os.environ.get(nombre, defecto)


def configuracion():
    return {
        "rest_bases": [b.strip().rstrip("/") for b in _env(
            "LIVE_REST_BASES", "https://api.binance.com,https://data-api.binance.vision").split(",") if b.strip()],
        "ws_bases": [b.strip().rstrip("/") for b in _env(
            "LIVE_WS_BASES", "wss://stream.binance.com:9443,wss://data-stream.binance.vision").split(",") if b.strip()],
        "json": Path(_env("LIVE_JSON", str(REPO / "tablero" / "en_vivo.json"))),
        "buffer": Path(_env("LIVE_BUFFER", str(Path.home() / "live_buffer"))),
        "log": Path(_env("LIVE_LOG", str(Path.home() / "live_paridad.log"))),
        "hdfs": _env("LIVE_HDFS_CMD", "hdfs"),
        "stale": float(_env("LIVE_STALE_SECS", "180")),
        "cada": float(_env("LIVE_WRITE_EVERY", "10")),
        "gracia_dia": float(_env("LIVE_DIA_GRACIA_SECS", "120")),
    }


log = logging.getLogger("live_paridad")


# ---------------------------------------------------------------------------------------------------------------
# Reglas de calculo (funciones puras, sin red ni disco; las usan el servicio y las pruebas)
# ---------------------------------------------------------------------------------------------------------------
def desviacion(close):
    """|close - 1.0| de USDCUSDT. Misma aritmetica de punto flotante que el pipeline por lotes."""
    return abs(float(close) - 1.0)


def clasificar(dev):
    """normal (< 0.0011), alerta (desde 0.0011), estres (desde 0.0034). Misma logica que capa_consumo.py."""
    if dev >= UMBRAL_ESTRES - TOL:
        return "estrés"
    if dev >= UMBRAL_ALERTA:
        return "alerta"
    return "normal"


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def dia_utc(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")


def volumen_relativo(horas, abierta_ms):
    """Volumen de la hora entre la media de las ultimas VENTANA_VOLUMEN horas (incluida la actual, min_periods=1),
    exactamente como volumen_relativo de build_features_notebook.py. horas: {open_ms: (close, volumen)}."""
    claves = sorted(k for k in horas if k <= abierta_ms)[-VENTANA_VOLUMEN:]
    if not claves:
        return None
    media = sum(horas[k][1] for k in claves) / len(claves)
    return horas[abierta_ms][1] / media if media > 0 else None


def horas_seguidas(horas, ultima_ms):
    """Horas cerradas consecutivas (sin huecos de tiempo) con el mismo nivel oficial que la ultima."""
    nivel = clasificar(desviacion(horas[ultima_ms][0]))
    n, esperada = 0, ultima_ms
    while esperada in horas and clasificar(desviacion(horas[esperada][0])) == nivel:
        n += 1
        esperada -= H1
    return n


def construir_estado(horas, minutos, prov, ahora_ms, ultimo_dato_s, stale_s):
    """Arma el diccionario de en_vivo.json.
    horas: {open_ms: (close, volumen)} cerradas; minutos: {open_ms: close} cerradas; prov: (open_ms, close) o None;
    ultimo_dato_s: epoch (s) del ultimo mensaje o carga REST recibidos; stale_s: segundos para considerarlo vencido."""
    ok = ultimo_dato_s > 0 and (ahora_ms / 1000 - ultimo_dato_s) <= stale_s
    estado = {
        "actualizado_utc": iso(int(ultimo_dato_s * 1000)) if ultimo_dato_s > 0 else None,
        "estado_stream": "ok" if ok else "sin_datos",
        "fuente": "USDCUSDT (Binance Spot)",
        "provisional": None,
        "ultima_hora_cerrada": None,
        "nivel_esperado_hora_siguiente": None,
        "horas_alerta_o_estres_24h": 0,
        "horas_alerta_24h": 0,
        "horas_estres_24h": 0,
        "horas_sin_dato_24h": 24,
        "serie_1m_48h": [],
        "serie_1h_48h": [],
    }
    if prov:
        d = desviacion(prov[1])
        estado["provisional"] = {"hora": iso(prov[0]), "close": prov[1], "desviacion": round(d, 10),
                                 "nivel": clasificar(d)}
    if horas:
        ult = max(horas)
        d = desviacion(horas[ult][0])
        niv = clasificar(d)
        vr = volumen_relativo(horas, ult)
        estado["ultima_hora_cerrada"] = {
            "hora": iso(ult), "close": horas[ult][0], "desviacion": round(d, 10), "nivel": niv,
            "supera_1pct": d >= UMBRAL_1PCT, "horas_seguidas": horas_seguidas(horas, ult),
            "volumen": horas[ult][1], "volumen_relativo": None if vr is None else round(vr, 4)}
        estado["nivel_esperado_hora_siguiente"] = niv
        a = e = n = 0
        for k in range(ult - 23 * H1, ult + 1, H1):
            if k in horas:
                n += 1
                nv = clasificar(desviacion(horas[k][0]))
                a += nv == "alerta"
                e += nv == "estrés"
        estado.update({"horas_alerta_o_estres_24h": a + e, "horas_alerta_24h": a, "horas_estres_24h": e,
                       "horas_sin_dato_24h": 24 - n})
        corte = ult - (HORAS_SERIE - 1) * H1
        estado["serie_1h_48h"] = [[iso(k), round(desviacion(horas[k][0]), 8), clasificar(desviacion(horas[k][0]))]
                                  for k in sorted(horas) if k >= corte]
    corte_m = ahora_ms - HORAS_SERIE * H1
    estado["serie_1m_48h"] = [[iso(k), round(desviacion(minutos[k]), 8)] for k in sorted(minutos) if k >= corte_m]
    return estado


# ---------------------------------------------------------------------------------------------------------------
# Servicio
# ---------------------------------------------------------------------------------------------------------------
class Servicio:
    def __init__(self, cfg):
        self.cfg = cfg
        self.lock = threading.RLock()
        self.m1 = {}        # open_ms -> close   (USDCUSDT, 1 minuto, cerradas)
        self.h1 = {}        # open_ms -> (close, volumen)   (USDCUSDT, 1 hora, cerradas)
        self.btc_ult = 0    # ultima vela de 1 hora cerrada de BTCUSDT (solo para rellenar huecos)
        self.prov = None    # (open_ms, close) del minuto en curso o ultimo minuto conocido
        self.ultimo_dato = 0.0
        self.vistos = set()
        self.t_escritura = 0.0
        self.estado_previo = None
        self.rest_idx = 0
        self.intentos_subida = {}

    # ------------------------------ buffer local ------------------------------
    def _ruta_buffer(self, simbolo, intervalo, dia):
        carpeta = "klines_1m" if intervalo == "1m" else "klines_1h"
        return self.cfg["buffer"] / carpeta / f"fecha={dia}" / f"{simbolo}.csv"

    def _guardar_buffer(self, simbolo, intervalo, fila):
        ruta = self._ruta_buffer(simbolo, intervalo, dia_utc(int(fila[0])))
        ruta.parent.mkdir(parents=True, exist_ok=True)
        with open(ruta, "a", newline="") as f:
            csv.writer(f).writerow(fila)

    def cargar_buffer(self):
        """Tras un reinicio: recupera de ~/live_buffer las velas de los ultimos dias (memoria y 'vistos')."""
        n = 0
        hoy = datetime.now(timezone.utc)
        for atras in range(4):
            dia = (hoy - timedelta(days=atras)).strftime("%Y-%m-%d")
            for simbolo, intervalo in ((SIMBOLO, "1m"), (SIMBOLO, "1h"), (SIMBOLO_BTC, "1h")):
                ruta = self._ruta_buffer(simbolo, intervalo, dia)
                if not ruta.exists():
                    continue
                with open(ruta, newline="") as f:
                    for fila in csv.reader(f):
                        if len(fila) >= 6:
                            self._memorizar(simbolo, intervalo, fila)
                            self.vistos.add((simbolo, intervalo, int(fila[0])))
                            n += 1
        if n:
            log.info("buffer local recuperado: %d velas", n)

    # ------------------------------ estado en memoria ------------------------------
    def _memorizar(self, simbolo, intervalo, fila):
        abierta = int(fila[0])
        with self.lock:
            if simbolo == SIMBOLO and intervalo == "1m":
                self.m1[abierta] = float(fila[4])
            elif simbolo == SIMBOLO and intervalo == "1h":
                self.h1[abierta] = (float(fila[4]), float(fila[5]))
            elif simbolo == SIMBOLO_BTC and intervalo == "1h":
                self.btc_ult = max(self.btc_ult, abierta)

    def registrar_cerrada(self, simbolo, intervalo, fila):
        clave = (simbolo, intervalo, int(fila[0]))
        with self.lock:
            self._memorizar(simbolo, intervalo, fila)
            if clave not in self.vistos:
                self.vistos.add(clave)
                self._guardar_buffer(simbolo, intervalo, fila)
            ahora = int(time.time() * 1000)
            for k in [k for k in self.m1 if k < ahora - 50 * H1]:
                del self.m1[k]
            for k in [k for k in self.h1 if k < ahora - 100 * H1]:
                del self.h1[k]

    # ------------------------------ REST ------------------------------
    def _get(self, ruta, params):
        bases = self.cfg["rest_bases"]
        ultimo = None
        for i in range(len(bases)):
            base = bases[(self.rest_idx + i) % len(bases)]
            try:
                r = requests.get(base + ruta, params=params, timeout=10)
                r.raise_for_status()
                self.rest_idx = (self.rest_idx + i) % len(bases)
                return r.json()
            except Exception as e:  # noqa: BLE001 - se prueba la siguiente base
                ultimo = e
                log.warning("REST %s fallo: %s", base, e)
        raise ultimo

    def obtener_klines(self, simbolo, intervalo, inicio_ms, fin_ms):
        paso = M1 if intervalo == "1m" else H1
        filas = []
        for _ in range(30):
            datos = self._get("/api/v3/klines", {"symbol": simbolo, "interval": intervalo, "startTime": inicio_ms,
                                                 "endTime": fin_ms, "limit": 1000})
            if not datos:
                break
            filas += datos
            inicio_ms = int(datos[-1][0]) + paso
            if len(datos) < 1000:
                break
        return filas

    def rellenar_huecos(self):
        """Carga por REST lo que falta desde la ultima vela conocida (o las ultimas horas, si no hay nada)."""
        ahora_ms = int(time.time() * 1000)
        trabajos = ((SIMBOLO, "1m", M1, ahora_ms - (HORAS_SERIE + 1) * H1),
                    (SIMBOLO, "1h", H1, ahora_ms - 72 * H1),
                    (SIMBOLO_BTC, "1h", H1, ahora_ms - 72 * H1))
        recibido = False
        nuevas = 0
        for simbolo, intervalo, paso, desde in trabajos:
            with self.lock:
                if simbolo == SIMBOLO and intervalo == "1m":
                    ult = max(self.m1) if self.m1 else None
                elif simbolo == SIMBOLO:
                    ult = max(self.h1) if self.h1 else None
                else:
                    ult = self.btc_ult or None
            inicio = max(desde, ult + paso) if ult else desde
            filas = self.obtener_klines(simbolo, intervalo, inicio, ahora_ms)
            recibido = True
            for fila in filas:
                if int(fila[6]) < ahora_ms:
                    antes = len(self.vistos)
                    self.registrar_cerrada(simbolo, intervalo, fila)
                    nuevas += len(self.vistos) - antes
                elif simbolo == SIMBOLO and intervalo == "1m":
                    with self.lock:
                        self.prov = (int(fila[0]), float(fila[4]))
        if recibido:
            with self.lock:
                self.ultimo_dato = time.time()
        with self.lock:
            if self.prov is None and self.m1:
                k = max(self.m1)
                self.prov = (k, self.m1[k])
        return nuevas

    # ------------------------------ en_vivo.json ------------------------------
    def estado(self):
        with self.lock:
            return construir_estado(dict(self.h1), dict(self.m1), self.prov, int(time.time() * 1000),
                                    self.ultimo_dato, self.cfg["stale"])

    def escribir_json(self):
        est = self.estado()
        ruta = self.cfg["json"]
        ruta.parent.mkdir(parents=True, exist_ok=True)
        tmp = ruta.with_name(ruta.name + ".tmp")
        tmp.write_text(json.dumps(est, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp, ruta)  # renombrado atomico: el navegador nunca lee un archivo a medio escribir
        self.t_escritura = time.time()
        if self.estado_previo != est["estado_stream"]:
            log.info("estado_stream: %s -> %s", self.estado_previo, est["estado_stream"])
            self.estado_previo = est["estado_stream"]

    def escribir_json_limitado(self):
        if time.time() - self.t_escritura >= self.cfg["cada"]:
            self.escribir_json()

    # ------------------------------ WebSocket ------------------------------
    def procesar_ws(self, crudo):
        msg = json.loads(crudo)
        dato = msg.get("data", msg)
        k = dato.get("k")
        if not k:
            return
        fila = [k["t"], k["o"], k["h"], k["l"], k["c"], k["v"], k["T"], k["q"], k["n"], k["V"], k["Q"], k["B"]]
        simbolo, intervalo, cerrada = k["s"], k["i"], bool(k["x"])
        with self.lock:
            self.ultimo_dato = time.time()
        if simbolo == SIMBOLO and intervalo == "1m":
            with self.lock:
                self.prov = (int(k["t"]), float(k["c"]))
            if cerrada:
                self.registrar_cerrada(simbolo, intervalo, fila)
                self.escribir_json()
            else:
                self.escribir_json_limitado()
        elif intervalo == "1h" and cerrada and simbolo in (SIMBOLO, SIMBOLO_BTC):
            self.registrar_cerrada(simbolo, intervalo, fila)
            if simbolo == SIMBOLO:
                log.info("hora cerrada %s close=%s nivel=%s", iso(int(k["t"])), k["c"], clasificar(desviacion(k["c"])))
                self.escribir_json()
        else:
            self.escribir_json_limitado()

    async def bucle_ws(self):
        espera = 1
        i = 0
        flujos = f"{SIMBOLO.lower()}@kline_1m/{SIMBOLO.lower()}@kline_1h/{SIMBOLO_BTC.lower()}@kline_1h"
        while True:
            bases = self.cfg["ws_bases"]
            url = f"{bases[i % len(bases)]}/stream?streams={flujos}"
            try:
                async with websockets.connect(url, open_timeout=15, ping_interval=20, ping_timeout=20,
                                              close_timeout=5) as ws:
                    log.info("WebSocket conectado: %s", url.split("/stream")[0])
                    try:
                        n = await asyncio.to_thread(self.rellenar_huecos)
                        log.info("huecos rellenados por REST: %d velas nuevas", n)
                        self.escribir_json()
                    except Exception as e:  # noqa: BLE001
                        log.warning("no se pudo rellenar por REST: %s", e)
                    espera = 1
                    while True:
                        crudo = await asyncio.wait_for(ws.recv(), timeout=self.cfg["stale"])
                        self.procesar_ws(crudo)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - cualquier fallo: reconectar
                log.warning("WebSocket caido (%s: %s); reintento en %ss", type(e).__name__, e, espera)
                i += 1
                try:  # modo degradado: si el WebSocket no abre pero REST si, sigue habiendo datos
                    await asyncio.to_thread(self.rellenar_huecos)
                except Exception:  # noqa: BLE001
                    pass
                self.escribir_json()
                await asyncio.sleep(espera)
                espera = min(espera * 2, 30)

    async def vigilante(self):
        """Cada 5 s revisa si el dato esta vencido y, si cambia el estado, reescribe en_vivo.json."""
        while True:
            await asyncio.sleep(5)
            try:
                vencido = self.estado()["estado_stream"] != self.estado_previo
                if vencido:
                    self.escribir_json()
            except Exception as e:  # noqa: BLE001
                log.error("vigilante: %s", e)

    # ------------------------------ carga diaria a HDFS ------------------------------
    @staticmethod
    def _leer_csv(ruta):
        filas = {}
        if ruta.exists():
            with open(ruta, newline="") as f:
                for fila in csv.reader(f):
                    if len(fila) >= 6:
                        filas[int(fila[0])] = fila
        return [filas[k] for k in sorted(filas)]

    def _hdfs(self, *args):
        cmd = shlex.split(self.cfg["hdfs"]) + list(args)
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
        if r.returncode != 0:
            raise RuntimeError(f"{' '.join(cmd)} -> {r.stderr.strip()[:300]}")

    def _subir(self, local, destino):
        self._hdfs("dfs", "-mkdir", "-p", os.path.dirname(destino))
        self._hdfs("dfs", "-D", "dfs.replication=2", "-put", "-f", str(local), destino)

    def subir_dia(self, dia):
        buf = self.cfg["buffer"]
        tmp = buf / "_subida" / dia
        shutil.rmtree(tmp, ignore_errors=True)
        tmp.mkdir(parents=True)
        subidas = []
        for simbolo, intervalo, base in ((SIMBOLO, "1m", "klines_1m"), (SIMBOLO, "1h", "klines_1h"),
                                         (SIMBOLO_BTC, "1h", "klines_1h")):
            filas = self._leer_csv(self._ruta_buffer(simbolo, intervalo, dia))
            if not filas:
                continue
            local = tmp / f"{base}_{simbolo}.csv"
            with open(local, "w", newline="") as f:
                csv.writer(f).writerows(filas)
            subidas.append((local, f"/datalake/raw/binance/live/{base}/fecha={dia}/{simbolo}.csv", len(filas)))
        horas = {int(f[0]): (float(f[4]), float(f[5]))
                 for atras in (1, 0)
                 for f in self._leer_csv(self._ruta_buffer(
                     SIMBOLO, "1h", (datetime.strptime(dia, "%Y-%m-%d") - timedelta(days=atras)).strftime("%Y-%m-%d")))}
        del_dia = sorted(k for k in horas if dia_utc(k) == dia)
        if del_dia:
            import pyarrow as pa
            import pyarrow.parquet as pq
            vr = [volumen_relativo(horas, k) for k in del_dia]
            tabla = pa.table({
                "hora": pa.array([datetime.fromtimestamp(k / 1000, tz=timezone.utc) for k in del_dia],
                                 type=pa.timestamp("ms", tz="UTC")),
                "close": [horas[k][0] for k in del_dia],
                "desviacion": [desviacion(horas[k][0]) for k in del_dia],
                "nivel": [clasificar(desviacion(horas[k][0])) for k in del_dia],
                "supera_1pct": [desviacion(horas[k][0]) >= UMBRAL_1PCT for k in del_dia],
                "volumen": [horas[k][1] for k in del_dia],
                "volumen_relativo": pa.array(vr, type=pa.float64())})
            local = tmp / f"paridad_{dia}.parquet"
            pq.write_table(tabla, local)
            anio, mes = int(dia[:4]), int(dia[5:7])
            subidas.append((local, f"/datalake/processed/binance/live/paridad_hora/anio={anio}/mes={mes}/"
                                   f"paridad_{dia}.parquet", len(del_dia)))
        for local, destino, n in subidas:
            self._subir(local, destino)
            log.info("subido a HDFS: %s (%d filas)", destino, n)
        marca = buf / "subido" / f"{dia}.ok"
        marca.parent.mkdir(parents=True, exist_ok=True)
        marca.write_text(iso(int(time.time() * 1000)))
        shutil.rmtree(tmp, ignore_errors=True)

    def subir_pendientes(self):
        buf = self.cfg["buffer"]
        ahora = time.time()
        hoy = dia_utc(int(ahora * 1000))
        dias = set()
        for carpeta in ("klines_1m", "klines_1h"):
            base = buf / carpeta
            if base.exists():
                dias |= {p.name.split("=", 1)[1] for p in base.glob("fecha=*")}
        for dia in sorted(dias):
            if dia >= hoy or (buf / "subido" / f"{dia}.ok").exists():
                continue
            fin_dia = datetime.strptime(dia, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() + 86400
            if ahora < fin_dia + self.cfg["gracia_dia"]:
                continue
            if ahora - self.intentos_subida.get(dia, 0) < 600:
                continue
            self.intentos_subida[dia] = ahora
            try:
                self.subir_dia(dia)
            except Exception as e:  # noqa: BLE001 - se reintenta en 10 minutos
                log.error("carga a HDFS del %s fallo (se reintenta en 10 min): %s", dia, e)
        # limpieza: el buffer local de dias ya subidos se conserva 7 dias
        corte = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d")
        for carpeta in ("klines_1m", "klines_1h"):
            base = buf / carpeta
            if base.exists():
                for p in base.glob("fecha=*"):
                    d = p.name.split("=", 1)[1]
                    if d < corte and (buf / "subido" / f"{d}.ok").exists():
                        shutil.rmtree(p, ignore_errors=True)

    async def bucle_diario(self):
        while True:
            try:
                await asyncio.to_thread(self.subir_pendientes)
            except Exception as e:  # noqa: BLE001
                log.error("bucle diario: %s", e)
            await asyncio.sleep(60)

    # ------------------------------ arranque ------------------------------
    async def correr(self):
        self.cargar_buffer()
        try:
            n = await asyncio.to_thread(self.rellenar_huecos)
            log.info("carga inicial por REST: %d velas nuevas", n)
        except Exception as e:  # noqa: BLE001 - el WebSocket lo reintenta
            log.warning("carga inicial por REST fallo: %s", e)
        self.escribir_json()
        tareas = [asyncio.create_task(self.bucle_ws()), asyncio.create_task(self.vigilante()),
                  asyncio.create_task(self.bucle_diario())]
        parar = asyncio.Event()
        bucle = asyncio.get_running_loop()
        for senal in (signal.SIGINT, signal.SIGTERM):
            try:
                bucle.add_signal_handler(senal, parar.set)
            except NotImplementedError:
                pass
        try:
            await parar.wait()
        finally:
            for t in tareas:
                t.cancel()
            await asyncio.gather(*tareas, return_exceptions=True)
            log.info("servicio detenido")


def configurar_log(cfg):
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    log.setLevel(logging.INFO)
    if not log.handlers:
        cfg["log"].parent.mkdir(parents=True, exist_ok=True)
        arch = logging.handlers.RotatingFileHandler(cfg["log"], maxBytes=5_000_000, backupCount=3, encoding="utf-8")
        arch.setFormatter(fmt)
        log.addHandler(arch)
        err = logging.StreamHandler(sys.stderr)
        err.setFormatter(fmt)
        log.addHandler(err)


def probar(cfg):
    """Comprobacion manual (paso 1 del Pedido 16): imprime las 2 ultimas velas de 1 hora cerradas de USDCUSDT."""
    s = Servicio(cfg)
    ahora = int(time.time() * 1000)
    filas = [f for f in s.obtener_klines(SIMBOLO, "1h", ahora - 4 * H1, ahora) if int(f[6]) < ahora][-2:]
    print(f"API OK ({cfg['rest_bases'][s.rest_idx]}). Ultimas {len(filas)} velas de 1 hora cerradas de {SIMBOLO}:")
    for f in filas:
        d = desviacion(f[4])
        print(f"  {iso(int(f[0]))}  close={f[4]}  desviacion={d:.5f}  nivel={clasificar(d)}")
    return 0


def main():
    ap = argparse.ArgumentParser(description="Capa de velocidad: nivel de riesgo de paridad de USDC en vivo")
    ap.add_argument("--probar", action="store_true", help="consulta la API una vez y sale")
    args = ap.parse_args()
    cfg = configuracion()
    configurar_log(cfg)
    if args.probar:
        return probar(cfg)
    if shutil.which(shlex.split(cfg["hdfs"])[0]) is None:
        log.warning("no se encontro el comando '%s' en el PATH: la carga diaria a HDFS fallara", cfg["hdfs"])
    log.info("inicio | json=%s buffer=%s stale=%ss", cfg["json"], cfg["buffer"], cfg["stale"])
    asyncio.run(Servicio(cfg).correr())
    return 0


if __name__ == "__main__":
    sys.exit(main())
