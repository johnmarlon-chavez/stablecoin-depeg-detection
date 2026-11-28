"""Pruebas de src/live_paridad.py (Pedido 16). Sin red real: Binance y HDFS simulados."""
import asyncio
import json
import os
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import live_paridad as lp  # noqa: E402
from fake_binance import Fake  # noqa: E402

H = lp.H1


# ---------- reglas (seccion 3.2) ----------
@pytest.mark.parametrize("close,nivel", [
    (1.0, "normal"), (0.9990, "normal"), (0.99895, "normal"), (0.9988, "alerta"), (1.0011, "alerta"), (0.9980, "alerta"),
    (0.9966, "estrés"), (1.0034, "estrés"), (0.99, "estrés"), (1.0005, "normal")])
def test_clasificar(close, nivel):
    assert lp.clasificar(lp.desviacion(close)) == nivel


def test_umbrales_no_cambian():
    assert (lp.UMBRAL_ALERTA, lp.UMBRAL_ESTRES, lp.UMBRAL_1PCT) == (0.0011, 0.0034, 0.01)
    src = (Path(__file__).resolve().parent.parent / "src" / "capa_consumo.py").read_text()
    assert "UMBRAL_ALERTA = 0.0011" in src and "UMBRAL_ESTRES = 0.0034" in src


def test_supera_1pct_y_horas_seguidas():
    base = 1_700_000_000_000 // H * H
    horas = {base + i * H: (1.0, 10.0) for i in range(5)}
    horas[base + 5 * H] = (0.9985, 10.0)
    horas[base + 6 * H] = (0.9980, 10.0)
    horas[base + 7 * H] = (0.985, 10.0)   # >= 1 %
    e = lp.construir_estado(horas, {}, None, base + 8 * H, time.time(), 180)
    u = e["ultima_hora_cerrada"]
    assert u["nivel"] == "estrés" and u["supera_1pct"] is True and u["horas_seguidas"] == 1
    assert e["nivel_esperado_hora_siguiente"] == "estrés"
    assert e["horas_alerta_24h"] == 2 and e["horas_estres_24h"] == 1 and e["horas_alerta_o_estres_24h"] == 3
    assert e["horas_sin_dato_24h"] == 24 - 8


def test_estado_sin_datos():
    e = lp.construir_estado({}, {}, None, int(time.time() * 1000), time.time() - 400, 180)
    assert e["estado_stream"] == "sin_datos"
    e = lp.construir_estado({}, {}, None, int(time.time() * 1000), time.time() - 10, 180)
    assert e["estado_stream"] == "ok"


# ---------- integracion con Binance simulado ----------
def cfg(tmp, fake, **extra):
    c = {"rest_bases": [fake.rest_base], "ws_bases": [fake.ws_base], "json": tmp / "en_vivo.json",
         "buffer": tmp / "buf", "log": tmp / "log.txt", "hdfs": str(Path(__file__).parent / "fake_hdfs.sh"),
         "stale": 3.0, "cada": 0.0, "gracia_dia": 0.0}
    c.update(extra)
    return c


def leer(tmp):
    return json.loads((tmp / "en_vivo.json").read_text())


async def esperar(cond, t=10):
    fin = time.time() + t
    while time.time() < fin:
        if cond():
            return True
        await asyncio.sleep(0.1)
    return False


def precio_demo(ms, s):
    if s != "USDCUSDT":
        return 60000.0
    return 0.9985 if (ms // H) % 2 else 1.0  # horas impares en alerta


def test_arranque_rest_y_json(tmp_path):
    fake = Fake(precio_demo)
    s = lp.Servicio(cfg(tmp_path, fake))
    s.rellenar_huecos(); s.escribir_json()
    e = leer(tmp_path)
    assert e["estado_stream"] == "ok" and e["ultima_hora_cerrada"]["nivel"] in ("normal", "alerta")
    assert len(e["serie_1h_48h"]) >= 47 and len(e["serie_1m_48h"]) > 2000
    assert e["horas_sin_dato_24h"] == 0 and e["horas_alerta_24h"] in (11, 12)
    assert not (tmp_path / "en_vivo.json.tmp").exists()


def test_ws_corte_sin_datos_y_relleno(tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_HDFS_ROOT", str(tmp_path / "hdfs"))
    (tmp_path / "hdfs").mkdir()
    async def caso():
        fake = Fake(precio_demo)
        s = lp.Servicio(cfg(tmp_path, fake))
        tarea = asyncio.create_task(s.correr())
        assert await esperar(lambda: (tmp_path / "en_vivo.json").exists())
        await esperar(lambda: len(fake.ws_clientes) == 1)
        ahora = int(time.time() * 1000) // 60000 * 60000
        # vela en curso por WebSocket -> provisional
        await asyncio.to_thread(fake.emitir, "USDCUSDT", "1m", ahora, 0.9950, False)
        assert await esperar(lambda: leer(tmp_path)["provisional"] and leer(tmp_path)["provisional"]["nivel"] == "estrés")
        assert leer(tmp_path)["estado_stream"] == "ok"
        # corte de red: sin mensajes ni REST -> sin_datos (umbral de la prueba: 3 s)
        await asyncio.to_thread(fake.cortar)
        assert await esperar(lambda: leer(tmp_path)["estado_stream"] == "sin_datos", 15)
        antes = len(s.m1)
        # se restaura: reconecta y rellena
        fake.restaurar()
        assert await esperar(lambda: leer(tmp_path)["estado_stream"] == "ok", 30)
        assert len(s.m1) >= antes
        s_ok = leer(tmp_path)
        ks = sorted(s.m1)
        assert all(b - a == 60000 for a, b in zip(ks, ks[1:])), "quedaron huecos tras reconectar"
        tarea.cancel()
        await asyncio.gather(tarea, return_exceptions=True)
        return s_ok
    asyncio.run(caso())


def test_reinicio_recupera_buffer_sin_duplicar(tmp_path):
    fake = Fake(precio_demo)
    a = lp.Servicio(cfg(tmp_path, fake))
    a.rellenar_huecos()
    n1 = sum(len(open(p).readlines()) for p in (tmp_path / "buf").rglob("*.csv"))
    b = lp.Servicio(cfg(tmp_path, fake))
    b.cargar_buffer(); b.rellenar_huecos()
    n2 = sum(len(open(p).readlines()) for p in (tmp_path / "buf").rglob("*.csv"))
    assert n2 - n1 <= 3 and max(b.m1) == max(a.m1)  # solo las velas nuevas de la ultima milesima


def test_subida_diaria_hdfs(tmp_path, monkeypatch):
    raiz = tmp_path / "hdfs"; raiz.mkdir()
    monkeypatch.setenv("FAKE_HDFS_ROOT", str(raiz))
    fake = Fake(precio_demo)
    s = lp.Servicio(cfg(tmp_path, fake))
    s.rellenar_huecos()
    ayer = lp.dia_utc(int(time.time() * 1000) - 86400_000)
    s.subir_pendientes()
    base = raiz / "datalake" / "raw" / "binance" / "live"
    assert (base / "klines_1m" / f"fecha={ayer}" / "USDCUSDT.csv").exists()
    assert (base / "klines_1h" / f"fecha={ayer}" / "USDCUSDT.csv").exists()
    assert (base / "klines_1h" / f"fecha={ayer}" / "BTCUSDT.csv").exists()
    pq = list((raiz / "datalake" / "processed" / "binance" / "live" / "paridad_hora").rglob("*.parquet"))
    assert pq and f"paridad_{ayer}" in pq[0].name
    assert "dfs.replication=2" in (raiz / "_opts.log").read_text()
    # 1 archivo por dia y simbolo, no uno por minuto
    carpetas = {f.parent for f in base.rglob("*.csv")}
    assert all(len(list(c.glob("*.csv"))) <= 2 for c in carpetas)  # a lo mas un archivo por simbolo y dia
    assert all(f.parent.name.startswith("fecha=") for f in base.rglob("*.csv"))
    import pyarrow.parquet as papq
    t = papq.read_table(pq[0]).to_pandas()
    assert set(t.columns) >= {"hora", "close", "desviacion", "nivel", "supera_1pct"}
    # idempotente: segunda pasada no vuelve a subir
    (raiz / "_opts.log").unlink()
    s.subir_pendientes()
    assert not (raiz / "_opts.log").exists()
