"""Binance simulado (REST /api/v3/klines + WebSocket /stream) para probar src/live_paridad.py sin red.

Precio de USDCUSDT: funcion price(open_ms) configurable. Se puede "cortar la red" (cortar()) y restaurar (restaurar()).
"""
import asyncio
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import websockets

PASO = {"1m": 60_000, "1h": 3_600_000}


def vela(open_ms, intervalo, close, vol=1000.0):
    t = PASO[intervalo]
    return [open_ms, f"{close}", f"{close}", f"{close}", f"{close}", f"{vol}", open_ms + t - 1, f"{close*vol}", 10, "0", "0", "0"]


class Fake:
    def __init__(self, precio=lambda ms, s: 1.0):
        self.precio = precio
        self.cortado = False
        self.ws_clientes = set()
        self.loop = None
        fake = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                if fake.cortado:
                    self.send_response(503); self.end_headers(); return
                u = urlparse(self.path)
                q = {k: v[0] for k, v in parse_qs(u.query).items()}
                if u.path != "/api/v3/klines":
                    self.send_response(404); self.end_headers(); return
                paso = PASO[q["interval"]]
                ahora = int(time.time() * 1000)
                ini = int(q["startTime"]); ini += (-ini) % paso
                fin = min(int(q["endTime"]), ahora)
                filas, k = [], ini
                while k <= fin and len(filas) < int(q.get("limit", 500)):
                    filas.append(vela(k, q["interval"], fake.precio(k, q["symbol"])))
                    k += paso
                cuerpo = json.dumps(filas).encode()
                self.send_response(200); self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(cuerpo))); self.end_headers(); self.wfile.write(cuerpo)

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.http_port = self.http.server_address[1]
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.ready = threading.Event()
        threading.Thread(target=self._ws_thread, daemon=True).start()
        self.ready.wait(5)

    def _ws_thread(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)

        async def manejar(ws):
            if self.cortado:
                await ws.close(); return
            self.ws_clientes.add(ws)
            try:
                await ws.wait_closed()
            finally:
                self.ws_clientes.discard(ws)

        async def arrancar():
            self.ws = await websockets.serve(manejar, "127.0.0.1", 0)
            self.ws_port = self.ws.sockets[0].getsockname()[1]
            self.ready.set()
        self.loop.run_until_complete(arrancar())
        self.loop.run_forever()

    @property
    def rest_base(self):
        return f"http://127.0.0.1:{self.http_port}"

    @property
    def ws_base(self):
        return f"ws://127.0.0.1:{self.ws_port}"

    def emitir(self, simbolo, intervalo, open_ms, close, cerrada, vol=1000.0):
        t = PASO[intervalo]
        msg = {"stream": f"{simbolo.lower()}@kline_{intervalo}", "data": {"e": "kline", "s": simbolo, "k": {
            "t": open_ms, "T": open_ms + t - 1, "s": simbolo, "i": intervalo, "o": f"{close}", "c": f"{close}",
            "h": f"{close}", "l": f"{close}", "v": f"{vol}", "n": 10, "x": cerrada, "q": f"{close*vol}",
            "V": "0", "Q": "0", "B": "0"}}}
        txt = json.dumps(msg)

        async def enviar():
            for ws in list(self.ws_clientes):
                try:
                    await ws.send(txt)
                except Exception:
                    pass
        asyncio.run_coroutine_threadsafe(enviar(), self.loop).result(5)

    def cortar(self):
        self.cortado = True

        async def cerrar():
            for ws in list(self.ws_clientes):
                await ws.close()
        asyncio.run_coroutine_threadsafe(cerrar(), self.loop).result(5)

    def restaurar(self):
        self.cortado = False
