"""Panel de estado remoto (p. ej. Render Free) y su emisor desde la Pi.

- `panel`: servidor HTTP de sólo lectura que escucha en 0.0.0.0:$PORT. Guarda en
  memoria el último estado recibido (se pierde si el servicio se reinicia o se
  duerme; la Pi lo vuelve a enviar en menos de un minuto).
- `StatusPusher`: hilo de la Pi que envía status.json cada 60 s con un token.

Ni el panel ni el emisor tienen claves de firma: no envían, cancelan ni modifican
órdenes. Un fallo del envío nunca afecta al motor.
"""
from __future__ import annotations

import hmac
import html
import json
import logging
import os
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Optional

MAX_BODY = 512 * 1024
log = logging.getLogger("benchmark.relay")


def _fmt_age(s: Optional[float]) -> str:
    if s is None:
        return "nunca"
    s = int(s)
    return f"{s} s" if s < 120 else (f"{s // 60} min" if s < 7200 else f"{s // 3600} h")


class RelayState:
    def __init__(self):
        self.watchdog = None
        self.lock = threading.Lock()
        self.status: Optional[dict] = None
        self.received: Optional[float] = None
        self.started = time.time()

    def put(self, st: dict) -> None:
        with self.lock:
            self.status, self.received = st, time.time()

    def view(self) -> dict:
        with self.lock:
            st, rec = self.status, self.received
        now = time.time()
        hb = (st or {}).get("heartbeat_ms")
        return {
            "panel_started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(self.started)),
            "received_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(rec)) if rec else None,
            "received_age_s": round(now - rec, 1) if rec else None,
            "heartbeat_age_s": round(now - hb / 1000, 1) if hb else None,
            "status": st,
        }


def render_html(v: dict) -> str:
    st = v.get("status") or {}
    e = st.get("entries") or {}
    if not st:
        head = "Sin datos todavía (el panel se ha reiniciado o la Pi aún no ha enviado el estado)."
    else:
        head = ""
    rows = [
        ("Último envío de la Pi", f"{v.get('received_utc') or '-'} (hace {_fmt_age(v.get('received_age_s'))})"),
        ("Latido del motor", f"{st.get('heartbeat_utc', '-')} (hace {_fmt_age(v.get('heartbeat_age_s'))})"),
        ("Último escaneo válido", st.get("last_valid_scan_utc") or "-"),
        ("Modo", "DINERO REAL" if e.get("trading_enabled") else "sólo lectura"),
        ("Entradas", "PAUSADAS: " + (e.get("paused_reason") or "") if e.get("paused")
         else ("BLOQUEADAS: " + str(e.get("reason")) if e.get("blocked") else "permitidas")),
        ("Valor de la cuenta", f"{st.get('account_value')} USDC ({st.get('account_utc') or '-'})"),
        ("Posiciones del bot", str(len(st.get("positions") or []))),
        ("Posiciones en el exchange", ", ".join(st.get("exchange_positions") or []) or "ninguna"),
        ("Universo", f"{len(st.get('universe') or [])} activos"),
        ("WebSocket", str(st.get("ws_connected"))),
        ("Errores recientes", str(len(st.get("errors") or []))),
    ]
    trs = "".join(f"<tr><th>{html.escape(k)}</th><td>{html.escape(str(val))}</td></tr>" for k, val in rows)
    return ("<!doctype html><html lang=es><meta charset=utf-8><meta http-equiv=refresh content=30>"
            "<meta name=viewport content='width=device-width,initial-scale=1'><title>Benchmark · estado</title>"
            "<style>body{font-family:system-ui,sans-serif;margin:1.2em;max-width:46em}th{text-align:left;"
            "padding:.3em 1em .3em 0;color:#555;font-weight:500}td{padding:.3em 0}</style>"
            f"<h1>Benchmark · estado</h1><p>{html.escape(head)}</p><table>{trs}</table>"
            "<p><small>Sólo lectura. JSON completo en <a href=/status.json>/status.json</a>. "
            "Se actualiza cada 30 s.</small></p></html>")


def make_handler(state: RelayState, token: str):
    class H(BaseHTTPRequestHandler):
        def _send(self, code: int, body: bytes, ctype: str = "application/json; charset=utf-8"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):  # noqa: N802
            if self.path in ("/healthz",):
                return self._send(200, b"ok", "text/plain")
            if self.path in ("/status.json", "/status"):
                return self._send(200, json.dumps(state.view(), default=str).encode())
            if self.path in ("/vigilante", "/vigilante.json"):
                wd = getattr(state, "watchdog", None)
                v = wd.view() if wd else {"error": "vigilante no configurado (falta BENCHMARK_ACCOUNT_ADDRESS)"}
                return self._send(200, json.dumps(v, default=str, ensure_ascii=False).encode())
            if self.path == "/":
                return self._send(200, render_html(state.view()).encode(), "text/html; charset=utf-8")
            self._send(404, b"not found", "text/plain")

        def do_HEAD(self):  # noqa: N802
            self._send(200, b"", "text/plain")

        def do_POST(self):  # noqa: N802
            if self.path != "/push":
                return self._send(404, b"not found", "text/plain")
            auth = self.headers.get("Authorization", "")
            if not token or not hmac.compare_digest(auth, f"Bearer {token}"):
                return self._send(401, b"unauthorized", "text/plain")
            n = int(self.headers.get("Content-Length") or 0)
            if n <= 0 or n > MAX_BODY:
                return self._send(413, b"too large", "text/plain")
            try:
                st = json.loads(self.rfile.read(n))
                if not isinstance(st, dict):
                    raise ValueError
            except Exception:
                return self._send(400, b"bad json", "text/plain")
            state.put(st)
            self._send(204, b"", "text/plain")

        def log_message(self, *a):
            pass

    return H


def serve_panel(port: int, token: str, background: bool = False):
    state = RelayState()
    srv = ThreadingHTTPServer(("0.0.0.0", port), make_handler(state, token))
    if background:
        threading.Thread(target=srv.serve_forever, daemon=True, name="panel").start()
    else:
        srv.serve_forever()
    return srv, state


class StatusPusher:
    """Envía status.json al panel remoto cada `every_s` segundos (hilo daemon)."""

    def __init__(self, url: str, token: str, status_path: Path, every_s: float = 60.0):
        self.url = url.rstrip("/") + "/push"
        self.token = token
        self.path = status_path
        self.every = every_s
        self.stop_ev = threading.Event()
        self.last_error: Optional[str] = None

    def push_once(self) -> bool:
        try:
            body = self.path.read_bytes()
            req = urllib.request.Request(self.url, data=body, method="POST", headers={
                "Authorization": f"Bearer {self.token}", "Content-Type": "application/json",
                "User-Agent": "benchmark-status/1"})
            with urllib.request.urlopen(req, timeout=20) as r:
                ok = 200 <= r.status < 300
            if self.last_error:
                log.info("Panel remoto: envío recuperado")
            self.last_error = None
            return ok
        except Exception as e:  # nunca interrumpe el motor
            msg = type(e).__name__ + (f" {getattr(e, 'code', '')}" if hasattr(e, "code") else "")
            if msg != self.last_error:
                log.warning("Panel remoto: fallo al enviar el estado (%s)", msg)
            self.last_error = msg
            return False

    def _loop(self):
        while not self.stop_ev.wait(self.every):
            self.push_once()

    def start(self):
        threading.Thread(target=self._loop, daemon=True, name="status-push").start()

    def stop(self):
        self.stop_ev.set()


def panel_main() -> int:
    port = int(os.environ.get("PORT", "10000"))
    token = os.environ.get("BENCHMARK_RELAY_TOKEN", "").strip()
    if len(token) < 24:
        raise SystemExit("Falta BENCHMARK_RELAY_TOKEN (mínimo 24 caracteres) en las variables del servicio.")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    srv, state = serve_panel(port, token, background=True)
    print(f"Panel de estado escuchando en 0.0.0.0:{port}", flush=True)
    account = os.environ.get("BENCHMARK_ACCOUNT_ADDRESS", "").strip()
    if account:
        start_panel_watchdog(state, account)
    else:
        print("Vigilante desactivado: falta BENCHMARK_ACCOUNT_ADDRESS", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        return 0


def start_panel_watchdog(state: "RelayState", account: str, every_s: float = 60.0):
    """Vigilante dentro del panel: lee lo que envía la Pi y el exchange (sin claves de firma)."""
    from .watchdog import Watchdog, read_exchange, run_loop, sender_from_env

    def status_reader():
        v = state.view()
        if v["status"] is None:
            return None, None, f"la Pi no ha enviado estado desde que arrancó el panel ({v['panel_started_utc']})"
        return v["status"], v["received_age_s"], None

    send = sender_from_env()
    wd = Watchdog(status_reader, lambda: read_exchange(account), send,
                  state_path=os.environ.get("BENCHMARK_WATCH_STATE", "/tmp/vigilante.json"))
    state.watchdog = wd

    def loop():
        time.sleep(90)  # margen para que la Pi envíe tras un arranque del panel
        run_loop(wd, every_s)

    threading.Thread(target=loop, daemon=True, name="vigilante").start()
    print(f"Vigilante activo para {account} · WhatsApp {'activo' if send else 'desactivado (sólo registro)'}",
          flush=True)
    return wd


if __name__ == "__main__":
    raise SystemExit(panel_main())
