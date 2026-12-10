"""Vigilante externo de SÓLO LECTURA.

No tiene claves de firma y no envía, cancela, reinicia ni desbloquea nada.
Lee dos fuentes independientes:
  1. el estado del bot (status.json de la Pi, directo o a través del panel remoto);
  2. el exchange, con la dirección pública principal (posiciones y órdenes abiertas).

`evaluate()` es una función pura: devuelve hallazgos clasificados. `Watchdog`
gestiona la memoria de incidencias: avisa de incidencias nuevas, empeoramientos y
recuperaciones comprobadas, sin repetir la misma alerta en cada ronda.
Sólo usa la biblioteca estándar (cabe en la imagen mínima del panel).
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass, field
from typing import Callable, Dict, List, Optional, Tuple

log = logging.getLogger("benchmark.watchdog")

OK, INFO, WARN, CRIT, UNVERIFIED = "ok", "info", "aviso", "crítico", "sin verificar"
RANK = {OK: 0, INFO: 1, UNVERIFIED: 2, WARN: 3, CRIT: 4}
NOTIFY = {UNVERIFIED, WARN, CRIT}  # INFO/OK sólo quedan en el registro


@dataclass
class Limits:
    heartbeat_s: float = 120.0       # latido más viejo que esto = latido perdido
    scan_s: float = 360.0            # último escaneo válido más viejo = escáner parado / datos caducados
    push_s: float = 180.0            # sin envío de la Pi al panel
    block_persist_s: float = 600.0   # bloqueo de entradas no deliberado que dura más = persistente
    capacity_recent_s: float = 900.0
    confirm_rounds: int = 2          # rondas seguidas antes de avisar (evita falsas alarmas por un stop en reemplazo)
    unverified_confirm_rounds: int = 10  # lecturas fallidas (p. ej. 429 de una IP compartida): avisar si duran ~10 min
    unverified_recover_rounds: int = 3   # y darlas por recuperadas tras 3 lecturas buenas seguidas


@dataclass
class Finding:
    key: str
    severity: str
    title: str
    affects: str          # "entradas", "posiciones", "entradas y posiciones", "-"
    detail: str = ""
    check: str = ""       # qué revisar

    def to_dict(self):
        return asdict(self)


# ------------------------------------------------------------------ lecturas
def _post_json(url: str, payload: dict, timeout: float = 15.0):
    req = urllib.request.Request(url, data=json.dumps(payload).encode(), method="POST",
                                 headers={"Content-Type": "application/json", "User-Agent": "benchmark-watchdog/1"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def _post_retry(url: str, payload: dict, timeout: float, waits=(3, 8, 20), sleep=time.sleep):
    """Reintenta ante 429/5xx/errores de red respetando Retry-After (máx. 30 s). Sólo lecturas."""
    import urllib.error

    for i in range(len(waits) + 1):
        try:
            return _post_json(url, payload, timeout)
        except urllib.error.HTTPError as e:
            if i == len(waits) or not (e.code == 429 or e.code >= 500):
                raise
            ra = e.headers.get("Retry-After") if e.headers else None
            wait = min(30.0, float(ra)) if ra and str(ra).replace(".", "", 1).isdigit() else waits[i]
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            if i == len(waits):
                raise
            wait = waits[i]
        sleep(wait)


def read_status(url: str, timeout: float = 15.0) -> Tuple[Optional[dict], Optional[float], Optional[str]]:
    """Devuelve (status, edad del envío en s si viene del panel, error)."""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "benchmark-watchdog/1"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            d = json.loads(r.read())
    except Exception as e:
        return None, None, f"{type(e).__name__}: {e}"[:200]
    if isinstance(d, dict) and "status" in d and "received_age_s" in d:  # formato del panel
        return d.get("status"), d.get("received_age_s"), None
    return d, None, None


def read_exchange(account: str, base_url: str = "https://api.hyperliquid.xyz",
                  timeout: float = 15.0) -> Tuple[Optional[dict], Optional[str]]:
    """Posiciones y órdenes abiertas de la cuenta principal (endpoint público /info)."""
    try:
        st = _post_retry(base_url + "/info", {"type": "clearinghouseState", "user": account}, timeout)
        oo = _post_retry(base_url + "/info", {"type": "frontendOpenOrders", "user": account}, timeout)
    except Exception as e:
        return None, f"{type(e).__name__}: {e}"[:200]
    pos = {}
    for ap in st.get("assetPositions", []):
        p = ap.get("position", ap)
        if abs(float(p.get("szi", 0) or 0)) > 0:
            pos[p["coin"]] = {"szi": float(p["szi"]), "entryPx": float(p.get("entryPx") or 0),
                              "unrealizedPnl": float(p.get("unrealizedPnl") or 0)}
    return {"positions": pos, "orders": oo}, None


# ------------------------------------------------------------------ evaluación
def _age(now_s: float, ms) -> Optional[float]:
    return None if not ms else now_s - float(ms) / 1000.0


def _fmt(s: Optional[float]) -> str:
    if s is None:
        return "nunca"
    s = int(s)
    return f"{s} s" if s < 120 else (f"{s // 60} min" if s < 7200 else f"{s / 3600:.1f} h")


def _stop_on_exchange(orders: List[dict], coin: str, szi: float) -> bool:
    """¿Hay un stop/trigger reduce-only en el lado que cierra la posición?"""
    closing_side = "B" if szi < 0 else "A"
    for o in orders or []:
        if o.get("coin") != coin or o.get("side") != closing_side:
            continue
        if o.get("isTrigger") or o.get("triggerPx") not in (None, "", "0", "0.0"):
            if o.get("reduceOnly", True):
                return True
    return False


def _override_active(status: dict, coin: str, now_s: float) -> Optional[str]:
    for o in (status or {}).get("overrides") or []:
        if o.get("coin") == coin and o.get("start_ms", 0) / 1000 <= now_s < o.get("end_ms", 0) / 1000:
            return o.get("kind")
    return None


DELIBERATE = ("trading deshabilitado", "entradas pausadas por el propietario")


def evaluate(now_s: float, status: Optional[dict], status_err: Optional[str], push_age_s: Optional[float],
             exch: Optional[dict], exch_err: Optional[str], lim: Limits = Limits(),
             block_since_s: Optional[float] = None) -> List[Finding]:
    out: List[Finding] = []

    # 1) Estado del bot
    if status_err or status is None:
        out.append(Finding("estado", UNVERIFIED, "No se puede leer el estado del bot", "entradas y posiciones",
                           status_err or "sin datos recibidos",
                           "¿Está encendida la Pi y con red? ¿Responde el panel o http://IP-PI:8080/status.json?"))
        hb_ok = False
    else:
        hb_age = _age(now_s, status.get("heartbeat_ms"))
        if push_age_s is not None and push_age_s > lim.push_s:
            out.append(Finding("latido", CRIT, "La Pi ha dejado de enviar su estado", "entradas y posiciones",
                               f"último envío hace {_fmt(push_age_s)}; último latido {status.get('heartbeat_utc')}",
                               "Pi apagada, sin red o servicio caído: sudo systemctl status benchmark-bot"))
            hb_ok = False
        elif hb_age is None or hb_age > lim.heartbeat_s:
            out.append(Finding("latido", CRIT, "Latido del motor perdido", "entradas y posiciones",
                               f"último latido {status.get('heartbeat_utc')} (hace {_fmt(hb_age)})",
                               "journalctl -u benchmark-bot -n 50 ; sudo systemctl status benchmark-bot"))
            hb_ok = False
        else:
            out.append(Finding("latido", OK, "Motor con latido", "-", f"hace {_fmt(hb_age)}"))
            hb_ok = True

    # 2) Escáner (un proceso vivo no prueba que el escáner funcione)
    if status and hb_ok:
        scan_age = _age(now_s, status.get("last_valid_scan_ms"))
        last = status.get("last_scan") or {}
        if scan_age is None or scan_age > lim.scan_s:
            why = last.get("reason") or ("capitalizaciones caducadas" if status.get("mcap_stale") else "")
            out.append(Finding("escaner", WARN, "Datos caducados: el escáner no completa rondas válidas", "entradas",
                               f"último escaneo válido {status.get('last_valid_scan_utc') or 'nunca'}"
                               f" (hace {_fmt(scan_age)}). {why}".strip(),
                               "WebSocket, límites de peso, CoinGecko; ver journalctl -u benchmark-bot"))
        else:
            sig = last.get("signals", 0)
            out.append(Finding("escaner", OK, "Escaneo fresco" + (" sin señales" if not sig else f" con {sig} señal(es)"),
                               "-", f"hace {_fmt(scan_age)}, universo {last.get('universe')}, listos {last.get('ready')}"))
        if status.get("mcap_stale"):
            out.append(Finding("mcap", WARN, "Capitalizaciones caducadas: sin nuevas señales", "entradas",
                               f"última actualización {status.get('mcap_utc')}", "Conectividad con CoinGecko"))

    # 3) Bloqueo de entradas
    if status and hb_ok:
        e = status.get("entries") or {}
        reason = str(e.get("reason") or "")
        if e.get("blocked") or e.get("paused"):
            if any(reason.startswith(d) for d in DELIBERATE) or e.get("paused"):
                out.append(Finding("bloqueo", INFO, "Entradas detenidas a propósito", "entradas", reason))
            else:
                dur = None if block_since_s is None else now_s - block_since_s
                persistent = dur is not None and dur >= lim.block_persist_s
                out.append(Finding("bloqueo", WARN if persistent else INFO,
                                   "Bloqueo persistente de nuevas entradas" if persistent
                                   else "Bloqueo de entradas (pendiente de confirmar si persiste)",
                                   "entradas", f"{reason} (desde hace {_fmt(dur)})",
                                   "estado del bot; órdenes inciertas o descuadres requieren revisión"))
        else:
            out.append(Finding("bloqueo", OK, "Entradas permitidas", "-"))
        cap = e.get("last_capacity_reject")
        if cap and _age(now_s, cap.get("time_ms")) is not None and _age(now_s, cap.get("time_ms")) < lim.capacity_recent_s:
            out.append(Finding("capacidad", INFO, "Falta puntual de capacidad para una entrada", "entradas",
                               f"{cap.get('coin')}: {cap.get('reason')}. Se recalcula en la siguiente señal."))
        for coin, why in (e.get("coin_blocks") or {}).items():
            out.append(Finding(f"bloqueo:{coin}", WARN, f"{coin}: entradas bloqueadas por orden sin resolver",
                               "entradas", str(why), "historial de órdenes de ese activo"))

    # 4) Posiciones y protecciones (contrastadas con el exchange)
    if exch_err or exch is None:
        out.append(Finding("exchange", UNVERIFIED, "No se pueden leer posiciones ni órdenes del exchange",
                           "posiciones", exch_err or "sin datos", "api.hyperliquid.xyz accesible"))
        return out
    views = {v.get("coin"): v for v in (status or {}).get("positions") or [] if (v.get("q") or 0) > 0}
    for coin, p in sorted(exch["positions"].items()):
        v = views.get(coin)
        has_stop = _stop_on_exchange(exch["orders"], coin, p["szi"])
        ov = _override_active(status, coin, now_s)
        side = "corto" if p["szi"] < 0 else "largo"
        base = f"{coin} {side} {abs(p['szi'])} @ {p['entryPx']}, PnL no realizado {p['unrealizedPnl']:+.2f}"
        if v is None:
            out.append(Finding(f"pos:{coin}", INFO, f"{coin}: posición no gestionada por el bot", "posiciones",
                               base + " (manual o externa)"))
            continue
        if ov:
            out.append(Finding(f"pos:{coin}", INFO, f"{coin}: excepción manual vigente ({ov})", "posiciones", base))
            continue
        required = bool(v.get("protection_required"))
        if required and not has_stop:
            out.append(Finding(f"prot:{coin}", CRIT, f"{coin}: falta la protección exigible", "posiciones",
                               base + f"; trailing activo, suelo {v.get('floor')}, stop esperado {v.get('stop_px')}",
                               "órdenes abiertas en app.hyperliquid.xyz; registro del bot"))
        elif required:
            out.append(Finding(f"prot:{coin}", OK, f"{coin}: stop de beneficio presente", "-", base))
        elif not hb_ok:
            out.append(Finding(f"pos:{coin}", WARN, f"{coin}: posición abierta sin gestión del bot", "posiciones",
                               base + "; trailing y defensa no se ejecutan mientras el motor esté caído "
                               "(la política aún no exigía stop)", "recuperar el motor"))
        elif v.get("quote_fresh") is False:
            out.append(Finding(f"pos:{coin}", UNVERIFIED, f"{coin}: cotización caducada, gestión en espera",
                               "posiciones", base, "WebSocket del bot"))
        else:
            out.append(Finding(f"pos:{coin}", OK, f"{coin}: gestionada, stop aún no exigible", "-", base))
    for coin, v in views.items():
        if coin not in exch["positions"]:
            out.append(Finding(f"cuadre:{coin}", WARN, f"{coin}: el bot cree tener posición y el exchange no",
                               "posiciones", f"lote {v.get('lot_id')}", "reconciliación del bot"))
    return out


# ------------------------------------------------------------------ memoria y avisos
@dataclass
class Incident:
    severity: str
    since_s: float
    rounds: int = 1
    notified: bool = False
    title: str = ""
    ok_rounds: int = 0


class Watchdog:
    def __init__(self, status_reader: Callable[[], Tuple[Optional[dict], Optional[float], Optional[str]]],
                 exch_reader: Callable[[], Tuple[Optional[dict], Optional[str]]],
                 send: Optional[Callable[[str], Tuple[str, str]]] = None, lim: Limits = Limits(),
                 clock: Callable[[], float] = time.time, state_path: Optional[str] = None,
                 min_gap_s: float = 60.0):
        self.status_reader, self.exch_reader, self.send = status_reader, exch_reader, send
        self.lim, self.clock, self.state_path, self.min_gap_s = lim, clock, state_path, min_gap_s
        self.incidents: Dict[str, Incident] = {}
        self.block_since: Optional[float] = None
        self.outbox: List[str] = []
        self.last_sent_s = 0.0
        self.last_findings: List[Finding] = []
        self.last_round_s: Optional[float] = None
        self.lock = threading.Lock()
        self._load()

    def _load(self):
        if not self.state_path:
            return
        try:
            d = json.loads(open(self.state_path).read())
            self.incidents = {k: Incident(**v) for k, v in d.get("incidents", {}).items()}
            self.block_since = d.get("block_since")
        except Exception:
            pass

    def _save(self):
        if not self.state_path:
            return
        tmp = self.state_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"incidents": {k: asdict(v) for k, v in self.incidents.items()},
                       "block_since": self.block_since}, f)
        os.replace(tmp, self.state_path)

    def _notify(self, text: str):
        log.warning("VIGILANTE %s", text)
        if self.send:
            self.outbox.append(text)

    def flush(self):
        """Envía como mucho un mensaje por intervalo mínimo; un fallo no detiene al vigilante."""
        while self.outbox and self.send and self.clock() - self.last_sent_s >= self.min_gap_s:
            text = self.outbox.pop(0)
            self.last_sent_s = self.clock()
            try:
                st, detail = self.send(text)
            except Exception as e:
                st, detail = "failed", repr(e)
            log.info("WhatsApp vigilante: %s (%s)", st, detail)
            if self.min_gap_s > 0:
                break

    def round(self) -> List[Finding]:
        now = self.clock()
        status, push_age, serr = self.status_reader()
        exch, eerr = self.exch_reader()
        e = (status or {}).get("entries") or {}
        reason = str(e.get("reason") or "")
        if status and not serr and e.get("blocked") and not e.get("paused") and \
                not any(reason.startswith(d) for d in DELIBERATE):
            self.block_since = self.block_since or now
        elif status and not serr:
            self.block_since = None
        fs = evaluate(now, status, serr, push_age, exch, eerr, self.lim, self.block_since)
        self._update(now, fs)
        with self.lock:
            self.last_findings, self.last_round_s = fs, now
        self._save()
        self.flush()
        return fs

    def _confirm_needed(self, inc: Incident) -> int:
        return self.lim.unverified_confirm_rounds if inc.severity == UNVERIFIED else self.lim.confirm_rounds

    def _recover(self, k: str, now: float, text: str) -> None:
        """Recuperación comprobada; las de lecturas fallidas exigen varias rondas buenas seguidas."""
        inc = self.incidents[k]
        if not inc.notified:
            del self.incidents[k]
            return
        inc.ok_rounds += 1
        need = self.lim.unverified_recover_rounds if inc.severity == UNVERIFIED else 1
        if inc.ok_rounds >= need:
            del self.incidents[k]
            self._notify(f"Benchmark vigilante · RECUPERADO: {inc.title}. {text} Duró {_fmt(now - inc.since_s)}.")

    def _update(self, now: float, fs: List[Finding]):
        seen = set()
        unverified_scope = {f.key for f in fs if f.severity == UNVERIFIED}
        for f in fs:
            seen.add(f.key)
            inc = self.incidents.get(f.key)
            if f.severity in NOTIFY:
                if inc is None:
                    inc = self.incidents[f.key] = Incident(f.severity, now, 1, False, f.title)
                else:
                    inc.rounds += 1
                    inc.ok_rounds = 0
                    if RANK[f.severity] > RANK[inc.severity]:
                        if inc.notified:
                            self._notify(self._msg("EMPEORA", f, inc.since_s))
                        inc.severity = f.severity
                    inc.title = f.title
                if not inc.notified and inc.rounds >= self._confirm_needed(inc):
                    inc.notified = True
                    self._notify(self._msg("NUEVA INCIDENCIA", f, inc.since_s))
            elif inc is not None:
                # Recuperación sólo si este dato se ha comprobado de verdad en esta ronda.
                self._recover(f.key, now, f"Comprobado: {f.title} ({f.detail}).")
        # Claves que desaparecen (p. ej. una posición cerrada) sólo se dan por resueltas si
        # la fuente que las produce se ha leído bien en esta ronda.
        engine_ok = any(f.key == "latido" and f.severity == OK for f in fs)
        for k in list(self.incidents):
            if k in seen:
                continue
            if k.startswith(("pos:", "prot:", "cuadre:")):
                src_ok = "exchange" not in unverified_scope
            elif k in ("estado", "exchange", "latido"):
                src_ok = "estado" not in unverified_scope
            else:  # escáner, bloqueos, capitalizaciones: sólo comprobables con el motor vivo
                src_ok = engine_ok
            if src_ok:
                what = "Lectura comprobada de nuevo." if k in ("estado", "exchange") else "Ya no aplica."
                self._recover(k, now, what)

    @staticmethod
    def _msg(kind: str, f: Finding, since_s: float) -> str:
        t = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(since_s))
        return (f"Benchmark vigilante · {kind} [{f.severity}]: {f.title}. Desde {t}. "
                f"Afecta a: {f.affects}. {f.detail}" + (f" Revisar: {f.check}" if f.check else ""))

    def view(self) -> dict:
        with self.lock:
            return {"round_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(self.last_round_s))
                    if self.last_round_s else None,
                    "findings": [f.to_dict() for f in self.last_findings],
                    "incidents": {k: asdict(v) for k, v in self.incidents.items()}}


def callmebot_send_stdlib(phone: str, api_key: str) -> Callable[[str], Tuple[str, str]]:
    def send(text: str) -> Tuple[str, str]:
        q = urllib.parse.urlencode({"phone": phone, "text": text[:900], "apikey": api_key})
        try:
            with urllib.request.urlopen("https://api.callmebot.com/whatsapp.php?" + q, timeout=25) as r:
                body = r.read(300).decode(errors="replace").lower()
                ok = r.status == 200 and any(w in body for w in ("queued", "message to", "sent"))
                return ("accepted", "aceptado por el proveedor") if ok else ("failed", f"HTTP {r.status}")
        except TimeoutError:
            return "uncertain", "tiempo agotado"
        except Exception as e:
            return "failed", type(e).__name__

    return send


def sender_from_env() -> Optional[Callable[[str], Tuple[str, str]]]:
    if os.environ.get("BENCHMARK_WHATSAPP_ENABLED", "0") != "1":
        return None
    phone = os.environ.get("BENCHMARK_WHATSAPP_PHONE", "").strip()
    key = os.environ.get("BENCHMARK_CALLMEBOT_API_KEY", "").strip()
    return callmebot_send_stdlib(phone, key) if phone and key else None


def run_loop(wd: Watchdog, every_s: float = 60.0, stop: Optional[threading.Event] = None):
    stop = stop or threading.Event()
    while not stop.is_set():
        try:
            for f in wd.round():
                if f.severity != OK:
                    log.info("[%s] %s — %s", f.severity, f.title, f.detail)
        except Exception as e:  # el vigilante nunca se cae por una ronda fallida
            log.error("ronda del vigilante falló: %r", e)
        for _ in range(int(every_s // 5) or 1):
            if stop.wait(5):
                break
            wd.flush()
