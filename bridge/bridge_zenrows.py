"""
Solver ZenRows del bridge MGP (MGP_BRIDGE_SOLVER=zenrows; el default es
Scrapling, ver bridge.py, que es el entrypoint y despacha acá).

Resuelve el Turnstile de Cloudflare con una sesión de
browser hosteada por ZenRows (https://mcp.zenrows.com/browser/sessions) y
repite las requests reales con curl_cffi, sin navegador local.

Por qué existe además de Scrapling/patchright (bridge.py): patchright resolvía el Turnstile bien, pero corría un
Chromium local -- instalación pesada (system deps de Debian, ~150MB de
Chromium), memoria bajo presión en el free tier de Render, y toda una capa de
"renovación en caliente" que sólo existía para evitar pagar los ~11s de
arranque de ese Chromium en cada init. ZenRows hostea el navegador: no hay
Chromium que instalar ni sesión local que mantener viva, así que esa capa
entera desaparece -- cada init abre una sesión nueva, la usa unos segundos y
la cierra.

Lo que SÍ se mantiene igual, porque ya estaba probado que funciona
(`bridge/spike_curl_cffi.py`): el navegador -- local antes,
de ZenRows acá -- es imprescindible para RESOLVER el Turnstile, pero no para
USAR el resultado. Después de resolverlo se guardan cf_clearance + PHPSESSID
+ el User-Agent real, y CADA fetch a webWS.php se hace con curl_cffi, que
imita el fingerprint TLS/HTTP2 de Chrome, en vez de pasar por el navegador.
Eso es lo que mantiene el costo en créditos de ZenRows acotado al init (una
vez cada varios minutos, cuando vence cf_clearance) y no a cada request.

Si curl_cffi encuentra un challenge (Cloudflare invalidó la clearance), no
hay navegador local al que caer: se contesta 503 con `needsReinit` y el que
arregla la sesión es el próximo init (el reactivo que dispara mgpBridge.ts,
o la renovación proactiva).

Protocolo: una línea JSON por comando en stdin, una línea JSON de respuesta
por stdout. No hay pipelining -- quien hable con este proceso debe esperar la
respuesta antes de mandar el siguiente comando (lo serializa mgpBridge.ts).
"""

from __future__ import annotations

import os
import re
import sys
import json
import time
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor

from curl_cffi import requests as curl_requests

ENTRY_URL = "https://appsl.mardelplata.gob.ar/app_cuando_llega/web/cuando.php"
WS_URL = "https://appsl.mardelplata.gob.ar/app_cuando_llega/webWS.php"
REFERER_URL = "https://appsl.mardelplata.gob.ar/app_cuando_llega/cuando.php"
ORIGIN = "https://appsl.mardelplata.gob.ar"

# --- ZenRows Browser Sessions API -------------------------------------------

ZENROWS_API_KEY = os.environ.get("ZENROWS_API_KEY", "").strip()
ZENROWS_BROWSER_BASE = "https://mcp.zenrows.com"
# Geo-targeting opcional para la sesión de ZenRows. Vacío = sin pedir país
# particular (lo que ya se probó funcionando contra la MGP).
ZENROWS_PROXY_COUNTRY = os.environ.get("MGP_BRIDGE_ZENROWS_PROXY_COUNTRY", "").strip()
# Techo para que aparezca cf_clearance después de navegar. El Turnstile tarda
# unos segundos en resolverse del lado del cliente incluso después de que
# `navigate` devuelve, así que hace falta hacer polling en vez de asumir que
# ya está listo (medido: ~8s contra la MGP).
ZENROWS_SOLVE_TIMEOUT_S = int(os.environ.get("MGP_BRIDGE_ZENROWS_TIMEOUT_S", "30"))
ZENROWS_POLL_INTERVAL_S = 1.5
ZENROWS_CALL_TIMEOUT_S = 20

# --- curl_cffi fast path: repetir las requests fuera del navegador ---------

# Qué Chrome imita curl_cffi. Vacío = deducido del User-Agent real.
FAST_IMPERSONATE = os.environ.get("MGP_BRIDGE_FAST_IMPERSONATE", "").strip()
# Por debajo de MGP_BRIDGE_FETCH_TIMEOUT_MS (15s del lado Node), para que un
# curl colgado todavía deje margen antes de que Node lo dé por bridge_timeout.
FAST_TIMEOUT_S = 8
# Cuántas requests pueden estar en vuelo a la vez. Son llamadas de red vía
# curl_cffi y nada más -- no hay navegador que serialice. El cuello de
# botella real es MGP, y Node ya tiene su propio rate limit (mgpQueue.ts, 2
# rps); esto sólo evita que una request espere a que termine la anterior.
FAST_WORKERS = max(1, int(os.environ.get("MGP_BRIDGE_FAST_WORKERS", "4")))

# stdout lo comparten el hilo principal y los del pool. Sin esto dos
# respuestas pueden entrelazarse en la misma línea y el lado Node descarta
# las dos.
_stdout_lock = threading.Lock()


def parece_challenge(status: int, texto: str) -> bool:
    """Mismo criterio que `pareceChallenge` en src/lib/mgpBridge.ts."""
    if status in (403, 503):
        return True
    head = texto.lstrip()[:400].lower()
    return head.startswith("<") and (
        "just a moment" in head or "un momento" in head or "cf-" in head
    )


def targets_impersonate() -> set:
    """Los `impersonate` que conoce la versión de curl_cffi instalada."""
    try:
        from typing import get_args

        from curl_cffi.requests.impersonate import BrowserTypeLiteral

        return set(get_args(BrowserTypeLiteral))
    except Exception:
        return set()


def respuesta(data: dict, msg_id=None):
    """
    Una línea JSON por respuesta. `msg_id` viaja de vuelta tal cual vino para
    que el lado Node pueda aparear pedido y respuesta (ver mgpBridge.ts).
    """
    if msg_id is not None:
        data = {**data, "id": msg_id}
    linea = json.dumps(data) + "\n"
    with _stdout_lock:
        sys.stdout.write(linea)
        sys.stdout.flush()


def log(msg: str):
    print(f"[bridge] {msg}", file=sys.stderr, flush=True)


def _zr_call(method: str, path: str, body: dict | None = None) -> dict:
    """
    Una llamada a la Browser Sessions API de ZenRows. Bearer auth, JSON en
    ambos sentidos -- mismo contrato que usa el propio `@zenrows/cli` contra
    `mcp.zenrows.com/browser/sessions/*` (no hay SDK oficial en Python, así
    que se habla el REST directo).
    """
    resp = curl_requests.request(
        method,
        f"{ZENROWS_BROWSER_BASE}{path}",
        headers={"Authorization": f"Bearer {ZENROWS_API_KEY}", "Accept": "application/json"},
        json=body,
        timeout=ZENROWS_CALL_TIMEOUT_S,
    )
    if not (200 <= resp.status_code < 300):
        raise RuntimeError(f"ZenRows {method} {path} devolvió {resp.status_code}: {resp.text[:200]}")
    return resp.json() if resp.text else {}


class Bridge:
    def __init__(self):
        # Credenciales del fast path: lo único que este proceso guarda entre
        # requests. No hay sesión de navegador que mantener viva -- ni local
        # (ya no hay Chromium) ni remota (la de ZenRows se cierra apenas
        # termina el init).
        self.cookies: dict = {}
        self.user_agent: str | None = None
        self.impersonate: str | None = None
        # Cloudflare rechazó la clearance: fast path apagado hasta el
        # próximo init que capture credenciales nuevas.
        self.fast_stale = False

    def init(self, forzado: bool = False) -> dict:
        """
        Abre una sesión de browser en ZenRows, resuelve el Turnstile contra
        ENTRY_URL y captura cf_clearance + PHPSESSID + User-Agent. La sesión
        se cierra apenas se tienen las credenciales -- no hace falta después,
        porque las requests reales las repite curl_cffi.

        `forzado` no cambia nada acá: a diferencia del Chromium local, que
        convenía reusar (ver `_renovar_en_caliente` en bridge.py), abrir una sesión de ZenRows es la operación normal
        y cada init la hace de cero, así que siempre es "forzado". El
        parámetro se acepta igual para no tener que tocar mgpBridge.ts, que
        lo manda en cada init reactivo.
        """
        if not ZENROWS_API_KEY:
            raise RuntimeError("ZENROWS_API_KEY no configurada")

        t0 = time.monotonic()
        body = {"proxy_country": ZENROWS_PROXY_COUNTRY} if ZENROWS_PROXY_COUNTRY else {}
        session = _zr_call("POST", "/browser/sessions", body)
        session_id = session["session_id"]
        try:
            _zr_call("POST", f"/browser/sessions/{session_id}/navigate", {"url": ENTRY_URL})
            cookies = self._esperar_clearance(session_id)
            ua_resp = _zr_call("POST", f"/browser/sessions/{session_id}/evaluate", {"script": "navigator.userAgent"})
            user_agent = ua_resp.get("result")
        finally:
            try:
                _zr_call("DELETE", f"/browser/sessions/{session_id}")
            except Exception as e:
                log(f"no pude cerrar la sesión de ZenRows {session_id}: {e}")

        if not user_agent:
            raise RuntimeError("ZenRows no devolvió User-Agent")

        self.cookies = {name: c["value"] for name, c in cookies.items()}
        self.user_agent = user_agent
        self.impersonate = self._elegir_impersonate(user_agent)
        self.fast_stale = False

        expira_ms = self._clearance_expira_ms(cookies["cf_clearance"])
        php_sess_id = self.cookies.get("PHPSESSID")
        log(
            f"init ZenRows: {time.monotonic() - t0:.1f}s, PHPSESSID={php_sess_id}, "
            f"impersonate={self.impersonate}{self._vencimiento_log(expira_ms)}"
        )
        return {"ok": True, "phpSessId": php_sess_id, "clearanceExpiresAt": expira_ms}

    def _esperar_clearance(self, session_id: str) -> dict:
        """
        Poll de cookies hasta que aparezca cf_clearance. `navigate` devuelve
        en cuanto carga el DOM, pero el Turnstile todavía tarda unos segundos
        en resolverse del lado del cliente -- verificado a mano contra la
        MGP: justo después de navegar el título seguía siendo el de espera
        ("Tunggu sebentar..."), y recién unos segundos después aparecía
        cf_clearance.
        """
        # Se espera a las dos: medido contra la MGP, cf_clearance puede
        # aparecer un instante antes que PHPSESSID (el PHP recién arranca la
        # sesión en la respuesta que Cloudflare deja pasar una vez resuelto
        # el Turnstile). Devolver apenas aparece cf_clearance se quedaba sin
        # PHPSESSID.
        deadline = time.monotonic() + ZENROWS_SOLVE_TIMEOUT_S
        while True:
            raw = _zr_call("GET", f"/browser/sessions/{session_id}/cookies").get("cookies", [])
            cookies = {c["name"]: c for c in raw if "mardelplata.gob.ar" in c.get("domain", "")}
            if "cf_clearance" in cookies and "PHPSESSID" in cookies:
                return cookies
            if time.monotonic() >= deadline:
                if "cf_clearance" in cookies:
                    log("timeout esperando PHPSESSID, sigo sólo con cf_clearance")
                    return cookies
                raise RuntimeError("timeout esperando cf_clearance de ZenRows")
            time.sleep(ZENROWS_POLL_INTERVAL_S)

    @staticmethod
    def _clearance_expira_ms(cf_clearance_cookie: dict) -> int | None:
        """
        Cuándo vence la clearance, en epoch ms, o None si no se sabe. Mismo
        campo que devolvía Playwright/patchright (`expires`, en segundos, o
        ausente/-1 para cookie de sesión): ZenRows hostea el mismo Chromium
        vía CDP, así que el formato es el mismo.
        """
        expires = cf_clearance_cookie.get("expires")
        if not isinstance(expires, (int, float)) or expires <= 0:
            return None
        return int(expires * 1000)

    @staticmethod
    def _vencimiento_log(expira_ms: int | None) -> str:
        if expira_ms is None:
            return " (clearance sin vencimiento propio)"
        faltan_min = (expira_ms / 1000 - time.time()) / 60
        return f" (clearance vence en {faltan_min:.1f} min)"

    @staticmethod
    def _elegir_impersonate(user_agent: str) -> str:
        """
        curl_cffi tiene que imitar la MISMA versión de Chrome que trae el
        navegador de ZenRows: si el fingerprint TLS no coincide con el
        User-Agent, Cloudflare lo nota. Si la versión exacta no está entre
        las que soporta la curl_cffi instalada, cae a "chrome" (la última que
        tenga). Se puede fijar a mano con MGP_BRIDGE_FAST_IMPERSONATE.
        """
        if FAST_IMPERSONATE:
            return FAST_IMPERSONATE
        m = re.search(r"Chrome/(\d+)", user_agent)
        if m and f"chrome{m.group(1)}" in targets_impersonate():
            return f"chrome{m.group(1)}"
        return "chrome"

    def _headers_spa(self) -> dict:
        """
        Los mismos headers que manda el fetch() del SPA oficial. `Origin` va
        porque Chrome lo agrega en todo POST aunque sea same-origin, y
        `Accept: */*` es el default de fetch(). El resto (sec-ch-ua, orden de
        headers, ALPN) lo pone curl_cffi con impersonate.
        """
        return {
            "User-Agent": self.user_agent,
            "Accept": "*/*",
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "X-Requested-With": "XMLHttpRequest",
            "Origin": ORIGIN,
            "Referer": REFERER_URL,
        }

    def _fast_disponible(self) -> bool:
        return not self.fast_stale and bool(self.cookies) and bool(self.user_agent)

    def fetch(self, body: str, permitir_fast: bool = True) -> dict:
        """
        No hay navegador al que caer si curl_cffi falla: sin sesión local ni
        remota viva, lo único que se puede hacer es avisarle a Node que la
        sesión no sirve (`needsReinit`) para que dispare un init nuevo. El
        próximo `fetch` que llegue después de esa reinicialización vuelve a
        tener `_fast_disponible()` en true.
        """
        if permitir_fast and self._fast_disponible():
            rapida = self._fetch_rapido(body)
            if rapida is not None:
                return rapida

        return {
            "status": 503,
            "body": json.dumps({"error": "sin_sesion_valida"}),
            "headers": {},
            "needsReinit": True,
        }

    def _fetch_rapido(self, body: str) -> dict | None:
        """
        La request real a webWS.php, fuera de cualquier navegador. Devuelve
        None cuando hay que rendirse (error de red, o Cloudflare rechazando):
        el que llama decide qué hacer con eso.
        """
        try:
            resp = curl_requests.post(
                WS_URL,
                data=body,
                cookies=self.cookies,
                headers=self._headers_spa(),
                impersonate=self.impersonate,
                timeout=FAST_TIMEOUT_S,
            )
        except Exception as e:
            log(f"fast: {type(e).__name__}: {e}")
            return None

        texto = resp.text
        if parece_challenge(resp.status_code, texto):
            log(f"fast: challenge (status={resp.status_code}), apago el fast path hasta el próximo init")
            self.fast_stale = True
            return None

        log(f"  fast status={resp.status_code} body={texto[:80]}")
        return {
            "status": resp.status_code,
            "body": texto,
            "headers": {k.lower(): v for k, v in resp.headers.items()},
        }


def con_estado(bridge: "Bridge", data: dict) -> dict:
    """
    `fastReady` le dice al lado Node si este comando se puede mandar sin
    pasar por su mutex. Viaja en cada respuesta porque el estado cambia
    solo: un challenge apaga el fast path hasta el próximo init, y Node
    necesita enterarse sin tener que preguntar.
    """
    return {**data, "fastReady": bridge._fast_disponible()}


def atender_fast(bridge: "Bridge", body: str, msg_id):
    """
    Atiende un fetch en un hilo del pool. Si curl_cffi no sirvió, devuelve
    `retrySerial` y el lado Node reenvía el mismo body por el camino serial
    (con `noFast`, para no volver a intentar curl_cffi y quedar en loop).
    """
    try:
        rapida = bridge._fetch_rapido(body)
    except Exception:
        log(traceback.format_exc())
        rapida = None

    if rapida is None:
        respuesta({"retrySerial": True, "fastReady": bridge._fast_disponible()}, msg_id)
        return
    respuesta(con_estado(bridge, rapida), msg_id)


def main():
    bridge = Bridge()
    log("Bridge ready (ZenRows resuelve el Turnstile, curl_cffi repite las requests)")
    if not ZENROWS_API_KEY:
        log("ADVERTENCIA: falta ZENROWS_API_KEY -- todo init va a fallar")
    log(f"fast workers: {FAST_WORKERS}")

    pool = ThreadPoolExecutor(max_workers=FAST_WORKERS, thread_name_prefix="fast")

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError as e:
            respuesta({"error": f"Invalid JSON: {e}"})
            continue

        cmd = msg.get("cmd")
        msg_id = msg.get("id")
        try:
            if cmd == "init":
                respuesta(con_estado(bridge, bridge.init(bool(msg.get("force")))), msg_id)
            elif cmd == "fetch":
                # El fast path se va al pool y deja el loop libre para seguir
                # leyendo stdin. `noFast` (el reintento serial) se atiende
                # acá mismo -- sin navegador al que caer, sólo confirma que
                # no hay sesión y le pide a Node que re-inicialice.
                noFast = bool(msg.get("noFast"))
                if bridge._fast_disponible() and not noFast:
                    pool.submit(atender_fast, bridge, msg["body"], msg_id)
                else:
                    respuesta(con_estado(bridge, bridge.fetch(msg["body"], not noFast)), msg_id)
            elif cmd == "shutdown":
                log("Shutting down...")
                pool.shutdown(wait=False)
                respuesta({"ok": True}, msg_id)
                break
            else:
                respuesta({"error": f"Unknown cmd: {cmd}"}, msg_id)
        except Exception as e:
            log(traceback.format_exc())
            respuesta({"error": str(e)}, msg_id)


if __name__ == "__main__":
    main()
