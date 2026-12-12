# MGP Proxy

Un servidor proxy ultra-ligero construido con [Hono](https://hono.dev/) y Node.js.
Actúa como escudo entre el frontend/backend principal y la API de la Municipalidad de General Pueyrredon (MGP), protegiendo contra baneos y colapsos mediante:

- **Rate Limiting Inteligente:** Limita a 2 peticiones por segundo usando el algoritmo Token Bucket.
- **Singleflight:** Si múltiples usuarios piden el arribo del mismo colectivo simultáneamente, solo 1 petición va a la Muni y el resultado se comparte con el resto.
- **Circuit Breaker:** Si la Muni empieza a devolver errores, el circuito se abre y usa respuestas cacheadas (Stale Cache) para no sobrecargar la API pública.
- **Caché en Memoria (LRU):** Respuestas instantáneas para paradas consultadas recientemente.

## 🚪 Por dónde entra a la MGP

La MGP expone dos web services distintos, y el proxy usa el segundo:

| | `apps/app_cuando_llegaV670/appWS.php` | `app_cuando_llega/webWS.php` ✅ |
|---|---|---|
| Quién lo usa | La app Cordova oficial | El SPA web oficial |
| Autenticación | Token RSA + `registro.php` | Sesión de navegador |
| Estado | **Inutilizable**: Cloudflare le devuelve 429 permanente | Operativo |
| Barrera | — | Managed challenge de Cloudflare |

El camino V670 quedó bloqueado por una regla de Cloudflare sobre `appWS.php`: devuelve
`429 Too Many Requests` con `retry-after: 30` que nunca se cumple. No es rate limiting
propio — se verificó que un Chrome real, con `cf_clearance` válido y `registro.php`
respondiendo 200, recibe exactamente el mismo 429. Sigue disponible con
`MGP_TRANSPORT=v670` por si algún día se libera esa regla.

El WS web no tiene esa regla; su única barrera es el challenge de Cloudflare.

### Cómo se pasa el challenge

Cloudflare pasó a un **Turnstile no-interactivo**. Un Chrome automatizado por CDP (el
approach viejo de este proxy) nunca lo resolvía headless, y ni con un display real lo
pasaba de forma confiable — medido, se quedó sin funcionar. La solución que sí anda:
[Scrapling](https://github.com/D4Vinci/Scrapling) con `patchright` (un fork "stealth" de
Playwright), que resuelve el Turnstile **headless** en unos 10 segundos.

La otra diferencia con el approach viejo: en vez de extraer `cf_clearance` y repetirla
con `fetch()` de Node (lo que andaba con el challenge anterior, pero no hay garantía
de que siga sirviendo contra Turnstile — puede validar más señales que la cookie sola,
como el fingerprint TLS/HTTP2), **cada request se hace adentro del navegador** con
`page.evaluate(fetch(...))`, igual que el SPA oficial:

```
Node (proxy)  ◄──stdin/stdout, JSON por línea──►  bridge/bridge.py (Scrapling)
                                                          │
                                          navegador headless (patchright)
                                                          │
                                          fetch('webWS.php') desde la página
```

El bridge es un subproceso Python de larga vida (`bridge/bridge.py`) que el proxy
arranca solo. Mantiene una sesión de navegador viva y la renueva en segundo plano **cuando
la clearance está por vencer**: Cloudflare pone el vencimiento en la cookie `cf_clearance`,
el bridge lo reporta en cada init y el proxy agenda la próxima contra eso
(`MGP_BRIDGE_RENEW_MARGIN_MS` antes, acotado entre `MGP_BRIDGE_RENEW_MIN_MS` y
`MGP_BRIDGE_RENEW_MAX_MS`). Si la cookie no trae vencimiento propio, cae al intervalo fijo
de `MGP_BRIDGE_RENEW_MS` (~9 min).

Cloudflare sólo entrega una clearance nueva cuando challengea, y no challengea mientras la
vieja siga válida: por eso el margen es corto y, si un intento vuelve con el mismo
`expires` (revalidó, no renovó), el siguiente se agenda **apenas pasado el vencimiento**,
que es donde el challenge está garantizado. Así el ciclo termina siempre en una renovación
de verdad y no en un 403 atendido por el camino reactivo.

Antes se renovaba cada ~9 minutos y punto, y eso era caro al pedo: si Cloudflare no
challengea, el re-fetch de la entrada devuelve la misma cookie con el mismo vencimiento
—se revalida, no se renueva— así que se pagaba el hueco de la renovación sin ganar un
segundo de vigencia. Con un "Challenge Passage" de 30 minutos son ~3 renovaciones inútiles
por cada una que sirve.

La renovación intenta primero **en caliente**: le vuelve a pedir el challenge a la sesión
que ya está abierta, sin reiniciar Chromium. Medido en el A22 de producción, un init
completo son ~20s de los cuales ~11s son sólo levantar el navegador, así que saltearse
eso es más de la mitad del costo. Si la renovación en caliente no devuelve `cf_clearance`
(o falla), cae al camino completo: cerrar la sesión y abrir una nueva. Ese orden —cerrar
antes de abrir— es a propósito: la API sync de Playwright/patchright no tolera dos
sesiones abiertas a la vez en el mismo proceso. La renovación en caliente no cae en eso
porque no abre una segunda sesión, reusa la única que hay. Se puede desactivar con
`MGP_BRIDGE_HOT_RENEW=0`.

**Mientras haya un init en curso, las requests no esperan.** Antes se encolaban detrás y
el usuario pagaba el challenge entero (en producción se midieron requests de 81s, y un
p99 de 85.974 ms contra un `MGP_CHALLENGE_TIMEOUT_MS` de 90.000 que no era casualidad).
Ahora se rechazan al toque con `bridge_initializing`, que `mgpQueue.ts` no cuenta para el
circuit breaker y que hace que se sirva caché stale. La única excepción es el arranque en
frío, donde no hay nada que servir y sí se espera. Lo mismo si una respuesta huele a
challenge (403/503 o HTML de "Just a moment"): dispara el re-init en segundo plano en vez
de reintentar en línea.

Como el bridge sólo procesa un comando por vez (no hay pipelining), toda request pasa
por una cola FIFO. Tres cosas la protegen para que una renovación o una ráfaga no
terminen tirando el circuit breaker general (`src/lib/mgpQueue.ts`):

- La renovación evita meterse a la fuerza en medio de tráfico: si hay algo en cola,
  reintenta en unos segundos (hasta un techo, para no postergarse para siempre).
- Por encima de `MGP_BRIDGE_MAX_QUEUE` (6 por defecto) requests esperando turno, las
  nuevas se rechazan rápido con `bridge_busy` en vez de sumarse a una fila sin techo.
- `bridge_busy` no cuenta para el circuit breaker: significa que el bridge está
  saturado, no que MGP esté fallando, así que `mgpQueue.ts` lo deja pasar sin sumar a
  `consecutiveErrors`. El resto de los errores (los que sí vienen de una respuesta real
  de MGP) siguen contando normal.

Ver `src/lib/mgpBridge.ts` (el lado Node: spawn del subproceso, cola de comandos,
renovación, tope de cola) y `bridge/bridge.py` (el lado Python: Scrapling + la llamada
real).

### Solver alternativo: ZenRows

`MGP_BRIDGE_SOLVER=zenrows` cambia quién resuelve el Turnstile: en vez del Chromium local,
una sesión de browser hosteada por [ZenRows](https://www.zenrows.com) (`bridge/bridge_zenrows.py`).
Se capturan `cf_clearance` + `PHPSESSID` + User-Agent, la sesión remota se cierra, y cada
request se repite con `curl_cffi`. No hace falta Chromium ni Scrapling instalados, pero sí
`ZENROWS_API_KEY` y un plan que incluya el servicio de browser: sin eso cada init vuelve
`402 AUTH012` y todas las requests terminan en 502. El default es `scrapling`, aunque
`ZENROWS_API_KEY` esté seteada. El protocolo con Node es el mismo en los dos modos.

### Fast path con `curl_cffi` (experimental, apagado por default)

Esa serialización es hoy el cuello de botella real: medido en producción sobre 30 días,
el p50 está en ~570 ms pero el p95 en ~61 s, y el 25 % de las requests termina en 502
(mayormente `circuit_open` detrás de `bridge_busy`). MGP no es el problema — su okRate es
93,6 % y nunca devolvió 429.

La hipótesis del fast path: el navegador es imprescindible para **resolver** el Turnstile,
pero no para **usar** el resultado. Con `MGP_BRIDGE_FAST_FETCH=1`, después de cada init el
bridge guarda las cookies (`cf_clearance` + `PHPSESSID`) y el User-Agent reales, y repite
las requests con [`curl_cffi`](https://github.com/lexiforest/curl_cffi), que imita el
fingerprint TLS/HTTP2 de Chrome. Eso ataca justo la objeción que descartaba reusar la
cookie con `fetch()` de Node (que Turnstile valide más señales que la cookie sola), y saca
cada request del navegador, que es lo que las serializa.

La red de seguridad no es opcional: si `curl_cffi` recibe 403/503 o el HTML de "Just a
moment", esa request **cae al camino de siempre** (`page.evaluate`) y el fast path queda
apagado hasta el próximo init, que lo vuelve a prender con credenciales frescas. Si
Cloudflare invalida la clearance se pierde velocidad, nunca capacidad. Un error de red
transitorio también cae al navegador, pero sin apagar el atajo.

El atajo tampoco se manda **mientras hay un init en curso**, aunque no use el navegador:
`bridge.py` lee stdin en serie y atiende el init en el hilo principal, así que una request
mandada en esa ventana queda dormida en el pipe hasta que el init termine — y si eso pasa
los 15 s de `MGP_BRIDGE_FETCH_TIMEOUT_MS` vuelve como `bridge_timeout`, que sí cuenta para
el circuit breaker. Preferimos servir stale, que es gratis.

Antes de prenderlo en producción hay que correr `bridge/spike_curl_cffi.py`, que resuelve
el challenge una vez y compara la misma consulta por los dos caminos (más latencia y una
prueba de 5 requests en paralelo). El `impersonate` que gane el spike va en
`MGP_BRIDGE_FAST_IMPERSONATE`:

```bash
bridge/.venv/bin/python bridge/spike_curl_cffi.py
```

Con el flag apagado (el default) `bridge.py` se comporta exactamente como antes: no
captura credenciales en el init ni importa nada del fast path.

## 🚀 Formas de desplegarlo

### A. PC / servidor Linux

Hace falta Node 22+ y Python 3.10+ (no hace falta Chrome del sistema: patchright baja su
propio Chromium). Ojo en macOS: el `python3` del sistema es 3.9 y Scrapling no instala ahí.
`setup:bridge` busca solo el primer Python >= 3.10 del PATH (`python3.13` … `python3`), y
se le puede pasar uno a mano con `PYTHON=/ruta/a/python3.12 npm run setup:bridge`. El
bridge corre en un venv aparte, en `bridge/`:

```bash
npm install
npm run setup:bridge   # crea bridge/.venv, instala Scrapling y baja Chromium
npm start
```

`setup:bridge` (`bridge/setup.sh`) es un atajo de:

```bash
python3.12 -m venv bridge/.venv   # cualquier Python >= 3.10
bridge/.venv/bin/pip install -r bridge/requirements.txt
bridge/.venv/bin/patchright install chromium
```

No hace falta display ni `xvfb`: el Turnstile se resuelve headless.

### B. Docker / VPS / Render

```bash
docker build -t mgp-proxy .
docker run -p 4000:4000 mgp-proxy
```

El `Dockerfile` instala el venv del bridge y su Chromium en la imagen. `render.yaml`
tiene la config lista para Render — el health check pega a `/stats/data`.

No está verificado cuánta RAM pide `patchright` en un contenedor de 512 MB reales (el
approach viejo, con Chrome real + Xvfb, confirmadamente no entraba ahí). Si el
contenedor muere por OOM, la salida es subir de plan; el timeout del challenge
(`MGP_CHALLENGE_TIMEOUT_MS`) ya viene generoso por si la CPU es lenta.

### C. Celu / Termux

Termux nativo no sirve directo: es un entorno Android/bionic, no una distro Linux
estándar, y el Chromium que baja `patchright` es un build glibc que no corre ahí. Hace
falta `proot-distro` para tener una Debian ARM64 de verdad adentro del teléfono — Debian
arm64 es plataforma [oficialmente soportada por
Playwright](https://playwright.dev/docs/intro#system-requirements) (la base de
`patchright`), y ya es el mismo entorno que este repo usaba con el approach viejo (donde
Chromium corría bien; lo único que fallaba era el CDP crudo sin poder resolver el
Turnstile, no la plataforma). Dicho esto, **no está probado en un Android real** — si lo
corrés, contá cómo te fue.

```bash
pkg install proot-distro
proot-distro install debian
proot-distro login debian
```

Ya adentro de la Debian:

```bash
apt update && apt install -y curl git python3 python3-venv python3-pip
# el nodejs de apt suele quedar viejo; Node 22+ vía nodesource
curl -fsSL https://deb.nodesource.com/setup_22.x | bash - && apt install -y nodejs

git clone https://github.com/Celiz/mgp-proxy && cd mgp-proxy
npm install
npm run setup:bridge   # crea bridge/.venv, instala Scrapling y baja Chromium
npm start
```

Es la misma receta que la Opción A — no hace falta nada extra por estar en el teléfono
(sin display, sin `xvfb`: el Turnstile se resuelve headless). Si `patchright install
chromium` no encuentra build para la arquitectura del teléfono, la salida es instalar
`chromium` por `apt` y apuntar el bridge a ese binario con `MGP_BRIDGE_PYTHON` +
adaptando `bridge/bridge.py` para pasarle `executable_path` a `StealthySession` — no
debería hacer falta si Debian arm64 sigue estando soportado, pero queda como plan B.

## ⚙️ Variables de entorno

| Variable | Default | Para qué |
|---|---|---|
| `PORT` / `HOST` | `4000` / `0.0.0.0` | Dónde escucha |
| `MGP_TRANSPORT` | `web` | `web` (WS web vía bridge) o `v670` (app Cordova, hoy bloqueado) |
| `ADMIN_TOKEN` | — | Habilita `POST /admin/bridge/restart`. Sin esto, el endpoint responde 403 |
| `MGP_BRIDGE_SOLVER` | `scrapling` | Quién resuelve el Turnstile: `scrapling` (Chromium local headless) o `zenrows` (browser hosteado, necesita `ZENROWS_API_KEY` con el servicio de browser en el plan) |
| `ZENROWS_API_KEY` | — | Sólo con `MGP_BRIDGE_SOLVER=zenrows` |
| `MGP_BRIDGE_PYTHON` | `bridge/.venv/bin/python3` | Ruta al intérprete Python del bridge |
| `MGP_CHALLENGE_TIMEOUT_MS` | `90000` | Techo para resolver el Turnstile (medido: ~10s en una PC, ~23s en un Mac en dic. 2026 cuando el Turnstile sale "interactive" y hay que resolverlo dos veces) |
| `MGP_BRIDGE_FETCH_TIMEOUT_MS` | `15000` | Timeout de cada request a `webWS.php` vía el bridge |
| `MGP_BRIDGE_RENEW_MS` | `540000` (9 min) | Cada cuánto renueva **si la clearance no dice cuándo vence**. Con vencimiento conocido manda ese |
| `MGP_BRIDGE_RENEW_MARGIN_MS` | `30000` (30 s) | Cuánto antes del vencimiento de `cf_clearance` se renueva. Corto a propósito: Cloudflare no da cookie nueva mientras la vieja siga válida |
| `MGP_BRIDGE_RENEW_MIN_MS` | `60000` (1 min) | Piso de la renovación agendada por vencimiento |
| `MGP_BRIDGE_RENEW_MAX_MS` | `1800000` (30 min) | Techo de la renovación agendada por vencimiento |
| `MGP_BRIDGE_HOT_RENEW` | `1` (prendido) | Renovar la clearance sobre la sesión viva en vez de reiniciar Chromium. `0` lo apaga y vuelve al camino completo |
| `MGP_BRIDGE_NETWORK_IDLE` | `0` (apagado) | Esperar red quieta al pedir el challenge. Apagado a propósito: prendido sumaba ~60s muertos por init (medido). `1` lo vuelve a prender |
| `MGP_BRIDGE_MAX_QUEUE` | `6` | Tope de requests esperando turno en el bridge antes de rechazar rápido con `bridge_busy` |
| `MGP_BRIDGE_FAST_FETCH` | apagado | Fast path experimental: repite las requests con `curl_cffi` en vez de pasarlas por el navegador. Prender con `1`/`true`. Ante un challenge cae solo al camino de siempre |
| `MGP_BRIDGE_FAST_IMPERSONATE` | auto | Qué Chrome imita `curl_cffi` (`chrome131`, `chrome124`, …). Por defecto lo deduce del User-Agent real; usar el que gane `bridge/spike_curl_cffi.py` |
| `MGP_RSA_PUBKEY` / `MGP_SHARED_KEY` | — | Sólo con `MGP_TRANSPORT=v670` |
| `ALLOWED_ORIGINS` | todos | Lista separada por comas para CORS |

## 🌐 Exponer a Internet (Túnel de Cloudflare)

Para que tu backend en la nube pueda comunicarse con el proxy local:

```bash
pkg install cloudflared
cloudflared tunnel --url http://localhost:4000
```

Buscá la URL que termina en `.trycloudflare.com` y configurala como `MGP_PROXY_URL` en
tu backend principal. Para una URL fija:

```bash
cloudflared tunnel login
cloudflared tunnel create bondi-proxy
cloudflared tunnel route dns bondi-proxy proxy.tudominio.com
cloudflared tunnel run bondi-proxy
```

## 📊 Monitoreo

- `GET /stats` — dashboard en vivo (requests, caché, breaker, estado del bridge)
- `GET /stats/data` — el mismo snapshot en JSON (incluye `bridge: { ready, restarts, lastError, ... }`)
- `GET /stats/analytics` — analytics de producto (persistente)

## 🔌 Endpoints

| Ruta | Método | Descripción |
|---|---|---|
| `/` | POST | Proxy principal, body `application/x-www-form-urlencoded` |
| `/mgp/:accion` | GET | Igual pero por querystring |
| `/admin/bridge/restart` | POST | Fuerza un re-init del bridge. Requiere `x-admin-token` |

### Acciones del WS (`accion=`)

| Acción | Params |
|---|---|
| `RecuperarLineaPorCuandoLlega` | — |
| `RecuperarCallesPrincipalPorLinea` | `codLinea` |
| `RecuperarInterseccionPorLineaYCalle` | `codLinea`, `codCalle` |
| `RecuperarParadasConBanderaPorLineaCalleEInterseccion` | `codLinea`, `codCalle`, `codInterseccion` |
| `RecuperarParadasConBanderaYDestinoPorLinea` | `codLinea`, `isSublinea` |
| `RecuperarRecorridoParaMapaAbrevYAmpliPorEntidadYLinea` | `codLinea`, `isSublinea` |
| `RecuperarBanderasAsociadasAParada` | `identificadorParada` |
| `RecuperarProximosArribosW` | `identificadorParada`, `codigoLineaParada` |

Ojo con `identificadorParada`: es el campo `Identificador` de la parada (`P3608`), no su
`Codigo` numérico — con el código el WS responde "Parada inexistente".
