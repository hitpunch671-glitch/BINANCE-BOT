"""
Escáner personal de volumen en BingX (futuros perpetuos USDT) con alertas a tu Telegram.
NO ejecuta órdenes. Solo te avisa para que decidas tú manualmente.

Todos los datos vienen de BingX (el exchange donde operas):
  - WebSocket público de futuros: velas de 1 minuto en tiempo real (push, sin polling).
  - REST público: lista de contratos y precarga de volumen al arrancar.

Velocidad (v3):
  - Aviso dentro de la vela (INTRABAR=1): salta en cuanto se cumplen las condiciones.
  - Ventana móvil de 60 s (ROLLING=1): detecta también pumps que cruzan el cambio de minuto.
  - Las alertas salen por una cola propia, sin esperar a seguimientos ni mensajes de estado.
  - Conexión con Telegram siempre caliente (keep-alive) y reintento inmediato si falla el envío.
  - El log muestra cuántos ms pasan desde que llega la vela hasta que Telegram confirma.

A los 15 y 60 min de cada alerta te manda un seguimiento: qué hizo el precio y si un long
o un short habría ganado (descontando comisiones/slippage), con un acumulado.
"""
import asyncio
import collections
import gzip
import json
import logging
import os
import time
import uuid
import zlib

import httpx
import websockets

TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
TELEGRAM_API = os.environ.get("TELEGRAM_API", "https://api.telegram.org")
QUOTE = "USDT"
INTERVAL = "1m"                                           # la lógica trabaja en minutos
WINDOW = int(os.environ.get("WINDOW", "20"))              # minutos de referencia para el promedio
VOL_RATIO = float(os.environ.get("VOL_RATIO", "3"))       # volumen vs. promedio
MIN_MOVE = float(os.environ.get("MIN_MOVE", "0.02"))      # subida mínima de la vela
MIN_QUOTE_VOL = float(os.environ.get("MIN_QUOTE_VOL", "50000"))  # volumen mínimo en USDT
COOLDOWN = int(os.environ.get("COOLDOWN", "900"))         # segundos entre alertas por par
STREAMS_PER_CONN = int(os.environ.get("STREAMS_PER_CONN", "100"))
INTRABAR = os.environ.get("INTRABAR", "1") == "1"         # 1 = avisar dentro de la vela; 0 = al cerrar
ROLLING = os.environ.get("ROLLING", "1") == "1"           # 1 = además, ventana móvil de 60 s (solo con INTRABAR=1)
ROLL_SECONDS = 60

# Seguimiento posterior a cada alerta
FOLLOWUPS = sorted({float(x) for x in os.environ.get("FOLLOWUPS", "15,60").split(",") if x.strip()})  # minutos
COST = float(os.environ.get("COST_PCT", "0.2")) / 100     # comisiones + slippage ida y vuelta (%)

BINGX_REST = os.environ.get("BINGX_REST", "https://open-api.bingx.com")
BINGX_WS = os.environ.get("BINGX_WS", "wss://open-api-swap.bingx.com/swap-market")
BINGX_URL = os.environ.get("BINGX_URL", "https://bingx.com/en/perpetual/{base}-USDT/")
REST_MIN_INTERVAL = float(os.environ.get("REST_MIN_INTERVAL", "0.12"))  # s entre peticiones REST (límite BingX)
STALE_SECONDS = 120                                       # sin datos WS de un par = precio dudoso

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")

REST_LOCK = None                         # se crean en main()
ALERT_Q = None                           # cola de alertas (prioridad máxima, su propio emisor)
INFO_Q = None                            # cola de seguimientos y mensajes de estado
_rest_next = 0.0
STATS = {h: [] for h in FOLLOWUPS}       # retornos de cada seguimiento, para el acumulado
NET = {"msgs": 0, "last_msg": 0.0, "bad": 0}   # salud de la conexión
STATE = {}                               # símbolo -> Sym
LAST = {}                                # símbolo -> instante de la última alerta
SUBSCRIBED = set()                       # símbolos ya vigilados
BG_TASKS = set()                         # evita que Python descarte las tareas en segundo plano


def spawn(coro):
    task = asyncio.create_task(coro)
    BG_TASKS.add(task)
    task.add_done_callback(BG_TASKS.discard)


# ---------------------------------------------------------------- estado por símbolo
class Sym:
    """Velas de 1m de un perpetuo. `vols` guarda el volumen en USDT de las velas CERRADAS por
    minuto (clave = inicio de la vela, ms); un minuto sin dato cuenta como 0, así el promedio
    siempre son los últimos WINDOW minutos reales. `ticks` es la ventana móvil de los últimos
    60 s: (instante, precio, volumen USDT que entró con esa actualización)."""
    __slots__ = ("vols", "cur_t", "o", "h", "l", "c", "v", "avg_t", "avg",
                 "first_t", "warm", "trackers", "last_msg", "ticks", "rq")

    def __init__(self):
        self.vols = {}
        self.cur_t = None
        self.o = self.h = self.l = self.c = self.v = 0.0
        self.avg_t = None
        self.avg = 0.0
        self.first_t = None
        self.warm = False        # ¿precargado con REST?
        self.trackers = []       # seguimientos abiertos (precio máx/mín desde la alerta)
        self.last_msg = 0.0
        self.ticks = collections.deque()
        self.rq = 0.0            # volumen USDT acumulado en la ventana móvil


def qvol(v, h, l, c):
    """Volumen en USDT aproximado: BingX da el volumen en monedas; se multiplica por el precio típico."""
    return v * (h + l + c) / 3


def avg_volume(st, t):
    if st.avg_t != t:
        st.avg = sum(st.vols.get(t - i * 60_000, 0.0) for i in range(1, WINDOW + 1)) / WINDOW
        st.avg_t = t
    return st.avg


def is_ready(st, t):
    # listo si se precargó con REST, o si ya se observaron WINDOW minutos completos en directo
    return st.warm or (st.first_t is not None and t - st.first_t >= WINDOW * 60_000)


def check_signal(sym, st, t, o, c, qv, now):
    """Devuelve (ratio, move, qv) si se cumplen las condiciones (baratas primero)."""
    if o <= 0 or qv < MIN_QUOTE_VOL:
        return None
    move = (c - o) / o
    if move < MIN_MOVE or now - LAST.get(sym, 0) <= COOLDOWN:
        return None
    if not is_ready(st, t):
        return None
    avg = avg_volume(st, t)
    if avg <= 0:
        return None
    ratio = qv / avg
    if ratio < VOL_RATIO:
        return None
    LAST[sym] = now
    return ratio, move, qv


def process(sym, k, now):
    """Procesa una actualización de vela del WebSocket. Devuelve un dict si hay que alertar."""
    try:
        t = int(k["T"])                       # en futuros BingX, T = inicio de la vela
        o, h, l, c, v = (float(k[x]) for x in ("o", "h", "l", "c", "v"))
    except (KeyError, TypeError, ValueError):
        NET["bad"] += 1
        if NET["bad"] <= 3:
            log.warning("Vela con formato inesperado en %s: %.200s", sym, k)
        return None
    if o <= 0 or c <= 0:
        return None

    st = STATE.get(sym)
    if st is None:
        st = STATE[sym] = Sym()
    st.last_msg = now
    NET["msgs"] += 1
    NET["last_msg"] = now

    closed = None
    dq = 0.0                                  # volumen USDT nuevo desde la última actualización
    if st.cur_t is None:
        st.first_t = t
    elif t < st.cur_t:
        return None                           # mensaje atrasado
    elif t > st.cur_t:                        # la vela anterior acaba de cerrar
        closed = (st.cur_t, st.o, st.c, qvol(st.v, st.h, st.l, st.c))
        st.vols[st.cur_t] = closed[3]
        old = t - (WINDOW + 5) * 60_000
        for key in [x for x in st.vols if x < old]:
            del st.vols[key]
        dq = v * c
    else:
        dq = max(v - st.v, 0.0) * c

    # ventana móvil de 60 s (precio y volumen), independiente del reloj de las velas
    ticks = st.ticks
    ticks.append((now, c, dq))
    st.rq += dq
    cut = now - ROLL_SECONDS
    while ticks[0][0] < cut:
        st.rq -= ticks.popleft()[2]
    if st.rq < 0:
        st.rq = 0.0

    for tr in st.trackers:                    # máx/mín desde la alerta
        newer = t > tr["t0"]
        tr["hi"] = max(tr["hi"], c, h if newer else c)
        tr["lo"] = min(tr["lo"], c, l if newer else c)

    st.cur_t, st.o, st.h, st.l, st.c, st.v = t, o, h, l, c, v

    kind = "vela"
    if INTRABAR:
        res = check_signal(sym, st, t, o, c, qvol(v, h, l, c), now)
        if res is None and ROLLING:
            res = check_signal(sym, st, t, ticks[0][1], c, st.rq, now)
            kind = "60s"
    elif closed:
        res = check_signal(sym, st, closed[0], closed[1], closed[2], closed[3], now)
    else:
        res = None
    if res:
        return {"ratio": res[0], "move": res[1], "qv": res[2], "entry": c, "t0": t, "ts": now, "kind": kind}
    return None


# ---------------------------------------------------------------- BingX REST
async def rate_limit():
    global _rest_next
    async with REST_LOCK:
        wait = _rest_next - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)
        _rest_next = time.monotonic() + REST_MIN_INTERVAL


async def fetch_symbols(client):
    """Perpetuos USDT activos en BingX (endpoint público)."""
    for attempt in range(5):
        try:
            r = await client.get(
                f"{BINGX_REST}/openApi/swap/v2/quote/contracts",
                params={"timestamp": int(time.time() * 1000)}, timeout=20,
            )
            r.raise_for_status()
            syms = sorted({
                c["symbol"] for c in r.json().get("data") or []
                if c.get("symbol", "").endswith("-USDT") and str(c.get("status", 1)) not in ("0", "25")
            })
            if syms:
                return syms
            log.warning("BingX devolvió una lista de contratos vacía")
        except Exception as e:
            log.warning("No pude leer los contratos de BingX (%s), reintento %d", e, attempt + 1)
        await asyncio.sleep(10 * (attempt + 1))
    raise RuntimeError("No se pudo obtener la lista de perpetuos de BingX")


async def fetch_klines(client, symbol, limit, start_ms=None):
    """Velas de 1m de BingX: lista [t, o, h, l, c, v] ordenada por tiempo, o None si falla."""
    params = {"symbol": symbol, "interval": "1m", "limit": limit}
    if start_ms:
        params["startTime"] = start_ms
    for attempt in range(3):
        await rate_limit()
        try:
            r = await client.get(f"{BINGX_REST}/openApi/swap/v3/quote/klines", params=params, timeout=15)
            if r.status_code == 429:
                await asyncio.sleep(2 * (attempt + 1))
                continue
            r.raise_for_status()
            data = r.json().get("data") or []
            if isinstance(data, dict):
                data = [data]
            return sorted(
                ([int(d["time"]), float(d["open"]), float(d["high"]), float(d["low"]),
                  float(d["close"]), float(d["volume"])] for d in data),
                key=lambda x: x[0],
            )
        except Exception as e:
            log.warning("klines %s falló: %s", symbol, e)
            await asyncio.sleep(2 * (attempt + 1))
    return None


async def warm(client, symbol):
    """Precarga el volumen de los últimos minutos para poder alertar desde el primer momento."""
    candles = await fetch_klines(client, symbol, WINDOW + 2)
    if not candles:
        return
    cutoff = int(time.time() // 60) * 60_000          # la vela en curso la lleva el WebSocket
    st = STATE.get(symbol)
    if st is None:
        st = STATE[symbol] = Sym()
    for t, o, h, l, c, v in candles:
        if t < cutoff:
            st.vols[t] = qvol(v, h, l, c)
    st.avg_t = None
    st.warm = True


async def warm_group(client, group):
    for s in group:
        await warm(client, s)


# ---------------------------------------------------------------- Telegram
def notify(text, alert_ts=None):
    """Encola un mensaje (no bloquea). Las alertas (alert_ts) van por su propia cola y emisor."""
    if alert_ts is not None:
        ALERT_Q.put_nowait((text, alert_ts))
    else:
        INFO_Q.put_nowait((text, None))


async def post_telegram(tg, text):
    """Envía un mensaje; reintenta ante errores de red o límite de Telegram."""
    for attempt in range(4):
        try:
            r = await tg.post(
                f"{TELEGRAM_API}/bot{TELEGRAM_TOKEN}/sendMessage",
                json={"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True},
            )
            if r.status_code == 429:   # Telegram pide esperar
                wait = r.json().get("parameters", {}).get("retry_after", 5)
                log.warning("Telegram limita envíos, espero %ss", wait)
                await asyncio.sleep(wait + 1)
                continue
            if 400 <= r.status_code < 500:
                log.error("Telegram rechazó el mensaje (%s): %.200s", r.status_code, r.text)
                return False
            r.raise_for_status()
            return True
        except Exception as e:
            log.error("Error enviando a Telegram (intento %d): %s", attempt + 1, e)
            await asyncio.sleep(0.2 * (attempt + 1))
    return False


async def sender(tg, queue, gap):
    """Un emisor por cola: las alertas nunca esperan detrás de seguimientos ni mensajes de estado."""
    last = 0.0
    while True:
        text, alert_ts = await queue.get()
        wait = last + gap - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)
        t_send = time.time()
        ok = await post_telegram(tg, text)
        last = time.monotonic()
        if alert_ts is not None:
            log.info("Alerta %s en Telegram: %.0f ms desde que llegó la vela de BingX (envío %.0f ms)",
                     "entregada" if ok else "FALLIDA", (time.time() - alert_ts) * 1000, (time.time() - t_send) * 1000)


async def tg_keepalive(tg):
    """Mantiene abierta la conexión TLS con Telegram para que la alerta no pague el handshake."""
    while True:
        try:
            await tg.get(f"{TELEGRAM_API}/bot{TELEGRAM_TOKEN}/getMe")
        except Exception as e:
            log.debug("keepalive Telegram: %s", e)
        await asyncio.sleep(25)


def tally(h):
    rs = STATS.get(h) or []
    if not rs:
        return ""
    n = len(rs)
    long_w = sum(r - COST > 0 for r in rs) / n * 100
    short_w = sum(-r - COST > 0 for r in rs) / n * 100
    mean = sum(rs) / n * 100
    return (
        f"Acumulado {h:g}m (n={n}): long gana {long_w:.0f}% | "
        f"short gana {short_w:.0f}% | movimiento medio {mean:+.2f}%"
    )


def format_alert(sym, a):
    base = sym[: -len(QUOTE) - 1]                         # BTC-USDT -> BTC
    ventana = "de la vela" if a["kind"] == "vela" else "en los últimos 60 s"
    # La primera línea mantiene el formato "PAR/USDT (1m)" que lee evaluar_alertas.py
    return (
        f"{base}/{QUOTE} ({INTERVAL})\n"
        f"Volumen: {a['ratio']:.1f}x el promedio\n"
        f"Subida {ventana}: {a['move'] * 100:.2f}%\n"
        f"Volumen en {QUOTE}: {a['qv']:,.0f}\n"
        f"Precio: {a['entry']:.8g}\n"
        f"BingX: {BINGX_URL.format(base=base)}\n"
        + ("Aviso temprano: la vela de 1m aún no ha cerrado.\n" if INTRABAR else "")
        + "\nSolo es una alerta. Revisa el gráfico tú mismo."
    )


async def follow_up(client, sym, st, tr, alert_ts):
    """A los h minutos de la alerta: qué hizo el precio y qué habría ganado."""
    h = tr["h"]
    try:
        espera = alert_ts + h * 60 - time.time()
        if espera > 0:
            await asyncio.sleep(espera)
        base = sym[: -len(QUOTE) - 1]
        close = st.c
        if time.time() - st.last_msg > STALE_SECONDS:     # sin datos en directo: preguntar a BingX
            candles = await fetch_klines(client, sym, 2)
            if candles:
                close = candles[-1][4]
            else:
                notify(f"Seguimiento {h:g}m {base}/{QUOTE}: no pude leer el precio de BingX.")
                return
        entry = tr["entry"]
        hi, lo = max(tr["hi"], close), min(tr["lo"], close)
        r = close / entry - 1
        STATS[h].append(r)

        long_net = r - COST
        short_net = -r - COST
        verdict = lambda x: "GANA" if x > 0 else "PIERDE"
        notify(
            f"SEGUIMIENTO {h:g}m - {base}/{QUOTE}\n"
            f"Entrada: {entry:.8g} -> Ahora: {close:.8g} ({r * 100:+.2f}%)\n"
            f"Máximo: {(hi / entry - 1) * 100:+.2f}% | Mínimo: {(lo / entry - 1) * 100:+.2f}%\n"
            f"Long: {verdict(long_net)} ({long_net * 100:+.2f}% neto)\n"
            f"Short: {verdict(short_net)} ({short_net * 100:+.2f}% neto)\n"
            f"(neto = tras {COST * 100:.2f}% de comisiones/slippage)\n\n"
            f"{tally(h)}",
        )
    except Exception as e:
        log.exception("Fallo en el seguimiento de %s a %sm: %s", sym, h, e)
    finally:
        if tr in st.trackers:
            st.trackers.remove(tr)


def on_alert(client, sym, a):
    notify(format_alert(sym, a), alert_ts=a["ts"])        # primero: lo único que corre prisa
    st = STATE[sym]
    for h in FOLLOWUPS:
        tr = {"h": h, "entry": a["entry"], "hi": a["entry"], "lo": a["entry"], "t0": a["t0"]}
        st.trackers.append(tr)
        spawn(follow_up(client, sym, st, tr, a["ts"]))
    log.info("ALERTA %s [%s] x%.1f +%.2f%% qv=%.0f", sym, a["kind"], a["ratio"], a["move"] * 100, a["qv"])


# ---------------------------------------------------------------- WebSocket BingX
def unpack(raw):
    """BingX envía los mensajes comprimidos en gzip (binario). Devuelve bytes o texto."""
    if isinstance(raw, str):
        return raw
    for fn in (gzip.decompress, lambda b: zlib.decompress(b, -zlib.MAX_WBITS)):
        try:
            return fn(raw)
        except Exception:
            continue
    return raw


async def watch_group(group, client, idx=0):
    backoff = 1                                        # reconectar rápido; sube si sigue fallando
    await asyncio.sleep(idx * 0.5)                     # escalona las conexiones
    while True:
        try:
            async with websockets.connect(
                BINGX_WS, ping_interval=None, max_size=2**22, open_timeout=20
            ) as ws:                                   # BingX usa su propio Ping/Pong, no el de websockets
                log.info("Conectado a BingX WS (%d pares)", len(group))
                for s in group:
                    await ws.send(json.dumps({"id": uuid.uuid4().hex, "reqType": "sub", "dataType": f"{s}@kline_1m"}))
                    await asyncio.sleep(0.02)
                spawn(warm_group(client, group))       # rellena huecos tras (re)conectar
                last_k = time.time()
                first_logged = False
                errs = 0
                while True:
                    data = unpack(await asyncio.wait_for(ws.recv(), timeout=45))
                    if data == b"Ping" or data == "Ping":
                        await ws.send("Pong")
                        if time.time() - last_k > 90:
                            raise RuntimeError("conectado pero sin velas desde hace 90 s")
                        continue
                    try:
                        msg = json.loads(data)
                    except ValueError:
                        continue
                    if "ping" in msg:                  # variante JSON del latido
                        await ws.send(json.dumps({"pong": msg["ping"], "time": msg.get("time")}))
                        continue
                    dt = msg.get("dataType") or ""
                    if "@kline" not in dt:
                        if msg.get("code") not in (0, None) and errs < 5:
                            errs += 1
                            log.warning("BingX WS respondió: %.200s", data)
                        continue
                    if not first_logged:
                        first_logged = True
                        backoff = 1
                        log.info("Primera vela recibida: %.250s", data)
                    last_k = time.time()
                    kl = msg.get("data")
                    if isinstance(kl, dict):
                        kl = [kl]
                    sym = msg.get("s") or dt.split("@")[0]
                    now = time.time()
                    for k in kl or []:
                        a = process(sym, k, now)
                        if a:
                            on_alert(client, sym, a)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("Conexión caída (%s: %s). Reintento en %ds", type(e).__name__, e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


async def watchdog():
    """Avisa por Telegram si BingX deja de enviar datos, y registra la salud cada 5 minutos."""
    down = False
    ticks = 0
    prev = 0
    while True:
        await asyncio.sleep(30)
        ticks += 1
        gap = time.time() - NET["last_msg"]
        if gap > 120 and not down:
            down = True
            notify(f"Sin datos de BingX desde hace {gap / 60:.0f} min. Reconectando.")
        elif gap <= 120 and down:
            down = False
            notify("Datos de BingX restablecidos.")
        if ticks % 10 == 0:
            log.info("Salud: %d pares, %d con volumen precargado, %.0f velas/s, %d con formato raro",
                     len(STATE), sum(1 for s in STATE.values() if s.warm), (NET["msgs"] - prev) / 300, NET["bad"])
            prev = NET["msgs"]


async def refresh_symbols(client):
    """Cada 30 min busca perpetuos nuevos en BingX (los listados recientes son los que más se disparan)."""
    while True:
        await asyncio.sleep(1800)
        try:
            syms = await fetch_symbols(client)
        except Exception as e:
            log.warning("No pude refrescar la lista de contratos: %s", e)
            continue
        new = [s for s in syms if s not in SUBSCRIBED]
        if not new:
            continue
        SUBSCRIBED.update(new)
        for i in range(0, len(new), STREAMS_PER_CONN):
            spawn(watch_group(new[i:i + STREAMS_PER_CONN], client))
        notify("Nuevos perpetuos en BingX, ya vigilados: " + ", ".join(s[: -len(QUOTE) - 1] for s in new[:20]))


async def main():
    global REST_LOCK, ALERT_Q, INFO_Q
    REST_LOCK = asyncio.Lock()
    ALERT_Q = asyncio.Queue()
    INFO_Q = asyncio.Queue()
    NET["last_msg"] = time.time()
    # Telegram: cliente propio con la conexión abierta mucho más de los 5 s por defecto de httpx
    tg_limits = httpx.Limits(max_keepalive_connections=4, keepalive_expiry=120)
    tg_timeout = httpx.Timeout(6.0, connect=4.0)
    async with httpx.AsyncClient() as client, httpx.AsyncClient(limits=tg_limits, timeout=tg_timeout) as tg:
        spawn(sender(tg, ALERT_Q, 0.05))
        spawn(sender(tg, INFO_Q, 0.3))
        spawn(tg_keepalive(tg))
        symbols = await fetch_symbols(client)
        SUBSCRIBED.update(symbols)
        log.info("Escaneando %d perpetuos %s de BingX", len(symbols), QUOTE)
        seg = " y ".join(f"{h:g}m" for h in FOLLOWUPS)
        modo = "aviso dentro de la vela" if INTRABAR else "aviso al cerrar la vela"
        if INTRABAR and ROLLING:
            modo += " + ventana móvil 60 s"
        notify(
            f"Bot iniciado: escaneando {len(symbols)} perpetuos {QUOTE} de BingX en tiempo real "
            f"({modo}). Seguimiento a {seg}."
        )
        groups = [symbols[i:i + STREAMS_PER_CONN] for i in range(0, len(symbols), STREAMS_PER_CONN)]
        spawn(watchdog())
        spawn(refresh_symbols(client))
        await asyncio.gather(*(watch_group(g, client, i) for i, g in enumerate(groups)))


if __name__ == "__main__":
    asyncio.run(main())
