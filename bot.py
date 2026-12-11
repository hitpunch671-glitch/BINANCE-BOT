"""
Escáner personal de volumen en Binance (spot) con alertas a tu Telegram.
NO ejecuta órdenes. Solo te avisa para que decidas tú manualmente.

Además, a los 15 y 60 min de cada alerta te manda un seguimiento: qué hizo el precio
y si un long o un short habría ganado (descontando comisiones/slippage), con un
acumulado para que veas qué lado gana más en conjunto.
"""
import asyncio
import collections
import json
import logging
import os
import time
from urllib.parse import quote

import httpx
import websockets

TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
QUOTE = os.environ.get("QUOTE_ASSET", "USDT")
INTERVAL = os.environ.get("INTERVAL", "1m")
WINDOW = int(os.environ.get("WINDOW", "20"))              # velas de referencia
VOL_RATIO = float(os.environ.get("VOL_RATIO", "3"))       # volumen vs. promedio
MIN_MOVE = float(os.environ.get("MIN_MOVE", "0.02"))      # subida mínima de la vela
MIN_QUOTE_VOL = float(os.environ.get("MIN_QUOTE_VOL", "50000"))  # volumen mínimo en USDT
COOLDOWN = int(os.environ.get("COOLDOWN", "900"))         # segundos entre alertas por par
STREAMS_PER_CONN = int(os.environ.get("STREAMS_PER_CONN", "100"))

# Seguimiento posterior a cada alerta
FOLLOWUPS = sorted({int(x) for x in os.environ.get("FOLLOWUPS", "15,60").split(",") if x.strip()})  # minutos
COST = float(os.environ.get("COST_PCT", "0.2")) / 100     # comisiones + slippage ida y vuelta (%)

# BingX: solo avisar de pares que existan como perpetuo USDT en BingX (así puedes abrir long o short allí)
ONLY_BINGX = os.environ.get("ONLY_BINGX", "1") == "1"
BINGX_CONTRACTS = "https://open-api.bingx.com/openApi/swap/v2/quote/contracts"   # público, sin API key
BINGX_URL = os.environ.get("BINGX_URL", "https://bingx.com/en/perpetual/{base}-USDT/")

BINANCE_REST = "https://api.binance.com/api/v3/exchangeInfo"
BINANCE_HOSTS = ["https://api.binance.com", "https://data-api.binance.vision"]
BINANCE_WS = "wss://stream.binance.com:9443/stream?streams="

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")

SEND_LOCK = None                         # se crea en main() (un solo envío a Telegram a la vez)
STATS = {h: [] for h in FOLLOWUPS}       # retornos de cada seguimiento, para el acumulado
BINGX_BASES = None                       # activos con perpetuo USDT en BingX (None = no se pudo leer)
BG_TASKS = set()                         # evita que Python descarte las tareas en segundo plano


def spawn(coro):
    task = asyncio.create_task(coro)
    BG_TASKS.add(task)
    task.add_done_callback(BG_TASKS.discard)


async def fetch_symbols(client):
    for attempt in range(5):
        try:
            r = await client.get(BINANCE_REST, timeout=20)
            r.raise_for_status()
            return [
                s["symbol"]
                for s in r.json()["symbols"]
                if s["status"] == "TRADING"
                and s["quoteAsset"] == QUOTE
                and s.get("isSpotTradingAllowed")
            ]
        except Exception as e:
            log.warning("No pude leer exchangeInfo (%s), reintento %d", e, attempt + 1)
            await asyncio.sleep(10 * (attempt + 1))
    raise RuntimeError("No se pudo obtener la lista de pares de Binance")


async def fetch_bingx_bases(client):
    """Activos con perpetuo USDT en BingX (endpoint público). Devuelve un set, o None si falla."""
    for attempt in range(3):
        try:
            r = await client.get(BINGX_CONTRACTS, params={"timestamp": int(time.time() * 1000)}, timeout=20)
            r.raise_for_status()
            bases = set()
            for c in r.json().get("data") or []:
                sym = c.get("symbol", "")             # BingX usa guion: BARD-USDT
                if sym.endswith("-USDT") and str(c.get("status", 1)) not in ("0", "25"):
                    bases.add(sym[: -len("-USDT")])
            if bases:
                return bases
            log.warning("BingX devolvió una lista vacía")
        except Exception as e:
            log.warning("No pude leer los contratos de BingX (%s), reintento %d", e, attempt + 1)
        await asyncio.sleep(5 * (attempt + 1))
    return None


def bingx_line(base):
    """Línea para la alerta: enlace a BingX si existe el perpetuo, o aviso si no."""
    if not BINGX_BASES:
        return ""
    if base in BINGX_BASES:
        return "BingX: " + BINGX_URL.format(base=quote(base)) + "\n"
    return "BingX: sin perpetuo para este par (no podrías abrir short ahí)\n"


async def notify(client, text):
    async with SEND_LOCK:
        for _ in range(3):
            try:
                r = await client.post(
                    f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
                    json={"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True},
                    timeout=10,
                )
                if r.status_code == 429:   # Telegram pide esperar
                    wait = r.json().get("parameters", {}).get("retry_after", 5)
                    log.warning("Telegram limita envíos, espero %ss", wait)
                    await asyncio.sleep(wait + 1)
                    continue
                r.raise_for_status()
                break
            except Exception as e:
                log.error("Error enviando a Telegram: %s", e)
                break
        await asyncio.sleep(0.3)


def check(sym, k, vols, last, now):
    """Devuelve (ratio, move, quote_volume) si la vela cerrada cumple las condiciones."""
    o, c, qv = float(k["o"]), float(k["c"]), float(k["q"])
    hist = vols.setdefault(sym, collections.deque(maxlen=WINDOW))
    result = None
    if len(hist) == WINDOW and o > 0:
        avg = sum(hist) / WINDOW
        move = (c - o) / o
        ratio = qv / avg if avg > 0 else 0.0
        if (
            ratio >= VOL_RATIO
            and move >= MIN_MOVE
            and qv >= MIN_QUOTE_VOL
            and now - last.get(sym, 0) > COOLDOWN
        ):
            last[sym] = now
            result = (ratio, move, qv)
    hist.append(qv)
    return result


async def fetch_candles(client, symbol, start_ms, limit):
    """Velas de 1 minuto desde start_ms. Devuelve lista de velas de Binance o None."""
    for attempt in range(3):
        for host in BINANCE_HOSTS:
            try:
                r = await client.get(
                    f"{host}/api/v3/klines",
                    params={"symbol": symbol, "interval": "1m", "startTime": start_ms, "limit": limit},
                    timeout=15,
                )
                if r.status_code == 200 and r.json():
                    return r.json()
            except Exception as e:
                log.warning("klines %s falló en %s: %s", symbol, host, e)
        await asyncio.sleep(5 * (attempt + 1))
    return None


def tally(h):
    rs = STATS.get(h) or []
    if not rs:
        return ""
    n = len(rs)
    long_w = sum(r - COST > 0 for r in rs) / n * 100
    short_w = sum(-r - COST > 0 for r in rs) / n * 100
    mean = sum(rs) / n * 100
    return (
        f"Acumulado {h}m (n={n}): long gana {long_w:.0f}% | "
        f"short gana {short_w:.0f}% | movimiento medio {mean:+.2f}%"
    )


async def follow_up(client, symbol, entry, alert_ms, h):
    """A los h minutos de la alerta: qué hizo el precio y qué habría ganado."""
    try:
        espera = alert_ms / 1000 + h * 60 + 3 - time.time()   # +3 s para que cierre la última vela
        if espera > 0:
            await asyncio.sleep(espera)
        candles = await fetch_candles(client, symbol, alert_ms, h)
        base = symbol[: -len(QUOTE)]
        if not candles:
            await notify(client, f"Seguimiento {h}m {base}/{QUOTE}: no pude leer los precios de Binance.")
            return
        close = float(candles[-1][4])
        hi = max(float(c[2]) for c in candles)
        lo = min(float(c[3]) for c in candles)
        r = close / entry - 1
        STATS[h].append(r)

        long_net = r - COST
        short_net = -r - COST
        verdict = lambda x: "GANA" if x > 0 else "PIERDE"
        await notify(
            client,
            f"SEGUIMIENTO {h}m - {base}/{QUOTE}\n"
            f"Entrada: {entry:.8g} -> Ahora: {close:.8g} ({r * 100:+.2f}%)\n"
            f"Máximo: {(hi / entry - 1) * 100:+.2f}% | Mínimo: {(lo / entry - 1) * 100:+.2f}%\n"
            f"Long: {verdict(long_net)} ({long_net * 100:+.2f}% neto)\n"
            f"Short: {verdict(short_net)} ({short_net * 100:+.2f}% neto)\n"
            f"(neto = tras {COST * 100:.2f}% de comisiones/slippage)\n\n"
            f"{tally(h)}",
        )
    except Exception as e:
        log.exception("Fallo en el seguimiento de %s a %dm: %s", symbol, h, e)


async def watch_group(group, client, vols, last):
    streams = "/".join(f"{s.lower()}@kline_{INTERVAL}" for s in group)
    url = BINANCE_WS + streams
    backoff = 5
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, max_size=2**22) as ws:
                log.info("Conectado a %d pares", len(group))
                backoff = 5
                async for raw in ws:
                    k = json.loads(raw).get("data", {}).get("k")
                    if not k or not k.get("x"):   # solo velas cerradas
                        continue
                    res = check(k["s"], k, vols, last, time.time())
                    if res:
                        ratio, move, qv = res
                        base = k["s"][: -len(QUOTE)]
                        entry = float(k["c"])
                        alert_ms = int(k["T"]) + 1   # instante en que cerró la vela de la señal
                        for h in FOLLOWUPS:
                            spawn(follow_up(client, k["s"], entry, alert_ms, h))
                        await notify(
                            client,
                            f"{base}/{QUOTE} ({INTERVAL})\n"
                            f"Volumen: {ratio:.1f}x el promedio\n"
                            f"Subida de la vela: {move * 100:.2f}%\n"
                            f"Volumen en {QUOTE}: {qv:,.0f}\n"
                            f"Precio: {entry:.8g}\n"
                            f"{bingx_line(base)}"
                            f"https://www.binance.com/en/trade/{base}_{QUOTE}\n\n"
                            f"Solo es una alerta. Revisa el gráfico tú mismo.",
                        )
        except Exception as e:
            log.warning("Conexión caída (%s). Reintento en %ds", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 120)


async def main():
    global SEND_LOCK, BINGX_BASES
    SEND_LOCK = asyncio.Lock()
    async with httpx.AsyncClient() as client:
        symbols = await fetch_symbols(client)
        bingx_msg = ""
        if QUOTE == "USDT":
            BINGX_BASES = await fetch_bingx_bases(client)
            if BINGX_BASES is None:
                log.warning("Sin lista de BingX: escaneo todos los pares y sin enlace a BingX")
                bingx_msg = " (No pude leer la lista de BingX: escaneo todos los pares.)"
            elif ONLY_BINGX:
                total = len(symbols)
                fuera = [s for s in symbols if s[: -len(QUOTE)] not in BINGX_BASES]
                symbols = [s for s in symbols if s[: -len(QUOTE)] in BINGX_BASES]
                log.info("Sin perpetuo en BingX (excluidos): %s", ", ".join(fuera))
                bingx_msg = f" Solo pares con perpetuo USDT en BingX: {len(symbols)} de {total}."
        log.info("Escaneando %d pares %s", len(symbols), QUOTE)
        seg = " y ".join(f"{h}m" for h in FOLLOWUPS)
        await notify(
            client,
            f"Bot iniciado: escaneando {len(symbols)} pares {QUOTE} en {INTERVAL}.{bingx_msg} Seguimiento a {seg}.",
        )
        groups = [symbols[i:i + STREAMS_PER_CONN] for i in range(0, len(symbols), STREAMS_PER_CONN)]
        vols, last = {}, {}
        await asyncio.gather(*(watch_group(g, client, vols, last) for g in groups))


if __name__ == "__main__":
    asyncio.run(main())
