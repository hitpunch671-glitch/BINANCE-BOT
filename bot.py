"""
Escáner personal de volumen en Binance (spot) con alertas a tu Telegram.
NO ejecuta órdenes. Solo te avisa para que decidas tú manualmente.
"""
import asyncio
import collections
import json
import logging
import os
import time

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

BINANCE_REST = "https://api.binance.com/api/v3/exchangeInfo"
BINANCE_WS = "wss://stream.binance.com:9443/stream?streams="

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")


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


async def notify(client, text):
    try:
        r = await client.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True},
            timeout=10,
        )
        r.raise_for_status()
    except Exception as e:
        log.error("Error enviando a Telegram: %s", e)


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
                        await notify(
                            client,
                            f"{base}/{QUOTE} ({INTERVAL})\n"
                            f"Volumen: {ratio:.1f}x el promedio\n"
                            f"Subida de la vela: {move * 100:.2f}%\n"
                            f"Volumen en {QUOTE}: {qv:,.0f}\n"
                            f"https://www.binance.com/en/trade/{base}_{QUOTE}\n\n"
                            f"Solo es una alerta. Revisa el gráfico tú mismo.",
                        )
        except Exception as e:
            log.warning("Conexión caída (%s). Reintento en %ds", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 120)


async def main():
    async with httpx.AsyncClient() as client:
        symbols = await fetch_symbols(client)
        log.info("Escaneando %d pares %s", len(symbols), QUOTE)
        await notify(client, f"Bot iniciado: escaneando {len(symbols)} pares {QUOTE} en {INTERVAL}.")
        groups = [symbols[i:i + STREAMS_PER_CONN] for i in range(0, len(symbols), STREAMS_PER_CONN)]
        vols, last = {}, {}
        await asyncio.gather(*(watch_group(g, client, vols, last) for g in groups))


if __name__ == "__main__":
    asyncio.run(main())
