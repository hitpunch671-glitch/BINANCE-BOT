#!/usr/bin/env python3
"""
Evalúa qué pasó DESPUÉS de cada alerta del bot: ¿habría ganado más un long o un short?
Todos los precios salen de BingX (futuros perpetuos USDT).

Uso:
    pip install httpx tzdata
    python evaluar_alertas.py alertas.txt
    python evaluar_alertas.py alertas.txt --coste 0.2 --tp 2 --sl 1 --tz Europe/Madrid

alertas.txt = el texto copiado de Telegram, con el formato:
    [10/12/2026 15:31] Bot: MUB/USDT (1m)
    ...
    Precio: 0.0123

Supuestos (léelos, cambian el resultado):
  - Entras al precio que aparece en la alerta ("Precio:"). Si falta, se usa el cierre de la vela de la alerta.
  - El bot avisa DENTRO de la vela (INTRABAR=1, por defecto): la alerta se asigna a la vela de su minuto.
    Si lo desactivaste (INTRABAR=0, aviso al cerrar la vela), usa --vela-cerrada.
  - --coste = comisiones + slippage de ida y vuelta, en %. En BingX perpetuos el taker es ~0.05% por lado,
    así que 0.2% deja margen para el slippage. En pares ilíquidos el slippage real puede ser mayor.
  - TP/SL: si en una misma vela se tocan ambos, se asume que saltó primero el SL (conservador).
  - Los plazos tienen una precisión de ±1 minuto (la hora del chat no trae segundos).
"""
import argparse
import csv
import re
import statistics as st
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import httpx

REST = "https://open-api.bingx.com"
HORIZONTES = [5, 15, 30, 60]  # minutos después de la alerta
HEADER = re.compile(
    r"\[(\d{1,2})/(\d{1,2})/(\d{4}) (\d{1,2}):(\d{2})\][^:\n]*:\s*([A-Z0-9]+)/([A-Z0-9]+) \(\w+\)"
)
PRECIO = re.compile(r"Precio:\s*([\d.]+(?:[eE][+-]?\d+)?)")


def leer_alertas(path, tz, vela_cerrada=False):
    texto = open(path, encoding="utf-8").read()
    zona = ZoneInfo(tz)
    heads = list(HEADER.finditer(texto))
    out = []
    for i, m in enumerate(heads):
        d, mo, y, hh, mm, base, quote = m.groups()
        dt = datetime(int(y), int(mo), int(d), int(hh), int(mm), tzinfo=zona)
        alert_ms = int(dt.timestamp()) * 1000
        fin = heads[i + 1].start() if i + 1 < len(heads) else len(texto)
        p = PRECIO.search(texto[m.end():min(fin, m.end() + 600)])
        out.append({
            "hora": dt.strftime("%d/%m %H:%M"),
            "symbol": f"{base}-{quote}",                       # BingX usa guion: BTC-USDT
            # aviso dentro de la vela: la vela de la señal abrió en el minuto de la alerta;
            # con aviso al cerrar, la alerta llega al minuto siguiente
            "signal_ms": alert_ms - 60_000 if vela_cerrada else alert_ms,
            "entry": float(p.group(1)) if p else None,
        })
    return out


def pedir_velas(client, symbol, start_ms, limite):
    """Devuelve {open_time_ms: [t, o, h, l, c, vol]} o None si no se pudo."""
    for intento in range(3):
        try:
            r = client.get(
                f"{REST}/openApi/swap/v3/quote/klines",
                params={"symbol": symbol, "interval": "1m", "startTime": start_ms - 1, "limit": limite},
                timeout=15,
            )
        except httpx.HTTPError:
            time.sleep(1)
            continue
        if r.status_code == 429:
            time.sleep(2 * (intento + 1))
            continue
        if r.status_code != 200:
            return None
        data = r.json().get("data") or []
        if isinstance(data, dict):
            data = [data]
        velas = {}
        for d in data:
            t = int(d["time"])
            velas[t] = [t, d["open"], d["high"], d["low"], d["close"], d["volume"]]
        return velas or None
    return None


def simular(fut, entry, lado, tp, sl, r_final):
    """Retorno bruto del lado (+1 long, -1 short) con TP/SL; si no toca ninguno, sale a tiempo."""
    for c in fut:
        hi, lo = float(c[2]) / entry - 1, float(c[3]) / entry - 1
        if lado == 1:
            if lo <= -sl:
                return -sl
            if hi >= tp:
                return tp
        else:
            if hi >= sl:
                return -sl
            if lo <= -tp:
                return tp
    return r_final * lado


def evaluar(velas, s, tp, sl, entry=None, ahora_ms=None):
    sig = velas.get(s)
    if sig is None:
        return None
    ahora = ahora_ms or time.time() * 1000
    if entry is None:
        entry = float(sig[4])
    maxh = max(HORIZONTES)

    def cierre(h):
        k = max(k for k in velas if k <= s + 60_000 * h)
        return float(velas[k][4])

    row = {"entry": entry}
    for h in HORIZONTES:
        row[f"r{h}"] = cierre(h) / entry - 1 if ahora >= s + 60_000 * (h + 1) else None

    if ahora >= s + 60_000 * (maxh + 1):
        fut = [velas[k] for k in sorted(velas) if s < k <= s + 60_000 * maxh]
        row["mfe"] = max((float(c[2]) for c in fut), default=entry) / entry - 1
        row["mae"] = min((float(c[3]) for c in fut), default=entry) / entry - 1
        r_final = cierre(maxh) / entry - 1
        row["long_tpsl"] = simular(fut, entry, 1, tp, sl, r_final)
        row["short_tpsl"] = simular(fut, entry, -1, tp, sl, r_final)
    return row


def p(x):
    return f"{x * 100:+.2f}%"


def resumen(filas, coste, tp, sl):
    print(f"\nAlertas evaluadas: {len(filas)}   |   coste ida y vuelta: {coste * 100:.2f}%")
    if len(filas) < 100:
        print("OJO: con menos de ~100 alertas el resultado es ruido; no saques conclusiones firmes.")

    print("\nA) Salida a tiempo fijo (entras al precio de la alerta)")
    print(f"{'Plazo':>6} {'N':>4} {'Mediana':>9} {'Media':>9} {'%Long gana':>11} {'%Short gana':>12} {'Long neto':>10} {'Short neto':>11}")
    for h in HORIZONTES:
        rs = [f[f"r{h}"] for f in filas if f.get(f"r{h}") is not None]
        if not rs:
            continue
        n = len(rs)
        media = st.mean(rs)
        print(
            f"{str(h) + 'm':>6} {n:>4} {p(st.median(rs)):>9} {p(media):>9} "
            f"{sum(r - coste > 0 for r in rs) / n * 100:>10.0f}% {sum(-r - coste > 0 for r in rs) / n * 100:>11.0f}% "
            f"{p(media - coste):>10} {p(-media - coste):>11}"
        )

    comp = [f for f in filas if "long_tpsl" in f]
    if comp:
        print(f"\nB) Con TP {tp * 100:.1f}% / SL {sl * 100:.1f}% (máx. 60 min, luego sale a mercado)")
        for nombre, clave in (("Long", "long_tpsl"), ("Short", "short_tpsl")):
            rs = [f[clave] for f in comp]
            n = len(rs)
            print(
                f"  {nombre:<5} N={n}  gana={sum(r - coste > 0 for r in rs) / n * 100:.0f}%  "
                f"expectativa neta por operación={p(st.mean(rs) - coste)}"
            )
        print(
            f"\nC) Recorrido en 60 min (mediana): máximo a favor del long {p(st.median(f['mfe'] for f in comp))}, "
            f"máximo en contra {p(st.median(f['mae'] for f in comp))}"
        )
    print("\n'neto' = después de comisiones/slippage. Si ambos lados son negativos, la señal sola no da ventaja.")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("archivo")
    ap.add_argument("--tz", default="Europe/Madrid", help="zona horaria de las horas del chat")
    ap.add_argument("--coste", type=float, default=0.2, help="comisiones+slippage ida y vuelta, en %%")
    ap.add_argument("--tp", type=float, default=2.0, help="take profit en %%")
    ap.add_argument("--sl", type=float, default=1.0, help="stop loss en %%")
    ap.add_argument("--vela-cerrada", action="store_true", help="el bot avisaba al cerrar la vela (INTRABAR=0)")
    a = ap.parse_args()
    coste, tp, sl = a.coste / 100, a.tp / 100, a.sl / 100

    alertas = leer_alertas(a.archivo, a.tz, a.vela_cerrada)
    print(f"{len(alertas)} alertas leídas de {a.archivo}")
    filas, fallos = [], 0
    with httpx.Client() as client:
        for al in alertas:
            s = al["signal_ms"] - al["signal_ms"] % 60_000        # inicio de la vela de la alerta
            velas = pedir_velas(client, al["symbol"], s, max(HORIZONTES) + 3)
            row = evaluar(velas, s, tp, sl, al["entry"]) if velas else None
            if row is None:
                fallos += 1
                print(f"  sin datos: {al['symbol']} {al['hora']}")
                continue
            row.update(hora=al["hora"], symbol=al["symbol"])
            filas.append(row)
            time.sleep(0.15)

    if not filas:
        print("No se pudo evaluar ninguna alerta (¿BingX bloqueado en tu red? ¿formato del archivo?).")
        return
    if fallos:
        print(f"{fallos} alertas descartadas por falta de datos")

    print(f"\n{'Hora':<12}{'Par':<14}{'Entrada':>12}{'+5m':>9}{'+15m':>9}{'+30m':>9}{'+60m':>9}")
    for f in filas:
        cols = "".join(f"{(p(f[f'r{h}']) if f.get(f'r{h}') is not None else '-'):>9}" for h in HORIZONTES)
        print(f"{f['hora']:<12}{f['symbol']:<14}{f['entry']:>12.6g}{cols}")

    resumen(filas, coste, tp, sl)

    campos = ["hora", "symbol", "entry"] + [f"r{h}" for h in HORIZONTES] + ["mfe", "mae", "long_tpsl", "short_tpsl"]
    with open("resultados.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=campos, extrasaction="ignore")
        w.writeheader()
        w.writerows(filas)
    print("\nDetalle guardado en resultados.csv")


if __name__ == "__main__":
    main()
