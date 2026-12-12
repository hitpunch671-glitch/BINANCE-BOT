#!/usr/bin/env python3
"""
Calcula el winrate del bot a partir de los mensajes SEGUIMIENTO de tu chat de Telegram.

Uso:
    python winrate_bot.py chat.txt
    python winrate_bot.py chat.txt --coste 0.1      # coste ida y vuelta en % (comisiones + slippage)

chat.txt = texto copiado de Telegram (selecciona los mensajes del bot, copia y pega en un .txt).
Si pegas el mismo mensaje dos veces, se cuenta una sola vez.
No necesita internet ni dependencias.
"""
import argparse
import math
import re
import statistics as st
from collections import defaultdict
from datetime import datetime

BLOQUE = re.compile(
    r"\[(\d{1,2}/\d{1,2}/\d{4} \d{1,2}:\d{2})\][^\n]*?SEGUIMIENTO (\d+)m - (\S+?)/(\S+)[ \t]*\n"
    r"Entrada: ([\d.eE+-]+) -> Ahora: ([\d.eE+-]+) \(([+-][\d.]+)%\)[ \t]*\n"
    r"Máximo: ([+-][\d.]+)% \| Mínimo: ([+-][\d.]+)%"
)


def leer(path):
    texto = open(path, encoding="utf-8").read()
    vistos, filas = set(), []
    for hora, h, base, quote, entrada, ahora, _pct, mx, mn in BLOQUE.findall(texto):
        clave = (hora, int(h), base)
        if clave in vistos:
            continue
        vistos.add(clave)
        e, a = float(entrada), float(ahora)
        filas.append({
            "hora": hora, "dt": datetime.strptime(hora, "%d/%m/%Y %H:%M"),
            "h": int(h), "par": f"{base}/{quote}",
            "r": a / e - 1, "mx": float(mx) / 100, "mn": float(mn) / 100,
        })
    return filas


def wilson(wins, n, z=1.96):
    """Intervalo de confianza 95% del winrate (importante con pocas operaciones)."""
    if n == 0:
        return 0.0, 0.0
    p = wins / n
    den = 1 + z * z / n
    centro = (p + z * z / (2 * n)) / den
    mitad = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return max(0.0, centro - mitad), min(1.0, centro + mitad)


def lado(rs, signo, coste):
    """Estadísticas de un lado (signo +1 long, -1 short), netas de coste."""
    nets = [signo * r - coste for r in rs]
    gan = [x for x in nets if x > 0]
    per = [x for x in nets if x <= 0]
    lo, hi = wilson(len(gan), len(nets))
    return {
        "wr": len(gan) / len(nets), "lo": lo, "hi": hi,
        "media": st.mean(nets), "total": sum(nets),
        "gan_med": st.mean(gan) if gan else 0.0,
        "per_med": st.mean(per) if per else 0.0,
        "peor": min(nets),
    }


def pc(x, signo=True):
    return f"{x * 100:+.2f}%" if signo else f"{x * 100:.0f}%"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("archivo")
    ap.add_argument("--coste", type=float, default=0.2, help="comisiones+slippage ida y vuelta, en %% (def. 0.2)")
    a = ap.parse_args()
    coste = a.coste / 100

    filas = leer(a.archivo)
    if not filas:
        print("No encontré mensajes SEGUIMIENTO en el archivo. ¿Pegaste los del bot con el formato original?")
        return

    print(f"Seguimientos leídos: {len(filas)}   |   coste ida y vuelta: {a.coste:.2f}%")
    for h in sorted({f["h"] for f in filas}):
        rs = [f["r"] for f in filas if f["h"] == h]
        n = len(rs)
        print(f"\n=== A los {h} min  (N = {n}) ===")
        print(f"Movimiento medio: {pc(st.mean(rs))}   mediana: {pc(st.median(rs))}")
        for nombre, signo in (("LONG ", 1), ("SHORT", -1)):
            s = lado(rs, signo, coste)
            print(
                f"{nombre}  winrate {pc(s['wr'], False)} (IC95% {pc(s['lo'], False)}-{pc(s['hi'], False)})"
                f" | media neta por op. {pc(s['media'])} | suma {pc(s['total'])}"
                f" | gana de media {pc(s['gan_med'])}, pierde de media {pc(s['per_med'])} | peor {pc(s['peor'])}"
            )
        if n < 30:
            print("  OJO: con tan pocas operaciones el winrate no es fiable; mira el intervalo (IC95%).")

    print("\nOperaciones:")
    for f in sorted(filas, key=lambda x: (x["dt"], x["h"])):
        print(f"  {f['hora']:<17}{f['h']:>3}m  {f['par']:<14}{pc(f['r']):>9}   (máx {pc(f['mx'])}, mín {pc(f['mn'])})")

    pares = defaultdict(list)
    for f in filas:
        pares[f["par"]].append(f["r"])
    if any(len(v) > 1 for v in pares.values()):
        print("\nPor par (si uno repite mucho, domina el resultado):")
        for par, v in sorted(pares.items(), key=lambda kv: -len(kv[1])):
            print(f"  {par:<14} {len(v)} seguim.   movimiento medio {pc(st.mean(v))}")

    print(
        "\nNotas: 'gana' = rendimiento neto > 0 al cerrar a ese plazo, sin stop. Una operación puede ir muy en "
        "contra antes de cerrar a favor (mira 'máx/mín'); con stop el winrate real sería menor."
    )


if __name__ == "__main__":
    main()
