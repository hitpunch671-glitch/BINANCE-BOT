# Binance Volume Alerts (personal)

Escanea todos los pares spot de Binance contra USDT y te envía una alerta **a tu Telegram personal** cuando una vela cerrada combina:

- volumen mayor o igual a `VOL_RATIO` veces el promedio de las últimas `WINDOW` velas,
- una subida mínima de `MIN_MOVE` en la vela,
- un volumen mínimo en USDT de `MIN_QUOTE_VOL` (filtra pares muy ilíquidos).

No compra ni vende. No publica nada en ningún canal. Tú decides si haces algo.

## Puesta en marcha

1. Crea el bot con @BotFather en Telegram y guarda el token.
2. Escribe a tu bot una vez y obtén tu chat ID (por ejemplo con @userinfobot).
3. Sube esta carpeta a un repositorio de GitHub (sin `.env`).
4. En Railway: New Project → Deploy from GitHub repo.
5. En Variables, añade `TELEGRAM_TOKEN` y `TELEGRAM_CHAT_ID` (el resto es opcional, ver `.env.example`).
6. Railway detecta el `Procfile` y ejecuta `worker: python bot.py`. Revisa los logs.

## Notas

- Si ves errores 451 o 403 de Binance, el servidor de Railway puede estar en una región bloqueada. Prueba otra región en la configuración del servicio.
- Con muchos pares, el volumen de alertas puede ser alto. Sube `VOL_RATIO`, `MIN_QUOTE_VOL` o `COOLDOWN` si recibes demasiadas.
- Para operar, usa tu propia plataforma manualmente. Este proyecto no contiene lógica de trading.
- Las alertas no son recomendaciones de inversión. Muchos picos de volumen son falsos o llegan tarde. Revisa cuántas alertas habrían sido útiles antes de confiar en ellas.
