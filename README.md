# BingX Volume Alerts (personal)

Escanea **todos los perpetuos USDT de BingX** en tiempo real y te envía una alerta **a tu Telegram personal** cuando una vela de 1 minuto combina:

- volumen mayor o igual a `VOL_RATIO` veces el promedio de los últimos `WINDOW` minutos,
- una subida mínima de `MIN_MOVE` en la vela,
- un volumen mínimo en USDT de `MIN_QUOTE_VOL` (filtra pares muy ilíquidos).

No compra ni vende. No publica nada en ningún canal. Tú decides si haces algo.

## De dónde salen los datos

Todo viene de BingX, el exchange donde operas (ya no se usa Binance):

- **WebSocket de futuros** (`wss://open-api-swap.bingx.com/swap-market`): velas de 1m en tiempo real, sin polling.
- **REST público**: lista de contratos, precarga de volumen al arrancar y comprobaciones puntuales.

Así el precio, el volumen y el movimiento que ves en la alerta son los del par que vas a operar.

## Aviso temprano (`INTRABAR=1`, por defecto)

La alerta salta **dentro** de la vela, en cuanto el volumen y la subida ya cumplen las condiciones, sin esperar al cierre del minuto. Eso adelanta el aviso hasta 59 segundos. La contrapartida: a media vela el movimiento aún puede revertirse, así que habrá algún aviso más que no se confirme. Con `INTRABAR=0` vuelve al comportamiento anterior (aviso al cerrar la vela).

## Velocidad de la señal

- **Ventana móvil de 60 s (`ROLLING=1`, por defecto):** además de la vela de 1m, el bot mide el volumen y la subida de los últimos 60 segundos. Así detecta pumps que empiezan al final de un minuto y siguen en el siguiente, que ninguna de las dos velas cumplía por separado. Esas alertas dicen "Subida en los últimos 60 s".
- **Cola propia para alertas:** las alertas se envían por un emisor aparte, sin esperar a seguimientos ni mensajes de estado.
- **Conexión caliente con Telegram:** se mantiene abierta (keep-alive) para que cada alerta no pague una conexión nueva, y si el envío falla se reintenta al instante en vez de perderse.
- **Reconexión rápida** del WebSocket de BingX (empieza en 1 s).
- **Medición real:** en los logs de Railway, cada alerta registra `Alerta entregada en Telegram: X ms desde que llegó la vela de BingX`. Y cada 5 minutos la línea `Salud` indica cuántas velas por segundo llegan de BingX.

Lo que queda fuera del bot: el tiempo que tarda BingX en publicar la vela y el que tarda Telegram en entregar la notificación al móvil. Si el log marca pocos ms pero la alerta te llega tarde, la demora está ahí. Prueba también otra región de Railway y compara los ms del log.

## Seguimiento

A los 15 y 60 min de cada alerta recibes qué hizo el precio (entrada, máximo, mínimo) y si un long o un short habría ganado tras comisiones/slippage (`COST_PCT`), con un acumulado.

## Puesta en marcha

1. Crea el bot con @BotFather en Telegram y guarda el token.
2. Escribe a tu bot una vez y obtén tu chat ID (por ejemplo con @userinfobot).
3. Sube esta carpeta a un repositorio de GitHub (sin `.env`).
4. En Railway: New Project → Deploy from GitHub repo.
5. En Variables, añade `TELEGRAM_TOKEN` y `TELEGRAM_CHAT_ID` (el resto es opcional, ver `.env.example`).
6. Railway detecta el `Procfile` y ejecuta `worker: python bot.py`. Revisa los logs.

Al arrancar recibes "Bot iniciado" con el número de perpetuos vigilados. En los logs aparece `Primera vela recibida` cuando BingX empieza a enviar datos y, cada 5 minutos, una línea de `Salud`. Si BingX deja de enviar datos más de 2 minutos, el bot te avisa por Telegram y reconecta solo.

## Variables

| Variable | Defecto | Qué hace |
|---|---|---|
| `TELEGRAM_TOKEN`, `TELEGRAM_CHAT_ID` | - | Obligatorias |
| `VOL_RATIO` | 3 | Volumen de la vela vs. promedio |
| `WINDOW` | 20 | Minutos del promedio |
| `MIN_MOVE` | 0.02 | Subida mínima de la vela (0.02 = 2 %) |
| `MIN_QUOTE_VOL` | 50000 | Volumen mínimo de la vela en USDT |
| `COOLDOWN` | 900 | Segundos entre alertas del mismo par |
| `INTRABAR` | 1 | 1 = aviso dentro de la vela, 0 = al cerrar |
| `ROLLING` | 1 | 1 = además, ventana móvil de 60 s (solo con `INTRABAR=1`) |
| `FOLLOWUPS` | 15,60 | Minutos de los seguimientos |
| `COST_PCT` | 0.2 | Comisiones + slippage ida y vuelta (%) |
| `STREAMS_PER_CONN` | 100 | Pares por conexión WebSocket |

`QUOTE_ASSET`, `INTERVAL` y `ONLY_BINGX` ya no existen; si siguen en Railway no pasa nada.

## Notas

- El volumen que da BingX está en monedas; el bot lo convierte a USDT con el precio de la vela, por lo que `MIN_QUOTE_VOL` es aproximado.
- Cada 30 minutos el bot busca perpetuos recién listados en BingX y los empieza a vigilar solo.
- Si ves errores de conexión con BingX en los logs, prueba otra región en la configuración del servicio de Railway.
- Con muchos pares, el volumen de alertas puede ser alto. Sube `VOL_RATIO`, `MIN_QUOTE_VOL` o `COOLDOWN` si recibes demasiadas.
- Las alertas no son recomendaciones de inversión. Muchos picos de volumen son falsos o llegan tarde. Revisa cuántas habrían sido útiles antes de confiar en ellas.

## Medir las alertas

- `winrate_bot.py chat.txt`: winrate de los mensajes SEGUIMIENTO (no ha cambiado; el formato de los mensajes es el mismo).
- `evaluar_alertas.py alertas.txt`: descarga las velas de BingX posteriores a cada alerta y compara long vs. short, con TP/SL opcional. Usa el precio de la línea `Precio:` de la alerta. Si pones `INTRABAR=0`, ejecútalo con `--vela-cerrada`.
