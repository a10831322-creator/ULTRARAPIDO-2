# Binance → Telegram: señales de volumen y sentimiento

Bot personal que **solo envía señales a Telegram**. No opera ni ejecuta órdenes:
tú abres cada señal a mano (cada mensaje trae un botón que abre el par en Binance).

## Señales

1. **Volumen spot USDT**: se evalúa en cada actualización de la vela abierta (~2 s), sin esperar al cierre.
2. **Funding extremo**: stream en vivo de todos los perpetuos USDT-M, agrupado en un solo mensaje.
3. **Long/Short**: top N futuros por volumen, consulta cada 60 s.
4. **Fear & Greed**: alertas en extremos + contexto en las señales de volumen.

## Mensajes legibles en la pantalla de bloqueo

La **primera línea** de cada aviso lleva el dato clave, para decidir leyendo solo la vista previa de la notificación:

```
⚡ SOL +1.2% · 7.4x · 77% compras          (volumen: subida · múltiplo de volumen · % de compras agresivas)
💰 PEPEUSDT +0.320% (longs pagan) +2 más   (funding: el más extremo y cuántos más hay)
⚖️ BTCUSDT 72% longs (5m)                  (long/short: el lado más extremo)
```

El detalle (precio, volumen en USDT, Fear & Greed, resto de pares) va debajo. "% compras" es la fracción del volumen de la vela que fue compra agresiva (`Q/q` de Binance); si Binance no lo enviara, esa parte se omite.

## Velocidad

- Despachador con prioridad (volumen primero): elige qué enviar justo en el momento de enviar.
- Conexiones TLS calientes: se abren al arrancar y un ping cada `TG_KEEPALIVE` s las mantiene abiertas, para que la primera señal tras un rato en silencio no pague el handshake.
- Ritmo propio de ≈1 msg/s por chat con ráfaga corta (`TG_RATE`, `TG_BURST`): evita los 429 de Telegram. Si llegan varias señales de volumen a la vez se fusionan en un solo mensaje (`SPOT_MAX_PER_MSG`) en vez de hacer cola.
- Ante un 429 se pausan todos los envíos el `retry_after` que pida Telegram.
- Cada envío deja en el log cuánto tardó: `TG enviado: cola X ms · HTTP Y ms · evento→Telegram Z ms`. Al arrancar también se loguea el coste de una conexión nueva frente a una caliente.
- `orjson` y `uvloop` aceleran el procesamiento (opcionales).
- En Railway, elige una región cercana a Binance (Singapur) y que Binance no bloquee (errores 451/403 → cambia de región).

## Puesta en marcha (Railway)

1. Crea el bot con @BotFather y guarda el token.
2. Obtén tu chat ID (@userinfobot).
3. Sube esta carpeta a GitHub (sin `.env`).
4. Railway → New Project → Deploy from GitHub.
5. Añade `TELEGRAM_TOKEN` y `TELEGRAM_CHAT_ID`.
6. Railway detecta el `Procfile` y ejecuta el worker.

Todas las demás variables son opcionales: ver `.env.example`.

## Notas

- Los logs ya no muestran el token de Telegram.
- Las señales no son recomendaciones de inversión.
