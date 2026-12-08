"""
Escáner personal de señales en Binance → Telegram.
NO ejecuta órdenes ni opera por ti: solo envía señales; tú las abres a mano
(cada alerta lleva un botón que abre el par directamente en Binance).

Señales:
- Volumen spot USDT (en TIEMPO REAL, sin esperar a que cierre la vela)
- Funding Rate extremo de TODOS los perpetuos USDT-M (stream en vivo, 1 s)
- Long/Short Ratio de los top N futuros
- Fear & Greed Index (extremos + contexto en las alertas de volumen)

Velocidad:
- Volumen: se evalúa en cada actualización de la vela abierta (~cada 2 s)
- Telegram: despachador con prioridad + conexiones calientes (con pings keep-alive)
  + límite de ritmo propio (≈1 msg/s por chat, ráfaga corta) + pausa global en 429
  + fusión de varias señales de volumen en un solo mensaje cuando hay cola
- Cada envío registra cuánto tardó (cola, HTTP, evento→Telegram) para saber dónde está el retraso
- Funding: WebSocket de todo el mercado en vez de polling cada 15 min
- orjson + uvloop si están instalados (opcionales)
"""
import asyncio
import collections
import heapq
import itertools
import json
import logging
import os
import sys
import time

import httpx
import websockets

try:
    import orjson

    loads = orjson.loads
except ImportError:  # pragma: no cover
    loads = json.loads

# ─── Configuración base ───────────────────────────────────────────────────────
TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
TG_WORKERS = int(os.environ.get("TG_WORKERS", "4"))
TG_TIMEOUT = float(os.environ.get("TG_TIMEOUT", "6"))
TG_RETRIES = int(os.environ.get("TG_RETRIES", "3"))
TG_RATE = float(os.environ.get("TG_RATE", "1.0"))  # msgs/s sostenidos a tu chat (Telegram: ~1/s)
TG_BURST = int(os.environ.get("TG_BURST", "3"))  # ráfaga permitida antes de frenar a TG_RATE
TG_KEEPALIVE = float(os.environ.get("TG_KEEPALIVE", "25"))  # s entre pings que mantienen la conexión caliente
SPOT_MAX_PER_MSG = int(os.environ.get("SPOT_MAX_PER_MSG", "8"))  # señales de volumen por mensaje si hay cola

QUOTE = os.environ.get("QUOTE_ASSET", "USDT")
INTERVAL = os.environ.get("INTERVAL", "1m")
WINDOW = int(os.environ.get("WINDOW", "20"))
VOL_RATIO = float(os.environ.get("VOL_RATIO", "3"))
MIN_MOVE = float(os.environ.get("MIN_MOVE", "0.02"))
MIN_QUOTE_VOL = float(os.environ.get("MIN_QUOTE_VOL", "50000"))
COOLDOWN = int(os.environ.get("COOLDOWN", "900"))
STREAMS_PER_CONN = int(os.environ.get("STREAMS_PER_CONN", "200"))
MIN_24H_QUOTE_VOL = float(os.environ.get("MIN_24H_QUOTE_VOL", "100000"))
PRELOAD_LIMIT = int(os.environ.get("PRELOAD_LIMIT", "400"))
PRELOAD_CONCURRENCY = int(os.environ.get("PRELOAD_CONCURRENCY", "20"))

# ─── Fear & Greed ─────────────────────────────────────────────────────────────
FNG_EXTREME_FEAR = int(os.environ.get("FNG_EXTREME_FEAR", "25"))
FNG_EXTREME_GREED = int(os.environ.get("FNG_EXTREME_GREED", "75"))
FNG_CHECK_INTERVAL = int(os.environ.get("FNG_CHECK_INTERVAL", "900"))
FNG_COOLDOWN = int(os.environ.get("FNG_COOLDOWN", "21600"))

# ─── Long/Short (top N por volumen de futuros) ────────────────────────────────
LS_TOP_N = int(os.environ.get("LS_TOP_N", "50"))
LS_PERIOD = os.environ.get("LS_PERIOD", "5m")  # el dato de Binance se actualiza cada 5 min
LS_CHECK_INTERVAL = int(os.environ.get("LS_CHECK_INTERVAL", "60"))
LS_LONG_THRESHOLD = float(os.environ.get("LS_LONG_THRESHOLD", "0.70"))
LS_SHORT_THRESHOLD = float(os.environ.get("LS_SHORT_THRESHOLD", "0.70"))
LS_COOLDOWN = int(os.environ.get("LS_COOLDOWN", "3600"))
LS_CONCURRENCY = int(os.environ.get("LS_CONCURRENCY", "16"))
LS_MAX_PER_CYCLE = int(os.environ.get("LS_MAX_PER_CYCLE", "10"))

# ─── Funding Rate (todos los perpetuos) ───────────────────────────────────────
FUNDING_THRESHOLD = float(os.environ.get("FUNDING_THRESHOLD", "0.001"))  # 0.1%
FUNDING_COOLDOWN = int(os.environ.get("FUNDING_COOLDOWN", "7200"))
FUNDING_MAX_PER_MSG = int(os.environ.get("FUNDING_MAX_PER_MSG", "15"))

# ─── Endpoints ────────────────────────────────────────────────────────────────
BINANCE_REST = "https://api.binance.com/api/v3/exchangeInfo"
BINANCE_TICKER_24H = "https://api.binance.com/api/v3/ticker/24hr"
BINANCE_KLINES = "https://api.binance.com/api/v3/klines"
BINANCE_WS = "wss://stream.binance.com:9443/stream?streams="

FAPI_EXCHANGE = "https://fapi.binance.com/fapi/v1/exchangeInfo"
FAPI_TICKER_24H = "https://fapi.binance.com/fapi/v1/ticker/24hr"
FAPI_PREMIUM = "https://fapi.binance.com/fapi/v1/premiumIndex"
FAPI_LS_GLOBAL = "https://fapi.binance.com/futures/data/globalLongShortAccountRatio"
FAPI_LS_TOP = "https://fapi.binance.com/futures/data/topLongShortAccountRatio"
# Desde 2026 los streams de mercado de futuros viven bajo /market/ (la ruta antigua
# /stream conecta pero ya no envía markPrice).
FSTREAM_MARK = "wss://fstream.binance.com/market/stream?streams=!markPrice@arr@1s"
FNG_API = "https://api.alternative.me/fng/?limit=1"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
# httpx loguea cada petición con la URL completa → filtraba el token de Telegram en los logs.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("bot")

sentiment_state = {"fng_value": None, "fng_label": None}
_tasks = set()


def spawn(coro):
    t = asyncio.create_task(coro)
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)
    return t


def safe(e):
    """Texto de error sin el token de Telegram."""
    return str(e).replace(TELEGRAM_TOKEN, "***")[:200]


# ─── Telegram: despachador con prioridad + conexiones calientes ───────────────
PRIO_SPOT, PRIO_FUNDING, PRIO_FNG, PRIO_LS = 0, 1, 1, 2


class Notifier:
    """
    Cómo sale un mensaje:
      1. send() / send_spot() lo dejan en cola al instante (no bloquean a quien detecta la señal).
      2. Un único despachador espera un hueco de envío (≈1 msg/s por chat, con una ráfaga corta de
         TG_BURST) y SOLO ENTONCES elige lo más urgente que haya. Si hay varias señales de volumen
         esperando, las fusiona en un mensaje: en un pump general evita la cola de decenas de segundos
         y los 429.
      3. Hasta TG_WORKERS envíos viajan a la vez por conexiones TLS ya abiertas.
      4. Un 429 pausa TODOS los envíos el tiempo que pide Telegram (no se martillea).
    """

    def __init__(self):
        self.n = max(TG_WORKERS, 1)
        self.base = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}"
        self.client = httpx.AsyncClient(
            limits=httpx.Limits(
                max_keepalive_connections=self.n + 2, max_connections=self.n + 2, keepalive_expiry=120
            ),
            timeout=httpx.Timeout(TG_TIMEOUT, connect=4),
        )
        self.heap = []  # mensajes normales: (prio, seq, msg)
        self.spot = []  # señales de volumen pendientes (se fusionan al despachar)
        self.seq = itertools.count()
        self.wake = asyncio.Event()
        self.inflight = asyncio.Semaphore(self.n)
        self.tokens = float(TG_BURST)
        self.t_tokens = time.monotonic()
        self.blocked_until = 0.0  # 429 global (reloj monotónico)

    # ── API pública ──
    def send(self, text, buttons=None, prio=PRIO_FUNDING):
        """buttons: lista de (texto, url). Un botón por fila."""
        msg = {"text": text, "buttons": buttons, "prio": prio, "tries": 0, "t0": time.time(), "t_event": None}
        heapq.heappush(self.heap, (prio, next(self.seq), msg))
        self.wake.set()

    def send_spot(self, sig):
        """sig: dict base/ratio/move/price/qv/taker/t_event. Varias pendientes → un solo mensaje."""
        sig["t0"] = time.time()
        self.spot.append(sig)
        self.wake.set()

    # ── Conexión caliente ──
    async def start(self):
        try:  # mide el coste de una conexión nueva frente a una caliente
            t = time.time()
            await self.client.get(f"{self.base}/getMe")
            cold = (time.time() - t) * 1000
            t = time.time()
            await self.client.get(f"{self.base}/getMe")
            warm = (time.time() - t) * 1000
            log.info(
                "Telegram getMe: conexión nueva %.0f ms · conexión caliente %.0f ms "
                "(la diferencia es el handshake que se evita)", cold, warm,
            )
        except Exception as e:
            log.warning("Warm-up Telegram falló: %s", safe(e))
        await self._ping()  # abre el resto del pool ya, no en la primera señal
        spawn(self._keepalive())
        spawn(self._dispatcher())

    async def _ping(self):
        rs = await asyncio.gather(
            *(self.client.get(f"{self.base}/getMe") for _ in range(self.n)), return_exceptions=True
        )
        bad = [r for r in rs if isinstance(r, Exception)]
        if bad:
            log.warning("Ping Telegram falló: %s", safe(bad[0]))

    async def _keepalive(self):
        """Pings concurrentes: así TODAS las conexiones del pool siguen abiertas, no solo una."""
        while True:
            await asyncio.sleep(TG_KEEPALIVE)
            await self._ping()

    # ── Despacho ──
    async def _gate(self):
        """Espera un hueco: respeta ~TG_RATE msg/s (ráfaga TG_BURST) y los 429 de Telegram."""
        while True:
            now = time.monotonic()
            if now < self.blocked_until:
                await asyncio.sleep(self.blocked_until - now)
                continue
            self.tokens = min(float(TG_BURST), self.tokens + (now - self.t_tokens) * TG_RATE)
            self.t_tokens = now
            if self.tokens >= 1.0:
                self.tokens -= 1.0
                return
            await asyncio.sleep((1.0 - self.tokens) / TG_RATE)

    def _take(self):
        """Lo más urgente AHORA. Se llama justo antes de enviar para fusionar lo que haya llegado."""
        if self.heap and self.heap[0][0] <= PRIO_SPOT:  # reintento de volumen
            return heapq.heappop(self.heap)[2]
        if self.spot:
            self.spot.sort(key=lambda s: s["ratio"], reverse=True)
            batch, self.spot = self.spot[:SPOT_MAX_PER_MSG], self.spot[SPOT_MAX_PER_MSG:]
            events = [s["t_event"] for s in batch if s.get("t_event")]
            return {
                "text": spot_message(batch),
                "buttons": [(f"Abrir {s['base']}/{QUOTE}", spot_url(s["base"])) for s in batch[:5]],
                "prio": PRIO_SPOT,
                "tries": 0,
                "t0": min(s["t0"] for s in batch),
                "t_event": min(events) if events else None,
                "n": len(batch),
            }
        return heapq.heappop(self.heap)[2]

    async def _dispatcher(self):
        while True:
            while not (self.spot or self.heap):
                self.wake.clear()
                await self.wake.wait()
            await self.inflight.acquire()  # envíos simultáneos máximos
            await self._gate()
            spawn(self._deliver(self._take()))

    async def _deliver(self, msg):
        retry = None
        try:
            payload = {"chat_id": CHAT_ID, "text": msg["text"], "disable_web_page_preview": True}
            if msg["buttons"]:
                payload["reply_markup"] = {"inline_keyboard": [[{"text": t, "url": u}] for t, u in msg["buttons"]]}
            t_send = time.time()
            r = await self.client.post(f"{self.base}/sendMessage", json=payload)
            t_done = time.time()
            if r.status_code == 200:
                self._log_ok(msg, t_send, t_done)
                return
            if r.status_code == 429:
                try:
                    retry = float(r.json()["parameters"]["retry_after"]) + 0.1
                except Exception:
                    retry = 1.0
                self.blocked_until = max(self.blocked_until, time.monotonic() + retry)
                log.warning("Telegram 429: pauso todos los envíos %.1f s", retry)
                retry = 0  # la pausa global ya espera; el reintento vuelve a la cola
            elif r.status_code >= 500:
                retry = 0.5
            else:
                log.error("Telegram %s: %s", r.status_code, r.text[:200])
                return
        except Exception as e:
            log.error("Error Telegram: %s", safe(e))
            retry = 0.5
        finally:
            self.inflight.release()

        if retry is not None and msg["tries"] < TG_RETRIES:
            msg["tries"] += 1
            if retry:
                await asyncio.sleep(retry)
            heapq.heappush(self.heap, (msg["prio"], next(self.seq), msg))
            self.wake.set()

    @staticmethod
    def _log_ok(msg, t_send, t_done):
        queue_ms = (t_send - msg["t0"]) * 1000
        http_ms = (t_done - t_send) * 1000
        te = msg.get("t_event")
        total = f" · evento→Telegram {t_done * 1000 - te:.0f} ms" if te else ""
        many = f" ({msg['n']} señales)" if msg.get("n", 1) > 1 else ""
        log.info("TG enviado%s: cola %.0f ms · HTTP %.0f ms%s", many, queue_ms, http_ms, total)


def fng_line():
    v, label = sentiment_state["fng_value"], sentiment_state["fng_label"]
    return "" if v is None else f"\nFear & Greed: {v} ({label})"


def spot_url(base):
    return f"https://www.binance.com/en/trade/{base}_{QUOTE}?type=spot"


def fut_url(sym):
    return f"https://www.binance.com/en/futures/{sym}"


# La PRIMERA línea de cada mensaje es lo que se ve en la pantalla de bloqueo:
# lleva el dato clave para decidir sin abrir Telegram. El detalle va debajo.
def fmt_x(r):
    """Multiplicador de volumen: 7.4x por debajo de 10, 13x a partir de ahí."""
    return f"{r:.1f}x" if r < 10 else f"{r:.0f}x"


def spot_line(s):
    line = f"{s['base']} {s['move'] * 100:+.1f}% · {fmt_x(s['ratio'])}"
    if s.get("taker") is not None:
        line += f" · {s['taker'] * 100:.0f}% compras"
    return line


def spot_message(sigs):
    """Una señal → formato de siempre. Varias → la más fuerte arriba y el resto en lista."""
    s = sigs[0]
    head = f"⚡ {spot_line(s)}" + (f" (+{len(sigs) - 1} más)" if len(sigs) > 1 else "")
    lines = [
        head,
        f"{s['base']}/{QUOTE} ({INTERVAL}) · precio {s['price']:.8g}",
        f"Volumen en {QUOTE}: {s['qv']:,.0f}",
    ]
    if len(sigs) > 1:
        lines.append("")
        lines.extend(f"• {spot_line(o)} · vol {o['qv']:,.0f}" for o in sigs[1:])
    return "\n".join(lines) + fng_line()


# ─── Spot volume scanner ──────────────────────────────────────────────────────

async def fetch_symbols(client):
    for attempt in range(5):
        try:
            r = await client.get(BINANCE_REST, timeout=20)
            r.raise_for_status()
            candidates = [
                s["symbol"]
                for s in r.json()["symbols"]
                if s["status"] == "TRADING"
                and s["quoteAsset"] == QUOTE
                and s.get("isSpotTradingAllowed")
            ]
            break
        except Exception as e:
            log.warning("No pude leer exchangeInfo (%s), reintento %d", e, attempt + 1)
            await asyncio.sleep(10 * (attempt + 1))
    else:
        raise RuntimeError("No se pudo obtener la lista de pares de Binance")

    try:
        r = await client.get(BINANCE_TICKER_24H, timeout=20)
        r.raise_for_status()
        cset = set(candidates)
        vol_map = {
            t["symbol"]: float(t.get("quoteVolume", 0)) for t in r.json() if t.get("symbol") in cset
        }
        filtered = [s for s in candidates if vol_map.get(s, 0) >= MIN_24H_QUOTE_VOL]
        filtered.sort(key=lambda s: vol_map.get(s, 0), reverse=True)
        log.info(
            "Pares spot %s: %d candidatos → %d tras filtro 24h (>= %.0f)",
            QUOTE, len(candidates), len(filtered), MIN_24H_QUOTE_VOL,
        )
        return filtered
    except Exception as e:
        log.warning("No pude obtener ticker 24h (%s). Uso lista sin filtrar.", e)
        return candidates


async def preload_history(client, symbols, vols):
    to_load = symbols[:PRELOAD_LIMIT]
    if not to_load:
        return
    sem = asyncio.Semaphore(PRELOAD_CONCURRENCY)
    loaded = 0

    async def one(sym):
        nonlocal loaded
        async with sem:
            for attempt in range(2):
                try:
                    r = await client.get(
                        BINANCE_KLINES,
                        params={"symbol": sym, "interval": INTERVAL, "limit": WINDOW + 1},
                        timeout=12,
                    )
                    r.raise_for_status()
                    # La última vela es la que está en curso: se descarta para que el
                    # promedio solo use velas CERRADAS.
                    qvs = [float(k[7]) for k in r.json()[:-1]]
                    if qvs:
                        vols[sym] = collections.deque(qvs[-WINDOW:], maxlen=WINDOW)
                        loaded += 1
                    return
                except Exception:
                    await asyncio.sleep(1)

    await asyncio.gather(*(one(s) for s in to_load))
    log.info("Historial precargado para %d/%d pares", loaded, len(to_load))


def check(sym, k, vols, last, alerted, now):
    """
    Se llama en CADA actualización de vela (abierta o cerrada).
    Dispara en cuanto se cumplen las condiciones, sin esperar al cierre.
    Devuelve (ratio, move, qv, precio, taker) o None.
    taker = fracción del volumen que son compras agresivas (None si Binance no lo envía).
    """
    hist = vols.get(sym)
    if hist is None:
        hist = vols[sym] = collections.deque(maxlen=WINDOW)
    qv = float(k["q"])
    result = None

    if len(hist) == WINDOW and alerted.get(sym) != k["t"]:
        o = float(k["o"])
        c = float(k["c"])
        if o > 0 and qv >= MIN_QUOTE_VOL and (c - o) / o >= MIN_MOVE:
            avg = sum(hist) / WINDOW
            if avg > 0 and qv >= VOL_RATIO * avg and now - last.get(sym, 0) > COOLDOWN:
                last[sym] = now
                alerted[sym] = k["t"]  # una sola alerta por vela
                q_taker = k.get("Q")
                taker = float(q_taker) / qv if q_taker is not None and qv > 0 else None
                result = (qv / avg, (c - o) / o, qv, c, taker)

    if k["x"]:  # vela cerrada → entra al histórico
        hist.append(qv)
    return result


async def watch_group(group, tg, vols, last, alerted):
    streams = "/".join(f"{s.lower()}@kline_{INTERVAL}" for s in group)
    url = BINANCE_WS + streams
    backoff = 3
    while True:
        try:
            async with websockets.connect(
                url, ping_interval=20, max_size=2**22, compression=None, open_timeout=10
            ) as ws:
                log.info("Conectado a %d pares spot", len(group))
                backoff = 3
                async for raw in ws:
                    msg = loads(raw)
                    k = msg.get("data", {}).get("k")
                    if not k:
                        continue
                    res = check(k["s"], k, vols, last, alerted, time.time())
                    if not res:
                        continue
                    ratio, move, qv, price, taker = res
                    sym = k["s"]
                    base = sym[: -len(QUOTE)]
                    ev = msg["data"].get("E")
                    tg.send_spot(
                        {"base": base, "ratio": ratio, "move": move, "price": price,
                         "qv": qv, "taker": taker, "t_event": ev}
                    )
                    lag = f" | retraso evento→bot {int(time.time() * 1000 - ev)} ms" if ev else ""
                    log.info("SEÑAL VOLUMEN %s %.1fx +%.2f%%%s", sym, ratio, move * 100, lag)
        except Exception as e:
            log.warning("Conexión spot caída (%s). Reintento en %ds", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


# ─── Futures helpers ──────────────────────────────────────────────────────────

async def fetch_futures_symbols(client):
    """Perpetuos USDT-M ordenados por volumen 24h (desc)."""
    try:
        r = await client.get(FAPI_EXCHANGE, timeout=20)
        r.raise_for_status()
        perps = [
            s["symbol"]
            for s in r.json()["symbols"]
            if s.get("contractType") == "PERPETUAL"
            and s.get("quoteAsset") == "USDT"
            and s.get("status") == "TRADING"
        ]
    except Exception as e:
        log.warning("No pude leer futures exchangeInfo: %s", e)
        return []

    try:
        r = await client.get(FAPI_TICKER_24H, timeout=20)
        r.raise_for_status()
        pset = set(perps)
        vol_map = {
            t["symbol"]: float(t.get("quoteVolume", 0)) for t in r.json() if t.get("symbol") in pset
        }
        perps.sort(key=lambda s: vol_map.get(s, 0), reverse=True)
        log.info("Futuros USDT-M perpetuos: %d (ordenados por volumen)", len(perps))
    except Exception as e:
        log.warning("No pude ordenar futuros por volumen: %s", e)
    return perps


# ─── Fear & Greed ─────────────────────────────────────────────────────────────

async def monitor_fear_greed(client, tg):
    last_zone = None
    last_ts = 0
    while True:
        try:
            r = await client.get(FNG_API, timeout=10)
            r.raise_for_status()
            data = r.json()["data"][0]
            value = int(data["value"])
            label = data["value_classification"]
            sentiment_state["fng_value"] = value
            sentiment_state["fng_label"] = label

            now = time.time()
            zone = "fear" if value <= FNG_EXTREME_FEAR else "greed" if value >= FNG_EXTREME_GREED else None
            if zone and zone != last_zone and (now - last_ts) > FNG_COOLDOWN:
                emoji = "😨" if zone == "fear" else "🤑"
                msg = (
                    "Extreme Fear → posible oportunidad de compra (contrarian)"
                    if zone == "fear"
                    else "Extreme Greed → posible sobrecalentamiento"
                )
                tg.send(
                    f"{emoji} Fear & Greed Index: {value} — {label}\n{msg}",
                    buttons=[("Ver índice", "https://alternative.me/crypto/fear-and-greed-index/")],
                    prio=PRIO_FNG,
                )
                last_zone, last_ts = zone, now
                log.info("SEÑAL F&G: %d (%s)", value, label)
            elif not zone:
                last_zone = None
        except Exception as e:
            log.warning("Error Fear & Greed: %s", e)
        await asyncio.sleep(FNG_CHECK_INTERVAL)


# ─── Long/Short (top N) ───────────────────────────────────────────────────────

async def fetch_ls(client, sym, sem):
    """Devuelve dict con los datos o None. Lanza RuntimeError('ratelimit') si Binance limita."""
    params = {"symbol": sym, "period": LS_PERIOD, "limit": 1}
    async with sem:
        g, t = await asyncio.gather(
            client.get(FAPI_LS_GLOBAL, params=params, timeout=10),
            client.get(FAPI_LS_TOP, params=params, timeout=10),
            return_exceptions=True,
        )
    if isinstance(g, Exception):
        return None
    if g.status_code in (418, 429):
        raise RuntimeError("ratelimit")
    if g.status_code != 200:
        return None
    gj = g.json()[0]
    out = {
        "sym": sym,
        "long": float(gj["longAccount"]),
        "short": float(gj["shortAccount"]),
        "ratio": float(gj["longShortRatio"]),
        "top_long": None,
        "top_short": None,
    }
    if not isinstance(t, Exception) and t.status_code == 200:
        try:
            tj = t.json()[0]
            out["top_long"] = float(tj["longAccount"])
            out["top_short"] = float(tj["shortAccount"])
        except Exception:
            pass
    return out


def ls_evaluate(d):
    """Condiciones que superan el umbral. Devuelve (alertas, score, etiqueta de la más extrema)."""
    alerts, score, tag = [], 0.0, ""
    checks = (
        (d["long"], LS_LONG_THRESHOLD, "Global Longs", "longs"),
        (d["short"], LS_SHORT_THRESHOLD, "Global Shorts", "shorts"),
        (d["top_long"], LS_LONG_THRESHOLD, "Top Traders Longs", "top longs"),
        (d["top_short"], LS_SHORT_THRESHOLD, "Top Traders Shorts", "top shorts"),
    )
    for value, threshold, name, short in checks:
        if value is not None and value >= threshold:
            alerts.append(f"{name} {value * 100:.1f}%")
            if value > score:
                score, tag = value, f"{value * 100:.0f}% {short}"
    return alerts, score, tag


def ls_message(d, alerts, tag):
    lines = [
        f"⚖️ {d['sym']} {tag} ({LS_PERIOD})",
        f"Global → L {d['long'] * 100:.1f}% / S {d['short'] * 100:.1f}% (ratio {d['ratio']:.2f})",
    ]
    if d["top_long"] is not None:
        lines.append(f"Top Traders → L {d['top_long'] * 100:.1f}% / S {d['top_short'] * 100:.1f}%")
    lines.append("")
    lines.extend(f"• {a}" for a in alerts)
    return "\n".join(lines)


async def monitor_long_short(client, tg, futures_symbols):
    symbols = futures_symbols[:LS_TOP_N]
    if not symbols:
        return
    last_alert = {}
    sem = asyncio.Semaphore(LS_CONCURRENCY)
    log.info("Long/Short activo sobre top %d futuros (cada %ds)", len(symbols), LS_CHECK_INTERVAL)

    while True:
        rate_limited = False
        results = await asyncio.gather(*(fetch_ls(client, s, sem) for s in symbols), return_exceptions=True)
        now = time.time()
        found = []
        for d in results:
            if isinstance(d, RuntimeError):
                rate_limited = True
                continue
            if not d or now - last_alert.get(d["sym"], 0) < LS_COOLDOWN:
                continue
            alerts, score, tag = ls_evaluate(d)
            if alerts:
                found.append((score, d, alerts, tag))

        found.sort(key=lambda x: x[0], reverse=True)
        for _, d, alerts, tag in found[:LS_MAX_PER_CYCLE]:
            tg.send(ls_message(d, alerts, tag), buttons=[(f"Abrir {d['sym']}", fut_url(d["sym"]))], prio=PRIO_LS)
            last_alert[d["sym"]] = now
            log.info("SEÑAL LS %s: %s", d["sym"], alerts)

        if rate_limited:
            log.warning("Binance limitó Long/Short (418/429). Pauso 60 s")
            await asyncio.sleep(60)
        await asyncio.sleep(LS_CHECK_INTERVAL)


# ─── Funding Rate (TODOS los perpetuos, en vivo) ──────────────────────────────

def process_funding(items, last, tg):
    """items: iterable de (symbol, rate, mark_price). Agrupa los extremos en un solo mensaje."""
    now = time.time()
    ext = []
    for sym, rate, price in items:
        if abs(rate) < FUNDING_THRESHOLD:
            continue
        if not sym.endswith("USDT") or "_" in sym:
            continue
        if now - last.get(sym, 0) < FUNDING_COOLDOWN:
            continue
        ext.append((sym, rate, price))
    if not ext:
        return
    ext.sort(key=lambda x: abs(x[1]), reverse=True)
    shown = ext[:FUNDING_MAX_PER_MSG]
    top_sym, top_rate, _ = shown[0]
    more = f" +{len(shown) - 1} más" if len(shown) > 1 else ""
    lines = [
        f"💰 {top_sym} {top_rate * 100:+.3f}% ({'longs pagan' if top_rate > 0 else 'shorts pagan'}){more}",
        f"Funding extremo (umbral ±{FUNDING_THRESHOLD * 100:.2f}%)",
        "",
    ]
    for sym, rate, _ in shown:
        last[sym] = now  # solo los mostrados entran en cooldown
        emoji = "🔥" if abs(rate) >= FUNDING_THRESHOLD * 2 else "•"
        who = "longs pagan" if rate > 0 else "shorts pagan"
        lines.append(f"{emoji} {sym}: {rate * 100:+.4f}% ({who})")
    buttons = [(f"Abrir {s}", fut_url(s)) for s, _, _ in shown[:5]]
    tg.send("\n".join(lines), buttons=buttons, prio=PRIO_FUNDING)
    log.info("SEÑAL FUNDING: %s", ", ".join(f"{s} {r * 100:+.3f}%" for s, r, _ in shown))


async def funding_rest_poll(client, last, tg):
    r = await client.get(FAPI_PREMIUM, timeout=15)
    r.raise_for_status()
    items = []
    for it in r.json():
        v = it.get("lastFundingRate")
        if v in (None, ""):
            continue
        try:
            items.append((it["symbol"], float(v), float(it.get("markPrice") or 0)))
        except (TypeError, ValueError, KeyError):
            continue
    process_funding(items, last, tg)


async def monitor_funding(client, tg):
    """
    WebSocket !markPrice@arr@1s: funding de todos los perpetuos cada segundo.
    Si el stream falla o se queda mudo, cae a polling REST (/premiumIndex) mientras reconecta.
    """
    last = {}
    backoff = 3
    fails = 0
    log.info("Funding Rate en vivo activo (todos los perpetuos USDT-M)")
    while True:
        try:
            async with websockets.connect(
                FSTREAM_MARK, ping_interval=20, max_size=2**23, compression=None, open_timeout=10
            ) as ws:
                backoff = 3
                while True:
                    raw = await asyncio.wait_for(ws.recv(), timeout=20)
                    fails = 0
                    data = loads(raw).get("data")
                    if not isinstance(data, list):
                        continue
                    items = []
                    for it in data:
                        r = it.get("r")
                        if not r:
                            continue
                        try:
                            items.append((it["s"], float(r), float(it.get("p") or 0)))
                        except (TypeError, ValueError, KeyError):
                            continue
                    process_funding(items, last, tg)
        except Exception as e:
            fails += 1
            log.warning("Stream funding caído (%s). Reintento en %ds", type(e).__name__, backoff)
            if fails >= 2:  # respaldo: no te quedas sin señales de funding
                try:
                    await funding_rest_poll(client, last, tg)
                except Exception as e2:
                    log.warning("Respaldo REST funding falló: %s", e2)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


# ─── Main ─────────────────────────────────────────────────────────────────────

async def main():
    tg = Notifier()
    limits = httpx.Limits(max_keepalive_connections=40, max_connections=60)
    async with httpx.AsyncClient(limits=limits) as client:
        await tg.start()

        symbols = await fetch_symbols(client)
        if not symbols:
            raise RuntimeError("No quedaron pares spot para escanear")
        futures_symbols = await fetch_futures_symbols(client)

        vols, last, alerted = {}, {}, {}

        # Sentimiento y funding arrancan ya, sin esperar a la precarga de historial
        spawn(monitor_fear_greed(client, tg))
        spawn(monitor_funding(client, tg))
        if futures_symbols:
            spawn(monitor_long_short(client, tg, futures_symbols))

        await preload_history(client, symbols, vols)

        tg.send(
            f"✅ Bot iniciado (solo señales, no opera)\n"
            f"• Volumen spot: {len(symbols)} pares {QUOTE} ({INTERVAL}), alerta en tiempo real\n"
            f"• Funding: todos los perpetuos USDT-M, en vivo\n"
            f"• Long/Short: top {min(LS_TOP_N, len(futures_symbols))} futuros\n"
            f"• Fear & Greed activo",
            prio=PRIO_LS,
        )

        groups = [symbols[i:i + STREAMS_PER_CONN] for i in range(0, len(symbols), STREAMS_PER_CONN)]
        await asyncio.gather(*(watch_group(g, tg, vols, last, alerted) for g in groups))


def run():
    try:
        import uvloop
    except ImportError:
        asyncio.run(main())
        return
    if sys.version_info >= (3, 12):
        asyncio.run(main(), loop_factory=uvloop.new_event_loop)
    else:
        uvloop.install()
        asyncio.run(main())


if __name__ == "__main__":
    run()
