# bars_and_signals.py
import json
import os
import time
import math
from dataclasses import dataclass
from collections import deque

from dotenv import load_dotenv
from confluent_kafka import Consumer, Producer

load_dotenv()

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TICKS_TOPIC = os.environ.get("TICKS_TOPIC", "ticks")
SIGNALS_TOPIC = os.environ.get("SIGNALS_TOPIC", "signals")

# --- Strategy parameters (tune later) ---
EMA_FAST = int(os.environ.get("EMA_FAST", "12"))
EMA_SLOW = int(os.environ.get("EMA_SLOW", "26"))
MACD_SIGNAL = int(os.environ.get("MACD_SIGNAL", "9"))

RSI_PERIOD = int(os.environ.get("RSI_PERIOD", "14"))
BB_PERIOD = int(os.environ.get("BB_PERIOD", "20"))
BB_K = float(os.environ.get("BB_K", "2.0"))

ATR_PERIOD = int(os.environ.get("ATR_PERIOD", "14"))
STOP_ATR_MULT = float(os.environ.get("STOP_ATR_MULT", "2.0"))
TRAIL_ATR_MULT = float(os.environ.get("TRAIL_ATR_MULT", "2.0"))
TAKEPROFIT_ATR_MULT = float(os.environ.get("TAKEPROFIT_ATR_MULT", "3.0"))

# Noise control (per symbol+style)
MIN_COOLDOWN_SEC = int(os.environ.get("MIN_COOLDOWN_SEC", "30"))
MIN_ATR_PCT = float(os.environ.get("MIN_ATR_PCT", "0.0005"))  # 0.05%

# --- Kafka (confluent) ---
consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "bars-signals-v3",
    "auto.offset.reset": "latest",
    "enable.auto.commit": True,
})
consumer.subscribe([TICKS_TOPIC])

producer = Producer({"bootstrap.servers": BOOTSTRAP})

# --- Helpers ---
def get_price(msg: dict) -> float | None:
    # Massive trade payloads often use "p" for price; keep fallbacks.
    for k in ("p", "price", "last", "c"):
        v = msg.get(k)
        if isinstance(v, (int, float)) and not (isinstance(v, float) and math.isnan(v)):
            return float(v)
    return None

def ema(prev: float | None, x: float, period: int) -> float:
    a = 2.0 / (period + 1.0)
    return x if prev is None else (a * x + (1 - a) * prev)

def atr_pct(atr: float | None, price: float) -> float:
    if atr is None or price <= 0:
        return 0.0
    return atr / price

def bollinger(closes: deque):
    if len(closes) < BB_PERIOD:
        return None, None, None
    xs = list(closes)[-BB_PERIOD:]
    mean = sum(xs) / BB_PERIOD
    var = sum((x - mean) ** 2 for x in xs) / BB_PERIOD
    std = math.sqrt(var)
    upper = mean + BB_K * std
    lower = mean - BB_K * std
    return lower, mean, upper

@dataclass
class Bar:
    sec: int
    o: float
    h: float
    l: float
    c: float
    n: int = 1

@dataclass
class IndicatorState:
    ema_fast: float | None = None
    ema_slow: float | None = None
    macd: float | None = None
    macd_signal: float | None = None

    closes: deque = None

    # RSI (Wilder)
    rsi_avg_gain: float | None = None
    rsi_avg_loss: float | None = None
    rsi: float | None = None

    # ATR (Wilder)
    atr: float | None = None

    prev_close: float | None = None

@dataclass
class PositionState:
    pos: str = "FLAT"     # FLAT, LONG, SHORT
    entry: float | None = None
    stop: float | None = None
    trail: float | None = None
    tp: float | None = None

@dataclass
class CooldownState:
    last_emit_sec: int | None = None

bars: dict[str, Bar] = {}
ind: dict[str, IndicatorState] = {}
pos_trend: dict[str, PositionState] = {}
pos_mr: dict[str, PositionState] = {}
cooldowns: dict[tuple[str, str], CooldownState] = {}

def can_emit(symbol: str, style: str, now_sec: int) -> bool:
    cd = cooldowns.setdefault((symbol, style), CooldownState())
    if cd.last_emit_sec is None:
        return True
    return (now_sec - cd.last_emit_sec) >= MIN_COOLDOWN_SEC

def mark_emit(symbol: str, style: str, now_sec: int):
    cooldowns.setdefault((symbol, style), CooldownState()).last_emit_sec = now_sec

def wilder_update_rsi(s: IndicatorState, close: float):
    if s.prev_close is None:
        s.prev_close = close
        return

    change = close - s.prev_close
    gain = max(change, 0.0)
    loss = max(-change, 0.0)

    if s.rsi_avg_gain is None or s.rsi_avg_loss is None:
        s.rsi_avg_gain = gain
        s.rsi_avg_loss = loss
    else:
        n = RSI_PERIOD
        s.rsi_avg_gain = (s.rsi_avg_gain * (n - 1) + gain) / n
        s.rsi_avg_loss = (s.rsi_avg_loss * (n - 1) + loss) / n

    if s.rsi_avg_loss == 0:
        s.rsi = 100.0
    else:
        rs = s.rsi_avg_gain / s.rsi_avg_loss
        s.rsi = 100.0 - (100.0 / (1.0 + rs))

    s.prev_close = close

def wilder_update_atr(s: IndicatorState, high: float, low: float, close: float):
    # Use prev_close if available; if not, treat TR as high-low.
    prev_close = s.prev_close if s.prev_close is not None else close
    tr = max(high - low, abs(high - prev_close), abs(low - prev_close))

    if s.atr is None:
        s.atr = tr
    else:
        n = ATR_PERIOD
        s.atr = (s.atr * (n - 1) + tr) / n

def update_trailing(p: PositionState, s: IndicatorState, price: float):
    if s.atr is None:
        return
    if p.pos == "LONG":
        new_trail = price - s.atr * TRAIL_ATR_MULT
        p.trail = new_trail if p.trail is None else max(p.trail, new_trail)
    elif p.pos == "SHORT":
        new_trail = price + s.atr * TRAIL_ATR_MULT
        p.trail = new_trail if p.trail is None else min(p.trail, new_trail)

def emit_signal(symbol: str, style: str, signal: str, price: float, now_sec: int,
                stop: float | None, trail: float | None, tp: float | None, reason: dict):
    out = {
        "ts_sec": now_sec,
        "symbol": symbol,
        "style": style,              # trend_following | mean_reversion
        "signal": signal,            # ENTER_LONG/EXIT_LONG/ENTER_SHORT/EXIT_SHORT
        "price": price,
        "stop_loss": stop,
        "trailing_stop": trail,
        "take_profit": tp,
        "reason": reason,
    }
    producer.produce(SIGNALS_TOPIC, key=symbol, value=json.dumps(out))
    producer.poll(0)
    producer.flush(1)
    print("SIGNAL:", out)

def maybe_exit_on_risk(symbol: str, style: str, p: PositionState, s: IndicatorState, price: float, now_sec: int):
    if p.pos == "LONG":
        hit_stop = (p.stop is not None and price <= p.stop)
        hit_trail = (p.trail is not None and price <= p.trail)
        hit_tp = (p.tp is not None and price >= p.tp)
        if hit_stop or hit_trail or hit_tp:
            if can_emit(symbol, style, now_sec):
                reason = {"exit_reason": "stop/trail/tp", "atr": s.atr, "stop": p.stop, "trail": p.trail, "tp": p.tp}
                emit_signal(symbol, style, "EXIT_LONG", price, now_sec, p.stop, p.trail, p.tp, reason)
                mark_emit(symbol, style, now_sec)
            p.pos, p.entry, p.stop, p.trail, p.tp = "FLAT", None, None, None, None

    elif p.pos == "SHORT":
        hit_stop = (p.stop is not None and price >= p.stop)
        hit_trail = (p.trail is not None and price >= p.trail)
        hit_tp = (p.tp is not None and price <= p.tp)
        if hit_stop or hit_trail or hit_tp:
            if can_emit(symbol, style, now_sec):
                reason = {"exit_reason": "stop/trail/tp", "atr": s.atr, "stop": p.stop, "trail": p.trail, "tp": p.tp}
                emit_signal(symbol, style, "EXIT_SHORT", price, now_sec, p.stop, p.trail, p.tp, reason)
                mark_emit(symbol, style, now_sec)
            p.pos, p.entry, p.stop, p.trail, p.tp = "FLAT", None, None, None, None

def enter_position(symbol: str, style: str, p: PositionState, side: str, price: float, s: IndicatorState, now_sec: int, reason: dict):
    if s.atr is None:
        return
    if atr_pct(s.atr, price) < MIN_ATR_PCT:
        return
    if not can_emit(symbol, style, now_sec):
        return

    p.entry = price

    if side == "LONG":
        p.pos = "LONG"
        p.stop = price - s.atr * STOP_ATR_MULT
        p.trail = p.stop
        p.tp = price + s.atr * TAKEPROFIT_ATR_MULT
        emit_signal(symbol, style, "ENTER_LONG", price, now_sec, p.stop, p.trail, p.tp, reason)
    else:
        p.pos = "SHORT"
        p.stop = price + s.atr * STOP_ATR_MULT
        p.trail = p.stop
        p.tp = price - s.atr * TAKEPROFIT_ATR_MULT
        emit_signal(symbol, style, "ENTER_SHORT", price, now_sec, p.stop, p.trail, p.tp, reason)

    mark_emit(symbol, style, now_sec)

def exit_position(symbol: str, style: str, p: PositionState, side: str, price: float, s: IndicatorState, now_sec: int, reason: dict):
    if not can_emit(symbol, style, now_sec):
        return

    if side == "LONG" and p.pos == "LONG":
        emit_signal(symbol, style, "EXIT_LONG", price, now_sec, p.stop, p.trail, p.tp, reason)
        mark_emit(symbol, style, now_sec)
        p.pos, p.entry, p.stop, p.trail, p.tp = "FLAT", None, None, None, None

    elif side == "SHORT" and p.pos == "SHORT":
        emit_signal(symbol, style, "EXIT_SHORT", price, now_sec, p.stop, p.trail, p.tp, reason)
        mark_emit(symbol, style, now_sec)
        p.pos, p.entry, p.stop, p.trail, p.tp = "FLAT", None, None, None, None

def close_bar_and_update(symbol: str, b: Bar):
    s = ind.setdefault(symbol, IndicatorState(closes=deque(maxlen=max(BB_PERIOD, 250))))
    pT = pos_trend.setdefault(symbol, PositionState())
    pM = pos_mr.setdefault(symbol, PositionState())

    close = b.c
    s.closes.append(close)

    # Update RSI/ATR
    wilder_update_rsi(s, close)
    wilder_update_atr(s, b.h, b.l, close)

    # Update EMAs and MACD
    s.ema_fast = ema(s.ema_fast, close, EMA_FAST)
    s.ema_slow = ema(s.ema_slow, close, EMA_SLOW)
    if s.ema_fast is not None and s.ema_slow is not None:
        s.macd = s.ema_fast - s.ema_slow
        s.macd_signal = ema(s.macd_signal, s.macd, MACD_SIGNAL)

    now_sec = b.sec

    # Update trailing & risk exits
    update_trailing(pT, s, close)
    update_trailing(pM, s, close)
    maybe_exit_on_risk(symbol, "trend_following", pT, s, close, now_sec)
    maybe_exit_on_risk(symbol, "mean_reversion", pM, s, close, now_sec)

    # ---------- Trend-following (EMA + MACD confirmation) ----------
    if s.ema_fast is not None and s.ema_slow is not None and s.macd is not None and s.macd_signal is not None and s.atr is not None:
        # Enter long
        if pT.pos == "FLAT" and s.ema_fast > s.ema_slow and s.macd > s.macd_signal:
            reason = {"ema_fast": s.ema_fast, "ema_slow": s.ema_slow, "macd": s.macd, "macd_signal": s.macd_signal, "atr": s.atr}
            enter_position(symbol, "trend_following", pT, "LONG", close, s, now_sec, reason)

        # Enter short
        if pT.pos == "FLAT" and s.ema_fast < s.ema_slow and s.macd < s.macd_signal:
            reason = {"ema_fast": s.ema_fast, "ema_slow": s.ema_slow, "macd": s.macd, "macd_signal": s.macd_signal, "atr": s.atr}
            enter_position(symbol, "trend_following", pT, "SHORT", close, s, now_sec, reason)

        # Exit long on reversal
        if pT.pos == "LONG" and (s.ema_fast < s.ema_slow or s.macd < s.macd_signal):
            reason = {"exit_reason": "trend_reversal", "ema_fast": s.ema_fast, "ema_slow": s.ema_slow, "macd": s.macd, "macd_signal": s.macd_signal}
            exit_position(symbol, "trend_following", pT, "LONG", close, s, now_sec, reason)

        # Exit short on reversal
        if pT.pos == "SHORT" and (s.ema_fast > s.ema_slow or s.macd > s.macd_signal):
            reason = {"exit_reason": "trend_reversal", "ema_fast": s.ema_fast, "ema_slow": s.ema_slow, "macd": s.macd, "macd_signal": s.macd_signal}
            exit_position(symbol, "trend_following", pT, "SHORT", close, s, now_sec, reason)

    # ---------- Mean reversion (Bollinger + RSI) ----------
    lower, mid, upper = bollinger(s.closes)
    if lower is not None and upper is not None and s.rsi is not None and s.atr is not None:
        # Enter long: lower band + oversold
        if pM.pos == "FLAT" and close <= lower and s.rsi <= 30:
            reason = {"bb_lower": lower, "bb_mid": mid, "bb_upper": upper, "rsi": s.rsi, "atr": s.atr}
            enter_position(symbol, "mean_reversion", pM, "LONG", close, s, now_sec, reason)

        # Enter short: upper band + overbought
        if pM.pos == "FLAT" and close >= upper and s.rsi >= 70:
            reason = {"bb_lower": lower, "bb_mid": mid, "bb_upper": upper, "rsi": s.rsi, "atr": s.atr}
            enter_position(symbol, "mean_reversion", pM, "SHORT", close, s, now_sec, reason)

        # Exit long: revert to mid or RSI normalization
        if pM.pos == "LONG" and (close >= mid or s.rsi >= 50):
            reason = {"exit_reason": "reversion", "bb_mid": mid, "rsi": s.rsi}
            exit_position(symbol, "mean_reversion", pM, "LONG", close, s, now_sec, reason)

        # Exit short: revert to mid or RSI normalization
        if pM.pos == "SHORT" and (close <= mid or s.rsi <= 50):
            reason = {"exit_reason": "reversion", "bb_mid": mid, "rsi": s.rsi}
            exit_position(symbol, "mean_reversion", pM, "SHORT", close, s, now_sec, reason)


print(f"bars_and_signals started. Consuming '{TICKS_TOPIC}' and producing '{SIGNALS_TOPIC}' on {BOOTSTRAP}")
print(f"Simultaneous styles: trend_following + mean_reversion. LONG+SHORT enabled.")
print(f"Cooldown per symbol/style: {MIN_COOLDOWN_SEC}s")

try:
    while True:
        m = consumer.poll(1.0)
        if m is None:
            continue
        if m.error():
            continue

        symbol = m.key().decode("utf-8") if m.key() else "UNKNOWN"
        payload = json.loads(m.value().decode("utf-8"))

        price = get_price(payload)
        if price is None:
            continue

        sec = int(time.time())  # arrival-time bucket (1s bars)

        b = bars.get(symbol)
        if b is None or b.sec != sec:
            if b is not None:
                close_bar_and_update(symbol, b)
            bars[symbol] = Bar(sec=sec, o=price, h=price, l=price, c=price, n=1)
        else:
            b.h = max(b.h, price)
            b.l = min(b.l, price)
            b.c = price
            b.n += 1

except KeyboardInterrupt:
    print("Stopping...")
finally:
    consumer.close()