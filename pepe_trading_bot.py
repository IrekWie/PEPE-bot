from datetime import datetime, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import logging
import os
import socket
import sys
import threading
import time
import pandas as pd
from pybit.unified_trading import HTTP
import requests
from requests.adapters import HTTPAdapter

try:
    sys.stdout.reconfigure(line_buffering=True)
except Exception:
    pass

logging.getLogger("urllib3.connectionpool").setLevel(logging.ERROR)
socket.setdefaulttimeout(15)

BYBIT_API_KEY = os.environ.get("BYBIT_API_KEY", "TUTAJ_TWÓJ_KEY").strip()
BYBIT_API_SECRET = os.environ.get("BYBIT_API_SECRET", "TUTAJ_TWÓJ_SECRET").strip()

TESTNET = False
CATEGORY = "spot"
TARGET_SYMBOL = "PEPEUSDC"
TARGET_BASE_COIN = "PEPE"
QUOTE_COIN = "USDC"
INTERVAL = "15"

CAPITAL_ALLOCATION_PCT = 0.96
MIN_EXCHANGE_NOTIONAL = 5.2
MIN_24H_TURNOVER_USD = 30000.0
USDC_MAX_SPREAD_PCT = 0.0050
INSUFFICIENT_BALANCE_COOLDOWN_SEC = 60
STATUS_LOG_INTERVAL_SEC = 300

# Zaostrzone parametry wejść na dole i wyjść na górce (100% pozycji w grze)
SURGE_LOOKBACK_CANDLES = 24       # 24 świece 15M = 6h podglądu poprzedniego rajdu
SURGE_THRESHOLD_PCT = 0.035       # Wzrost >= +3.5% w 6h traktujemy jako duży rajd
POST_SURGE_DIP_PCT = 0.038        # Po dużym rajdzie wymagamy głębszego cofnięcia min. 3.8%
POST_SURGE_REBOUND_MIN = 0.0090   # Odbicie min. +0.90% po dużym rajdzie
BASE_REBOUND_MIN = 0.0070         # Standardowe odbicie min. +0.70% od dołka
MAX_REBOUND_FOR_ENTRY = 0.0220    # Maks. odbicie od dołka 4 świec przy wejściu (+2.20%)
MAX_ENTRY_RSI = 48.0              # Maks. RSI przy wejściu po odbiciu

BE_TRIGGER_GAIN_PCT = 0.010       # Od +1.0% SL idzie na Break-Even (+0.35%)
TOP_RESISTANCE_GAIN_PCT = 0.015   # Wyjście na górce/oporze EMA/BB od +1.5% zysku
BEARISH_CROSS_MIN_GAIN = 0.008    # Wyjście na przecięciu EMA w dół od +0.8% zysku
HARD_STOP_PCT = 0.011             # Twardy stop -1.1% od wejścia
EQUITY_DROP_LIMIT_USD = 10.0      # Awaryjny zrzut przy spadku salda o 10 USD od szczytu
MAX_DAILY_LOSS_USD = 20.0         # Dzienny limit straty -20 USD
COOLDOWN_AFTER_EXIT_SEC = 900     # 15 min przerwy po zamknięciu pozycji

APP_URL = os.environ.get("RENDER_EXTERNAL_URL", "https://bybit-bot-i1lw.onrender.com")
POSITIONS_FILE = "active_spot_positions.json"
TRADE_HISTORY_FILE = "trade_history.json"
PORTFOLIO_STATE_FILE = "portfolio_state.json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

lock_pos = threading.RLock()
lock_history = threading.RLock()
lock_state = threading.RLock()
instrument_filters = {}
last_exit_timestamp = 0.0
insufficient_balance_until = 0.0
last_status_log_ts = 0.0

session = HTTP(
    testnet=TESTNET,
    api_key=BYBIT_API_KEY,
    api_secret=BYBIT_API_SECRET,
    recv_window=20000,
)
session.endpoint = "https://api.bybit.eu"

adapter = HTTPAdapter(pool_connections=20, pool_maxsize=20)
if hasattr(session, "client") and isinstance(session.client, requests.Session):
    session.client.mount("https://", adapter)
    session.client.mount("http://", adapter)


def safe_float(val, default=0.0):
    try:
        if val is None or str(val).strip() == "":
            return default
        return float(val)
    except (ValueError, TypeError):
        return default


def get_symbol_lot_filter(symbol):
    if symbol in instrument_filters:
        return instrument_filters[symbol]
    try:
        res = session.get_instruments_info(category=CATEGORY, symbol=symbol)
        if res.get("retCode") == 0 and res.get("result", {}).get("list"):
            lot = res["result"]["list"][0].get("lotSizeFilter", {})
            step = lot.get("basePrecision") or lot.get("qtyStep") or "1"
            min_q = lot.get("minOrderQty", "1")
            instrument_filters[symbol] = (step, min_q)
            return instrument_filters[symbol]
    except Exception as e:
        logging.error(f"Błąd lot filter dla {symbol}: {e}")
    return "1", "1"


def format_qty_with_step(raw_qty, qty_step_str, min_qty_str):
    try:
        qty_dec = Decimal(str(raw_qty))
        step_dec = Decimal(str(qty_step_str))
        min_dec = Decimal(str(min_qty_str))
        floored = (qty_dec // step_dec) * step_dec if step_dec > 0 else qty_dec
        if floored < min_dec:
            return None
        norm = step_dec.normalize()
        exp = norm.as_tuple().exponent
        return f"{floored:.{abs(exp)}f}" if exp < 0 else f"{int(floored)}"
    except Exception:
        return None


def load_json_file(path, default):
    if os.path.exists(path):
        try:
            with open(path, "r") as f:
                return json.load(f)
        except Exception:
            pass
    return default


def save_json_file(path, lock, data):
    with lock:
        try:
            with open(path, "w") as f:
                json.dump(data, f, indent=4)
        except Exception as e:
            logging.error(f"Błąd zapisu {path}: {e}")


portfolio_state = load_json_file(PORTFOLIO_STATE_FILE, {"peak_total_equity": 0.0})
active_positions = load_json_file(POSITIONS_FILE, {})
trade_history = load_json_file(
    TRADE_HISTORY_FILE,
    {"total_realized_usd": 0.0, "total_trades": 0, "wins": 0, "losses": 0, "trades_log": [], "daily": {}},
)


def record_closed_trade(symbol, strat, buy_price, sell_price, qty, reason, set_cooldown=True):
    global trade_history, last_exit_timestamp
    if set_cooldown:
        last_exit_timestamp = time.time()
    with lock_history:
        raw_pnl_usd = (sell_price - buy_price) * qty
        fee_est = (buy_price * qty + sell_price * qty) * 0.001
        pnl_usd = round(raw_pnl_usd - fee_est, 2)
        pnl_pct = (pnl_usd / (buy_price * qty)) if (buy_price * qty) > 0 else 0.0
        today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

        trade_history["total_realized_usd"] = round(trade_history.get("total_realized_usd", 0.0) + pnl_usd, 2)
        trade_history["total_trades"] = trade_history.get("total_trades", 0) + 1
        daily = trade_history.setdefault("daily", {})
        day_entry = daily.setdefault(today_str, {"realized_usd": 0.0, "trades": 0})
        day_entry["realized_usd"] = round(day_entry.get("realized_usd", 0.0) + pnl_usd, 2)
        day_entry["trades"] = day_entry.get("trades", 0) + 1

        if pnl_usd >= 0:
            trade_history["wins"] = trade_history.get("wins", 0) + 1
        else:
            trade_history["losses"] = trade_history.get("losses", 0) + 1

        trade_history.setdefault("trades_log", []).append({
            "timestamp": time.time(),
            "symbol": symbol,
            "strategy": strat,
            "net_pnl": pnl_usd,
            "reason": reason,
        })
        if len(trade_history["trades_log"]) > 250:
            trade_history["trades_log"] = trade_history["trades_log"][-250:]

        save_json_file(TRADE_HISTORY_FILE, lock_history, trade_history)
        sign = "+" if pnl_usd >= 0 else ""
        logging.info(f"📊 [BILANS] {symbol} | {sign}{pnl_usd:.2f} USD ({sign}{pnl_pct*100:.2f}%) | {reason}")


def get_pepe_ticker():
    try:
        res = session.get_tickers(category=CATEGORY, symbol=TARGET_SYMBOL)
        if res.get("retCode") == 0 and res.get("result", {}).get("list"):
            return res["result"]["list"][0]
    except Exception as e:
        logging.warning(f"Błąd tickera {TARGET_SYMBOL}: {e}")
    return None


def get_wallet_snapshot():
    try:
        res = session.get_wallet_balance(accountType="UNIFIED")
        if res.get("retCode") == 0 and res.get("result", {}).get("list"):
            ad = res["result"]["list"][0]
            total_eq = safe_float(ad.get("totalEquity"))
            free_usdc = 0.0
            free_pepe = 0.0
            for c in ad.get("coin", []):
                coin = c.get("coin")
                if coin == QUOTE_COIN:
                    avail = c.get("availableToWithdraw")
                    free_usdc = safe_float(avail) if avail not in (None, "") else safe_float(c.get("equity"))
                elif coin == TARGET_BASE_COIN:
                    free_pepe = max(safe_float(c.get("walletBalance")), safe_float(c.get("availableToWithdraw")))
            return {
                "total_equity": total_eq,
                "free_usdc": free_usdc,
                "usable_usdc": round(free_usdc * CAPITAL_ALLOCATION_PCT, 2),
                "free_pepe": free_pepe,
            }
    except Exception as e:
        logging.warning(f"Błąd odczytu salda: {e}")
    return {"total_equity": 0.0, "free_usdc": 0.0, "usable_usdc": 0.0, "free_pepe": 0.0}


def log_5m_status(force=False):
    global last_status_log_ts
    now = time.time()
    if not force and (now - last_status_log_ts) < STATUS_LOG_INTERVAL_SEC:
        return
    last_status_log_ts = now

    ticker = get_pepe_ticker()
    curr_p = safe_float(ticker.get("lastPrice"), 0.0) if ticker else 0.0
    snap = get_wallet_snapshot()

    with lock_pos:
        pos = active_positions.get(TARGET_SYMBOL)

    if pos and curr_p > 0:
        bp = safe_float(pos.get("buy_price"), curr_p)
        gain_pct = ((curr_p - bp) / bp * 100.0) if bp > 0 else 0.0
        pos_info = f"POZYCJA ({gain_pct:+.2f}%)"
    else:
        pos_info = "SZUKA_DOŁKA"

    logging.info(
        f"⏱️ [5M] {TARGET_SYMBOL}: {curr_p:.8f} | {pos_info} | "
        f"Wolne {QUOTE_COIN}: {snap['free_usdc']:.2f} (do wejścia ~{snap['usable_usdc']:.2f}) | "
        f"{TARGET_BASE_COIN}: {snap['free_pepe']:.0f} | Equity: {snap['total_equity']:.2f} USD"
    )


def get_balances():
    snap = get_wallet_snapshot()
    return snap["total_equity"], snap["free_usdc"]


def get_pepe_available_balance():
    return get_wallet_snapshot()["free_pepe"]


def calculate_rsi(series, period=14):
    delta = series.diff()
    gain = delta.where(delta > 0, 0.0).rolling(window=period).mean()
    loss = (-delta.where(delta < 0, 0.0)).rolling(window=period).mean()
    rs = gain / loss.replace(0.0, 1e-12)
    return 100.0 - (100.0 / (1.0 + rs))


def get_market_data(symbol, interval=INTERVAL, limit=220):
    try:
        res = session.get_kline(category=CATEGORY, symbol=symbol, interval=interval, limit=limit)
        candles = res.get("result", {}).get("list", [])
        if not candles:
            return None
        df = pd.DataFrame(candles, columns=["startTime", "open", "high", "low", "close", "volume", "turnover"])
        df = df.iloc[::-1].reset_index(drop=True)
        for col in ["open", "high", "low", "close", "volume"]:
            df[col] = df[col].astype(float)

        df["ema9"] = df["close"].ewm(span=9, adjust=False).mean()
        df["ema21"] = df["close"].ewm(span=21, adjust=False).mean()
        df["ema26"] = df["close"].ewm(span=26, adjust=False).mean()
        df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()
        df["ema89"] = df["close"].ewm(span=89, adjust=False).mean()
        df["ema200"] = df["close"].ewm(span=200, adjust=False).mean()

        df["rsi"] = calculate_rsi(df["close"], period=14)
        df["bb_mid"] = df["close"].rolling(20).mean()
        df["bb_std"] = df["close"].rolling(20).std()
        df["bb_lower"] = df["bb_mid"] - 2.0 * df["bb_std"]
        df["bb_upper"] = df["bb_mid"] + 2.0 * df["bb_std"]
        return df
    except Exception:
        return None


def force_exit_pepe_to_usdc(qty_to_sell=None, reason="Exit"):
    try:
        session.cancel_all_orders(category=CATEGORY, symbol=TARGET_SYMBOL)
    except Exception:
        pass
    time.sleep(0.15)

    bal = get_pepe_available_balance()
    ticker = get_pepe_ticker()
    curr_p = safe_float(ticker.get("lastPrice"), 0.0) if ticker else 0.0
    target_qty = min(bal, qty_to_sell) if qty_to_sell else bal
    if (target_qty * curr_p) < MIN_EXCHANGE_NOTIONAL:
        return True

    step, minq = get_symbol_lot_filter(TARGET_SYMBOL)
    sell_qty = format_qty_with_step(target_qty, step, minq)
    if sell_qty:
        res = session.place_order(category=CATEGORY, symbol=TARGET_SYMBOL, side="Sell", orderType="Market", qty=sell_qty)
        if res.get("retCode") == 0:
            logging.info(f"✅ [SPRZEDAŻ] {sell_qty} {TARGET_BASE_COIN} po ~{curr_p:.8f} | {reason}")
            return True

    fallback_qty = format_qty_with_step(target_qty * 0.995, step, minq)
    if fallback_qty:
        res2 = session.place_order(category=CATEGORY, symbol=TARGET_SYMBOL, side="Sell", orderType="Market", qty=fallback_qty)
        if res2.get("retCode") == 0:
            logging.info(f"✅ [SPRZEDAŻ FALLBACK] {fallback_qty} {TARGET_BASE_COIN} po ~{curr_p:.8f} | {reason}")
            return True

    logging.error(f"❌ [BŁĄD SPRZEDAŻY] Nie udało się sprzedać {TARGET_SYMBOL}")
    return False


def get_today_realized_and_unrealized(curr_p):
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    with lock_history:
        realized = trade_history.get("daily", {}).get(today_str, {}).get("realized_usd", 0.0)
    unrealized = 0.0
    if curr_p > 0:
        with lock_pos:
            pos = active_positions.get(TARGET_SYMBOL)
            if pos:
                unrealized = (curr_p - pos["buy_price"]) * safe_float(pos.get("qty", 0.0))
    return realized, unrealized, realized + unrealized


def is_downtrend(df):
    c = df.iloc[-2]
    p = df.iloc[-6]
    bearish_stack = (c["ema9"] < c["ema21"]) and (c["ema21"] < c["ema50"])
    ema50_falling = c["ema50"] < p["ema50"]
    ema89_falling = c["ema89"] < p["ema89"]
    return bearish_stack and (ema50_falling or ema89_falling)


def had_recent_big_surge(df):
    window = df.iloc[-(SURGE_LOOKBACK_CANDLES + 1):-1]
    if len(window) < 10:
        return False, 0.0
    win_low = window["low"].min()
    win_high = window["high"].max()
    if win_low <= 0:
        return False, 0.0
    surge_pct = (win_high - win_low) / win_low
    return surge_pct >= SURGE_THRESHOLD_PCT, surge_pct


def has_bullish_ema_cross(df):
    c_now = df.iloc[-1]
    c_prev = df.iloc[-2]
    c_prev2 = df.iloc[-3]

    cross_9_21 = (
        (c_prev["ema9"] <= c_prev["ema21"] and c_now["ema9"] > c_now["ema21"])
        or (c_prev2["ema9"] <= c_prev2["ema21"] and c_prev["ema9"] > c_prev["ema21"])
    )
    cross_9_26 = (
        (c_prev["ema9"] <= c_prev["ema26"] and c_now["ema9"] > c_now["ema26"])
        or (c_prev2["ema9"] <= c_prev2["ema26"] and c_prev["ema9"] > c_prev["ema26"])
    )
    return cross_9_21 or cross_9_26


def has_bearish_ema_cross(df):
    c_now = df.iloc[-1]
    c_prev = df.iloc[-2]
    cross_down_21 = (c_prev["ema9"] >= c_prev["ema21"]) and (c_now["ema9"] < c_now["ema21"])
    cross_down_26 = (c_prev["ema9"] >= c_prev["ema26"]) and (c_now["ema9"] < c_now["ema26"])
    return cross_down_21 or cross_down_26


def near_ema_support(recent):
    near_ema89 = ((recent["low"] <= recent["ema89"] * 1.004) & (recent["low"] >= recent["ema89"] * 0.992)).any()
    near_ema200 = ((recent["low"] <= recent["ema200"] * 1.004) & (recent["low"] >= recent["ema200"] * 0.992)).any()
    near_bb_or_rsi = (recent["low"] <= recent["bb_lower"] * 1.002).any() or (recent["rsi"].min() <= 38.0)
    return near_bb_or_rsi or near_ema89 or near_ema200


def try_enter_bottom():
    global active_positions, insufficient_balance_until
    now_ts = time.time()

    if now_ts < insufficient_balance_until:
        return

    with lock_pos:
        if TARGET_SYMBOL in active_positions:
            return

    if (now_ts - last_exit_timestamp) < COOLDOWN_AFTER_EXIT_SEC:
        return

    ticker = get_pepe_ticker()
    if not ticker:
        return

    curr_p = safe_float(ticker.get("lastPrice"), 0.0)
    _, _, day_pnl = get_today_realized_and_unrealized(curr_p)
    if day_pnl <= -MAX_DAILY_LOSS_USD:
        return

    if safe_float(ticker.get("turnover24h"), 0.0) < MIN_24H_TURNOVER_USD:
        return

    bid = safe_float(ticker.get("bid1Price"))
    ask = safe_float(ticker.get("ask1Price"))
    if bid <= 0 or ask <= 0 or ((ask - bid) / bid) > USDC_MAX_SPREAD_PCT:
        return

    df = get_market_data(TARGET_SYMBOL, interval=INTERVAL, limit=220)
    if df is None or len(df) < 205:
        return

    c_now = df.iloc[-1]
    c_prev = df.iloc[-2]
    price = c_now["close"]

    if price >= c_now["bb_mid"] * 0.998 or c_now["rsi"] >= MAX_ENTRY_RSI:
        return
    if c_now["close"] >= c_now["open"] * 1.006:
        return

    big_surge, _ = had_recent_big_surge(df)
    recent = df.iloc[-4:]
    trough = recent["low"].min()
    touched_bottom = near_ema_support(recent)
    rebound_pct = (price - trough) / trough if trough > 0 else 0.0

    min_rebound = POST_SURGE_REBOUND_MIN if big_surge else BASE_REBOUND_MIN
    prev_green = c_prev["close"] > c_prev["open"]
    above_ema9_green = (price > c_now["ema9"]) and (c_now["close"] > c_now["open"])
    bull_cross = has_bullish_ema_cross(df)

    reversal_ok = (min_rebound <= rebound_pct <= MAX_REBOUND_FOR_ENTRY) and (prev_green or above_ema9_green or bull_cross)

    if not (touched_bottom and reversal_ok):
        return

    if big_surge:
        prior_swing_high = df["high"].iloc[-16:-2].max()
        pullback_from_high = (prior_swing_high - trough) / prior_swing_high if prior_swing_high > 0 else 0.0
        if pullback_from_high < POST_SURGE_DIP_PCT:
            return
        tag = "EMA_CROSS_POST_SURGE" if bull_cross else "STRICT_POST_SURGE_ENTRY"
    elif is_downtrend(df):
        prev_trough = df["low"].iloc[-12:-4].min()
        higher_low_or_reclaim = (trough >= prev_trough * 1.000) or above_ema9_green or bull_cross
        if not higher_low_or_reclaim:
            return
        tag = "EMA_CROSS_DOWNTREND" if bull_cross else "STRICT_DOWNTREND_EMA_ENTRY"
    else:
        tag = "EMA_CROSS_BOTTOM" if bull_cross else "STRICT_EMA_BOTTOM_ENTRY"

    _, free_usdc = get_balances()
    alloc = round(free_usdc * CAPITAL_ALLOCATION_PCT, 2)
    if alloc < MIN_EXCHANGE_NOTIONAL:
        return

    sl_from_trough = trough * 0.996
    sl_cap = price * (1.0 - HARD_STOP_PCT)
    initial_sl = max(sl_from_trough, sl_cap)

    try:
        res = session.place_order(
            category=CATEGORY,
            symbol=TARGET_SYMBOL,
            side="Buy",
            orderType="Market",
            qty=f"{alloc:.2f}",
        )
    except Exception as e:
        if "170131" in str(e):
            insufficient_balance_until = time.time() + INSUFFICIENT_BALANCE_COOLDOWN_SEC
            logging.warning(
                f"⚠️ [BRAK ŚRODKÓW 170131] Próba kupna za {alloc:.2f} {QUOTE_COIN} — pauza {INSUFFICIENT_BALANCE_COOLDOWN_SEC}s."
            )
            return
        raise

    if res.get("retCode") == 0:
        time.sleep(0.5)
        bal = get_pepe_available_balance()
        step, minq = get_symbol_lot_filter(TARGET_SYMBOL)
        q_str = format_qty_with_step(bal if bal > 0 else (alloc / price), step, minq)
        if q_str:
            with lock_pos:
                active_positions[TARGET_SYMBOL] = {
                    "strategy": tag,
                    "buy_price": price,
                    "peak_price": price,
                    "qty": q_str,
                    "sl": initial_sl,
                    "be_set": False,
                    "post_surge": big_surge,
                    "entry_time": time.time(),
                }
                save_json_file(POSITIONS_FILE, lock_pos, active_positions)
            logging.info(f"🎯 [KUPNO 100%: {tag}] {alloc:.2f} {QUOTE_COIN} po {price:.8f} | SL: {initial_sl:.8f}")


def monitoring_worker():
    global active_positions, portfolio_state
    last_df_ts = 0.0
    cached_top_resistance = False
    cached_bear_cross_exit = False

    while True:
        try:
            with lock_pos:
                pos = active_positions.get(TARGET_SYMBOL)

            ticker = get_pepe_ticker()
            curr_p = safe_float(ticker.get("lastPrice"), 0.0) if ticker else 0.0
            total_eq, _ = get_balances()

            if total_eq > 0:
                peak_eq = safe_float(portfolio_state.get("peak_total_equity"), 0.0)
                if total_eq > peak_eq:
                    peak_eq = total_eq
                    portfolio_state["peak_total_equity"] = peak_eq
                    save_json_file(PORTFOLIO_STATE_FILE, lock_state, portfolio_state)

                if pos and peak_eq > 0 and total_eq <= (peak_eq - EQUITY_DROP_LIMIT_USD):
                    qty_f = get_pepe_available_balance()
                    if force_exit_pepe_to_usdc(None, "Master Equity Drop (-10 USD)"):
                        record_closed_trade(TARGET_SYMBOL, pos.get("strategy"), pos["buy_price"], curr_p, qty_f, "Master Equity Drop", True)
                        with lock_pos:
                            active_positions.pop(TARGET_SYMBOL, None)
                            save_json_file(POSITIONS_FILE, lock_pos, active_positions)
                    portfolio_state["peak_total_equity"] = total_eq
                    save_json_file(PORTFOLIO_STATE_FILE, lock_state, portfolio_state)
                    time.sleep(2.0)
                    continue

            _, _, day_pnl = get_today_realized_and_unrealized(curr_p)
            if pos and day_pnl <= -MAX_DAILY_LOSS_USD:
                qty_f = get_pepe_available_balance()
                if force_exit_pepe_to_usdc(None, "Daily Loss Limit (-20 USD)"):
                    record_closed_trade(TARGET_SYMBOL, pos.get("strategy"), pos["buy_price"], curr_p, qty_f, "Daily Loss Limit", True)
                    with lock_pos:
                        active_positions.pop(TARGET_SYMBOL, None)
                        save_json_file(POSITIONS_FILE, lock_pos, active_positions)
                time.sleep(2.0)
                continue

            if not pos or curr_p <= 0:
                time.sleep(2.0)
                continue

            bp = safe_float(pos["buy_price"])
            qty_f = safe_float(pos.get("qty"), 0.0)
            gain_pct = (curr_p - bp) / bp if bp > 0 else 0.0
            post_surge = bool(pos.get("post_surge", False))

            peak_p = max(safe_float(pos.get("peak_price"), bp), curr_p)
            pos["peak_price"] = peak_p

            current_sl = safe_float(pos.get("sl"), bp * (1.0 - HARD_STOP_PCT))

            if gain_pct >= BE_TRIGGER_GAIN_PCT and not pos.get("be_set", False):
                current_sl = max(current_sl, bp * 1.0035)
                pos["be_set"] = True
                logging.info(f"🛡️ [BREAK-EVEN] SL podniesiony na {current_sl:.8f} (+0.35%) | 100% pozycji nadal w grze.")

            if gain_pct >= 0.040:
                current_sl = max(current_sl, peak_p * (1.0 - 0.0055))
            elif gain_pct >= 0.025:
                current_sl = max(current_sl, peak_p * (1.0 - 0.0090))

            pos["sl"] = current_sl

            if (time.time() - last_df_ts) >= 5.0:
                last_df_ts = time.time()
                df = get_market_data(TARGET_SYMBOL, interval=INTERVAL, limit=220)
                if df is not None and len(df) >= 205:
                    c = df.iloc[-1]
                    hit_bb_top = curr_p >= c["bb_upper"] * 0.998
                    hit_ema_top = (
                        (curr_p >= c["ema50"] * 0.997)
                        or (curr_p >= c["ema89"] * 0.997)
                        or (curr_p >= c["ema200"] * 0.997)
                    )
                    rsi_limit = 61.0 if post_surge else 63.0
                    overbought_top = c["rsi"] >= rsi_limit
                    cached_top_resistance = (
                        (gain_pct >= TOP_RESISTANCE_GAIN_PCT)
                        and (hit_bb_top or (hit_ema_top and overbought_top))
                    )
                    cached_bear_cross_exit = (
                        (gain_pct >= BEARISH_CROSS_MIN_GAIN)
                        and has_bearish_ema_cross(df)
                        and (curr_p < c["ema21"] or curr_p < c["ema26"])
                    )
                else:
                    cached_top_resistance = False
                    cached_bear_cross_exit = False

            exit_reason = ""
            if cached_top_resistance:
                exit_reason = f"TOP_EXIT 100% (Górka/EMA/BB/RSI | Zysk: {gain_pct*100:+.2f}%)"
            elif cached_bear_cross_exit:
                exit_reason = f"BEAR_CROSS_EXIT 100% (Przecięcie EMA w dół | Zysk: {gain_pct*100:+.2f}%)"
            elif curr_p <= current_sl:
                exit_reason = f"SL_OR_TRAIL_EXIT 100% (Wynik: {gain_pct*100:+.2f}%)"

            if exit_reason:
                if force_exit_pepe_to_usdc(None, exit_reason):
                    record_closed_trade(TARGET_SYMBOL, pos.get("strategy"), bp, curr_p, qty_f, exit_reason, set_cooldown=True)
                    with lock_pos:
                        active_positions.pop(TARGET_SYMBOL, None)
                        save_json_file(POSITIONS_FILE, lock_pos, active_positions)

        except Exception as e:
            logging.error(f"Błąd monitoringu: {e}")
        time.sleep(1.0)


def bot_loop():
    log_5m_status(force=True)
    threading.Thread(target=monitoring_worker, daemon=True).start()
    while True:
        try:
            log_5m_status(force=False)
            try_enter_bottom()
        except Exception as e:
            logging.error(f"Błąd głównej pętli: {e}")
        time.sleep(5)


def self_ping_loop():
    while True:
        time.sleep(300)
        try:
            requests.get(APP_URL, timeout=10)
        except Exception:
            pass


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith("/balance"):
            snap = get_wallet_snapshot()
            with lock_pos:
                has_pos = TARGET_SYMBOL in active_positions
            body = (
                f"Free {QUOTE_COIN}: {snap['free_usdc']:.2f}\n"
                f"Usable {QUOTE_COIN} ({int(CAPITAL_ALLOCATION_PCT*100)}%): {snap['usable_usdc']:.2f}\n"
                f"Free {TARGET_BASE_COIN}: {snap['free_pepe']:.0f}\n"
                f"Total Equity (USD): {snap['total_equity']:.2f}\n"
                f"Active Position ({TARGET_SYMBOL}): {'YES' if has_pos else 'NO'}\n"
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(body)
            return

        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"Bybit Spot Bot Active - PEPE/USDC EMA & Crossovers Runner")

    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()

    def log_message(self, format, *args):
        return


def run_health_server():
    port = int(os.environ.get("PORT", 10000))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    server.serve_forever()


if __name__ == "__main__":
    threading.Thread(target=run_health_server, daemon=True).start()
    threading.Thread(target=bot_loop, daemon=True).start()
    threading.Thread(target=self_ping_loop, daemon=True).start()
    while True:
        time.sleep(60)
