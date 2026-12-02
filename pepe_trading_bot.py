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


def force_exit_pepe_to_usdc(qty_to_sell
