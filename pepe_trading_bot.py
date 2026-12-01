import logging
import os
import sys
import time
from pybit.unified_trading import HTTP

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

API_KEY = os.environ.get("BYBIT_API_KEY", "TUTAJ_TWÓJ_KEY").strip()
API_SECRET = os.environ.get("BYBIT_API_SECRET", "TUTAJ_TWÓJ_SECRET").strip()

CATEGORY = "spot"
SYMBOL = "PEPEUSDC"
BASE_COIN = "PEPE"
QUOTE_COIN = "USDC"

# ==============================================================================
# PROSTE PARAMETRY PĘTLI: KUP NISKO -> SPRZEDAJ PO COFNIĘCIU ZE SZCZYTU -> POWTÓRKA
# ==============================================================================
CAPITAL_PCT = 0.99          # 99% wolnego USDC (1% bufor na zaokrąglenia)
DIP_BUY_PCT = 0.022         # Kup po spadku o min. 2.2% od punktu odniesienia
REBOUND_FROM_LOW = 0.0035   # Odbicie o +0.35% od lokalnego dołka (potwierdzenie zawrócenia)
TRAIL_SELL_PCT = 0.009      # Sprzedaj, gdy cena cofnie się o 0.9% od osiągniętego maksimum
MIN_NET_PROFIT_PCT = 0.004  # Nie sprzedawaj w pętli poniżej +0.4% (ochrona przed prowizjami ~0.2%)
HARD_STOP_PCT = 0.015       # Twardy stop -1.5% od ceny zakupu w razie dalszego zjazdu
COOLDOWN_SEC = 120          # 2 minuty przerwy między cyklami
POLL_SEC = 3                # Odpytywanie ceny co 3 sekundy

session = HTTP(
    testnet=False,
    api_key=API_KEY,
    api_secret=API_SECRET,
    recv_window=20000,
)
session.endpoint = "https://api.bybit.eu"


def get_last_price() -> float:
    res = session.get_tickers(category=CATEGORY, symbol=SYMBOL)
    if res.get("retCode") == 0 and res.get("result", {}).get("list"):
        return float(res["result"]["list"][0]["lastPrice"])
    return 0.0


def get_free_quote() -> float:
    res = session.get_wallet_balance(accountType="UNIFIED", coin=QUOTE_COIN)
    if res.get("retCode") == 0 and res.get("result", {}).get("list"):
        for c in res["result"]["list"][0].get("coin", []):
            if c.get("coin") == QUOTE_COIN:
                avail = c.get("availableToWithdraw")
                return float(avail) if avail else float(c.get("equity", 0.0))
    return 0.0


def get_base_qty() -> float:
    res = session.get_wallet_balance(accountType="UNIFIED", coin=BASE_COIN)
    if res.get("retCode") == 0 and res.get("result", {}).get("list"):
        for c in res["result"]["list"][0].get("coin", []):
            if c.get("coin") == BASE_COIN:
                return float(c.get("walletBalance", 0.0))
    return 0.0


def main():
    price = get_last_price()
    while price <= 0:
        time.sleep(POLL_SEC)
        price = get_last_price()

    state = "WAITING_TO_BUY"
    anchor_price = price     # Punkt odniesienia do spadku (początkowo start, potem cena sprzedaży)
    local_low = price        # Najniższy punkt w fazie oczekiwania na zakup
    buy_price = 0.0
    peak_price = 0.0         # Bieżące maksimum w fazie trzymania pozycji
    last_action_ts = 0.0

    logging.info(f"Start pętli na {SYMBOL} | Cena startowa: {price:.8f}")

    while True:
        try:
            price = get_last_price()
            now = time.time()
            if price <= 0 or (now - last_action_ts) < COOLDOWN_SEC:
                time.sleep(POLL_SEC)
                continue

            if state == "WAITING_TO_BUY":
                # Śledzimy spadek i pilnujemy, by punkt odniesienia nie odjeżdżał przy boczniaku
                if price < local_low:
                    local_low = price
                if price > anchor_price:
                    anchor_price = price

                dropped_enough = price <= anchor_price * (1.0 - DIP_BUY_PCT)
                bounced_from_low = price >= local_low * (1.0 + REBOUND_FROM_LOW)

                if dropped_enough and bounced_from_low:
                    usdc_to_spend = round(get_free_quote() * CAPITAL_PCT, 2)
                    if usdc_to_spend >= 5.2:
                        order = session.place_order(
                            category=CATEGORY,
                            symbol=SYMBOL,
                            side="Buy",
                            orderType="Market",
                            qty=f"{usdc_to_spend:.2f}",
                        )
                        if order.get("retCode") == 0:
                            time.sleep(0.5)
                            buy_price = price
                            peak_price = price
                            state = "HOLDING"
                            last_action_ts = time.time()
                            logging.info(f"KUPNO po {buy_price:.8f} za {usdc_to_spend:.2f} {QUOTE_COIN}")

            elif state == "HOLDING":
                if price > peak_price:
                    peak_price = price

                gain_pct = (price - buy_price) / buy_price
                drop_from_peak = (peak_price - price) / peak_price

                hit_trailing_top = (
                    (drop_from_peak >= TRAIL_SELL_PCT)
                    and (gain_pct >= MIN_NET_PROFIT_PCT)
                )
                hit_hard_stop = gain_pct <= -HARD_STOP_PCT

                if hit_trailing_top or hit_hard_stop:
                    qty = get_base_qty()
                    if qty > 0:
                        # Zaokrąglenie do pełnych sztuk dla PEPE; przy innych monetach lepiej pobrać qtyStep z instruments-info
                        sell_qty = str(int(qty))
                        if int(sell_qty) > 0:
                            order = session.place_order(
                                category=CATEGORY,
                                symbol=SYMBOL,
                                side="Sell",
                                orderType="Market",
                                qty=sell_qty,
                            )
                            if order.get("retCode") == 0:
                                reason = "TRAIL_TOP" if hit_trailing_top else "HARD_STOP"
                                logging.info(
                                    f"SPRZEDAŻ ({reason}) po {price:.8f} | Max: {peak_price:.8f} | Zmiana: {gain_pct*100:+.2f}%"
                                )
                                anchor_price = price
                                local_low = price
                                state = "WAITING_TO_BUY"
                                last_action_ts = time.time()

        except Exception as e:
            logging.error(f"Błąd pętli: {e}")

        time.sleep(POLL_SEC)


if __name__ == "__main__":
    main()
