import json
import time
from datetime import datetime, timezone
import requests
import yfinance as yf
from kafka import KafkaProducer
from alpaca_config.keys import config

SYMBOLS = ["AAPL", "MSFT", "NVDA", "GOOGL", "AMZN"]
BROKERS = [b.strip() for b in str(config.get("redpanda_brokers", "localhost:9092")).split(",") if b.strip()]

producer = KafkaProducer(
    bootstrap_servers=BROKERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def fetch_alpaca_last_prices(symbols):
    headers = {
        "APCA-API-KEY-ID": str(config["key_id"]).strip(),
        "APCA-API-SECRET-KEY": str(config["secret_key"]).strip(),
    }
    url = "https://data.alpaca.markets/v2/stocks/trades/latest"
    r = requests.get(url, headers=headers, params={"symbols": ",".join(symbols), "feed": "iex"}, timeout=5)
    r.raise_for_status()
    data = r.json().get("trades", {})
    out = {}
    for s in symbols:
        if s in data:
            out[s] = (float(data[s]["p"]), int(data[s].get("s", 0)), "alpaca_iex")
    return out

def fetch_yfinance_fallback(symbols):
    out = {}
    df = yf.download(tickers=symbols, period="1d", interval="1m", progress=False, threads=True)
    for s in symbols:
        try:
            close_series = df["Close"][s].dropna() if len(symbols) > 1 else df["Close"].dropna()
            if not close_series.empty:
                out[s] = (float(close_series.iloc[-1]), 1, "yfinance_1m")
        except Exception:
            pass
    return out

def run(interval_sec=1):
    print(f"Dang gui 5 ma {SYMBOLS} toi Redpanda {BROKERS} (chu ky {interval_sec}s)...")
    while True:
        try:
            quotes = fetch_alpaca_last_prices(SYMBOLS)
        except Exception as e:
            print(f"[Alpaca fallback -> yfinance] {e}")
            quotes = fetch_yfinance_fallback(SYMBOLS)

        now_iso = datetime.now(timezone.utc).isoformat()
        sent = 0
        for s in SYMBOLS:
            if s in quotes:
                price, size, source = quotes[s]
                producer.send("stock-prices", {
                    "symbol": s,
                    "price": price,
                    "size": size,
                    "source": source,
                    "event_time": now_iso,
                })
                sent += 1
        producer.flush()
        print(f"[{now_iso}] Da gui {sent}/{len(SYMBOLS)} ma.")
        time.sleep(interval_sec)

if __name__ == "__main__":
    run(interval_sec=1)
