import time
from alpaca_trade_api.rest import REST, TimeFrame
from alpaca_config.keys import config

api = REST(
    key_id=config['key_id'],
    secret_key=config['secret_key'],
    base_url='https://paper-api.alpaca.markets' # Đảm bảo đúng URL Paper Trading
)

def fetch_and_produce_prices():
    print("Đang khởi động Prices Producer...")
    symbol = "AAPL"
    while True:
        try:
            # Lấy dữ liệu giá mới nhất
            barset = api.get_bars(symbol, TimeFrame.Minute, limit=1).df
            if not barset.empty:
                latest_bar = barset.iloc[-1]
                price_data = {
                    'symbol': symbol,
                    'open': float(latest_bar['open']),
                    'high': float(latest_bar['high']),
                    'low': float(latest_bar['low']),
                    'close': float(latest_bar['close']),
                    'volume': int(latest_bar['volume']),
                    'timestamp': str(latest_bar.name)
                }
                print(f"Đã cập nhật giá: {price_data}")
                # Đẩy dữ liệu vào Redpanda topic 'stock-prices'
            
            time.sleep(60)
        except Exception as e:
            print(f"Lỗi khi lấy giá cổ phiếu: {e}")
            time.sleep(10)

if __name__ == '__main__':
    fetch_and_produce_prices()