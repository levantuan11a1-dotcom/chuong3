import time
from alpaca_trade_api.rest import REST
from alpaca_config.keys import config

api = REST(key_id=config['key_id'],
           secret_key=config['secret_key'],
           base_url=config['trade_api_base_url'])

def execute_trade_signal(symbol, signal_type):
    print(f"Nhận tín hiệu {signal_type} cho mã {symbol}")
    try:
        if signal_type == 'BUY':
            # Đặt lệnh mua giả lập (Paper Trading)
            # api.submit_order(symbol=symbol, qty=1, side='buy', type='market', time_in_force='gtc')
            print(f"[TRADING] Đã thực hiện MUA 1 cổ phiếu {symbol}")
        elif signal_type == 'SELL':
            # Đặt lệnh bán giả lập
            # api.submit_order(symbol=symbol, qty=1, side='sell', type='market', time_in_force='gtc')
            print(f"[TRADING] Đã thực hiện BÁN 1 cổ phiếu {symbol}")
    except Exception as e:
        print(f"Lỗi khi đặt lệnh giao dịch: {e}")

if __name__ == '__main__':
    print("Signal Handler đang chạy và chờ tín hiệu...")
    # Vòng lặp giả lập lắng nghe tín hiệu từ Stream/Redpanda
    while True:
        # Ví dụ mô phỏng nhận được tín hiệu
        time.sleep(30)