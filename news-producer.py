import json
import time
from alpaca_trade_api.rest import REST
from nltk.sentiment.vader import SentimentIntensityAnalyzer
import nltk
from alpaca_config.keys import config

# Đảm bảo đã tải từ điển VADER
nltk.download('vader_lexicon', quiet=True)
sia = SentimentIntensityAnalyzer()

# Khởi tạo kết nối Alpaca REST API
api = REST(key_id=config['key_id'],
           secret_key=config['secret_key'],
           base_url=config['trade_api_base_url'])

def fetch_and_produce_news():
    print("Đang khởi động News Producer...")
    # Ví dụ theo dõi mã cổ phiếu AAPL
    symbols = "AAPL"
    while True:
        try:
            # Lấy tin tức từ Alpaca (giả lập hoặc qua endpoint tin tức)
            # Bạn có thể điều chỉnh gọi API tùy theo version SDK hiện tại
            news_list = api.get_news(symbols, limit=5)
            for news in news_list:
                headline = news.headline
                # Phân tích cảm xúc văn bản tin tức
                sentiment_score = sia.polarity_scores(headline)['compound']
                
                payload = {
                    'symbol': symbols,
                    'headline': headline,
                    'sentiment': sentiment_score,
                    'timestamp': str(news.created_at)
                }
                print(f"Đã bắt tin tức: {payload}")
                # Ở đây sẽ gửi payload vào Redpanda topic 'market-news'
            
            time.sleep(60) # Chờ 1 phút lấy tin mới một lần
        except Exception as e:
            print(f"Lỗi khi lấy tin tức: {e}")
            time.sleep(10)

if __name__ == '__main__':
    fetch_and_produce_news()