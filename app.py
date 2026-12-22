import json
import time
from datetime import datetime, timezone
import altair as alt
import pandas as pd
import streamlit as st
from kafka import KafkaConsumer

st.set_page_config(page_title="5-Stock Real-Time Pipeline", layout="wide")
st.title("Real-Time 5-Stock Dashboard (Alpaca IEX → Redpanda → Streamlit)")

SYMBOLS = ["AAPL", "MSFT", "NVDA", "GOOGL", "AMZN"]
BOOTSTRAP = ["localhost:9092", "localhost:9093"]
TOPIC = "stock-prices"

# --- Điều khiển ---
col_c1, col_c2, col_c3, col_c4 = st.columns(4)
selected_symbol = col_c1.selectbox("Mã cổ phiếu", ["ALL"] + SYMBOLS)
window_choice = col_c2.selectbox("Window size (gom nhóm)", ["1s", "5s", "1m"], index=1)
refresh_sec = col_c3.slider("Refresh rate (nhịp vẽ lại UI - giây)", min_value=1, max_value=10, value=2)
max_rows = col_c4.number_input("Số bản ghi giữ trong đệm", min_value=100, max_value=10000, value=2000, step=100)

if "records" not in st.session_state:
    st.session_state.records = []
if "streaming" not in st.session_state:
    st.session_state.streaming = True
if "consumer" not in st.session_state:
    st.session_state.consumer = None

btn1, btn2, _ = st.columns([1, 1, 4])
if btn1.button("Pause / Resume"):
    st.session_state.streaming = not st.session_state.streaming
if btn2.button("Clear buffer"):
    st.session_state.records = []

def get_consumer():
    if st.session_state.consumer is None:
        c = KafkaConsumer(
            TOPIC,
            bootstrap_servers=BOOTSTRAP,
            auto_offset_reset="latest",
            enable_auto_commit=False,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
        c.poll(timeout_ms=1000)
        c.seek_to_end()
        st.session_state.consumer = c
    return st.session_state.consumer

# --- Đọc dữ liệu mới từ Redpanda ---
if st.session_state.streaming:
    try:
        consumer = get_consumer()
        batch = consumer.poll(timeout_ms=500, max_records=300)
        for _, msgs in batch.items():
            for msg in msgs:
                val = msg.value or {}
                sym = val.get("symbol")
                price = val.get("price")
                if sym in SYMBOLS and price is not None:
                    ts_raw = val.get("event_time") or val.get("timestamp") or val.get("time")
                    try:
                        dt = pd.to_datetime(ts_raw, utc=True) if ts_raw else datetime.now(timezone.utc)
                    except Exception:
                        dt = datetime.now(timezone.utc)
                    st.session_state.records.append({
                        "symbol": sym,
                        "price": float(price),
                        "size": int(val.get("size") or 0),
                        "source": val.get("source") or "alpaca-iex",
                        "ts": dt,
                    })
        if len(st.session_state.records) > max_rows:
            st.session_state.records = st.session_state.records[-max_rows:]
    except Exception as e:
        st.warning(f"Chưa đọc được Redpanda (kiểm tra producer_5stocks.py hoặc broker): {e}")

# --- Xử lý & hiển thị ---
if not st.session_state.records:
    st.info("Đang chờ dữ liệu mới từ topic `stock-prices`. Hãy bật `producer_5stocks.py` ở terminal khác.")
else:
    df = pd.DataFrame(st.session_state.records)
    df["ts"] = pd.to_datetime(df["ts"], utc=True)
    if selected_symbol != "ALL":
        df_view = df[df["symbol"] == selected_symbol].copy()
    else:
        df_view = df.copy()

    # KPI nhanh
    k1, k2, k3 = st.columns(3)
    k1.metric("Tổng bản ghi trong đệm", len(df))
    k2.metric("Trạng thái luồng", "RUNNING" if st.session_state.streaming else "PAUSED")
    k3.metric("Nguồn gần nhất", df.iloc[-1]["source"])

    # Biểu đồ giá theo thời gian
    st.subheader("Biểu đồ giá (Line Chart)")
    plot_df = df_view.sort_values("ts").tail(300).copy()

    if selected_symbol == "ALL":
        base = plot_df.groupby("symbol")["price"].transform("first")
        plot_df["y_val"] = (plot_df["price"] / base - 1.0) * 100.0
        chart = (
            alt.Chart(plot_df)
            .mark_line()
            .encode(
                x=alt.X("ts:T", title="Thời gian (UTC)"),
                y=alt.Y("y_val:Q", title="% thay đổi", scale=alt.Scale(zero=False)),
                color="symbol:N",
                tooltip=["ts:T", "symbol:N", "price:Q", "size:Q"],
            )
            .properties(height=320)
        )
    else:
        p_min = float(plot_df["price"].min())
        p_max = float(plot_df["price"].max())
        pad = max((p_max - p_min) * 0.2, 0.05)
        chart = (
            alt.Chart(plot_df)
            .mark_line(point=True)
            .encode(
                x=alt.X("ts:T", title="Thời gian (UTC)"),
                y=alt.Y(
                    "price:Q",
                    title=f"Giá {selected_symbol} (USD)",
                    scale=alt.Scale(domain=[p_min - pad, p_max + pad]),
                ),
                tooltip=["ts:T", "price:Q", "size:Q"],
            )
            .properties(height=320)
        )

    st.altair_chart(chart, width="stretch")

    # Tổng hợp cửa sổ (tách biệt rõ với Refresh rate)
    rule_map = {"1s": "1s", "5s": "5s", "1m": "1min"}
    rule = rule_map[window_choice]

    df_view = df_view.set_index("ts")
    agg = (
        df_view.groupby("symbol")["price"]
        .resample(rule)
        .agg(cnt="count", avg_price="mean", min_price="min", max_price="max")
        .dropna(subset=["cnt"])
        .reset_index()
        .sort_values("ts", ascending=False)
    )
    agg["cnt"] = agg["cnt"].astype(int)

    st.subheader(f"Tổng hợp cửa sổ TUMBLE giả lập: {window_choice} (Refresh UI: {refresh_sec}s)")
    st.dataframe(agg.head(50), width="stretch")

if st.session_state.streaming:
    time.sleep(refresh_sec)
    st.rerun()
