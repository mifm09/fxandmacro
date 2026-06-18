import streamlit as st
import duckdb
import pandas as pd
import plotly.express as px
from config import DATABASE_URL
import os

# Konfigurasi Halaman Dasar
st.set_page_config(page_title="FX & Macro Dashboard", layout="wide", page_icon="📈")

st.title("📈 FX & Macroeconomic Data Foundation")
st.markdown("Visualisasi interaktif untuk data makroekonomi dan sinyal prediksi tren FX.")

with st.expander("📚 Klik di sini untuk membaca Kamus Data (Penjelasan Kolom)"):
    st.markdown("""
    **Metrik Makroekonomi:**
    - **`price_close`**: Harga penutupan pasangan mata uang pada hari tersebut.
    - **`volatility_20d`**: Gejolak harga dalam 20 hari terakhir. Angka tinggi = harga sangat tidak stabil.
    - **`IRD` (Interest Rate Differential)**: Selisih suku bunga bank sentral (*Base Rate* dikurangi *Quote Rate*). Jika positif, mata uang cenderung menguat.
    - **`carry_to_risk`**: Rasio IRD dibagi Gejolak Harga. Semakin tinggi, semakin disukai investor untuk strategi *Carry Trade*.
    - **`US_BOND_YIELD_10Y`**: Imbal Hasil Obligasi Pemerintah AS 10-Tahun. Berfungsi sebagai barometer inflasi jangka panjang.
    - **`US_UNEMPLOYMENT`**: Tingkat Pengangguran Amerika Serikat. Mempengaruhi kebijakan pemotongan suku bunga The Fed.
    - **`US_PMI`**: ISM Manufacturing PMI (Indeks Aktivitas Manufaktur AS). Diambil langsung dari FRED.
    
    **Sinyal AI (Machine Learning):**
    - **`ml_trend_signal`**: Prediksi arah harga BESOK. Angka **1** = Harga Diprediksi NAIK (*Bullish*), Angka **0 / -1** = Harga Diprediksi TURUN (*Bearish*).
    """)

# Load data dengan cache agar web cepat
@st.cache_data(ttl=60) # Refresh setiap 1 menit jika ada data baru
def load_data():
    db_path = DATABASE_URL.replace("duckdb:///", "")
    if not os.path.exists(db_path):
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame()
        
    # Mode read_only=True agar tidak bentrok dengan Dagster jika berjalan bersamaan
    conn = duckdb.connect(db_path, read_only=True)
    
    # Tables Lanjutan
    try: df_analytics = conn.execute("SELECT * FROM srv_advanced_analytics ORDER BY date DESC").fetchdf()
    except Exception: df_analytics = pd.DataFrame()
        
    try: df_ml = conn.execute("SELECT * FROM srv_ml_signals ORDER BY date DESC").fetchdf()
    except Exception: df_ml = pd.DataFrame()
    
    # Tables Mentah
    try: df_raw_fx = conn.execute("SELECT * FROM fact_fx_prices ORDER BY date DESC").fetchdf()
    except Exception: df_raw_fx = pd.DataFrame()
        
    try: df_raw_macro = conn.execute("SELECT * FROM fact_macro_metrics ORDER BY date DESC").fetchdf()
    except Exception: df_raw_macro = pd.DataFrame()
        
    try: df_raw_comm = conn.execute("SELECT * FROM fact_commodity_prices ORDER BY date DESC").fetchdf()
    except Exception: df_raw_comm = pd.DataFrame()
        
    try: df_raw_events = conn.execute("SELECT * FROM fact_economic_events ORDER BY datetime DESC").fetchdf()
    except Exception: df_raw_events = pd.DataFrame()
        
    conn.close()
    
    # Format tanggal
    if not df_analytics.empty: df_analytics['date'] = pd.to_datetime(df_analytics['date'])
    if not df_ml.empty: df_ml['date'] = pd.to_datetime(df_ml['date'])
        
    return df_analytics, df_ml, df_raw_fx, df_raw_macro, df_raw_comm, df_raw_events

df_analytics, df_ml, df_raw_fx, df_raw_macro, df_raw_comm, df_raw_events = load_data()

if df_analytics.empty and df_ml.empty and df_raw_fx.empty:
    st.warning("Data belum tersedia di dalam DuckDB. Harap jalankan 'Materialize All' di Pipeline Dagster terlebih dahulu.")
    st.stop()

# --- TAB UTAMA ---
main_tab1, main_tab2 = st.tabs(["🔍 Analisis Utama & Prediksi", "🗄️ Silsilah & Data Mentah"])

with main_tab1:
    # --- SIDEBAR: FILTER ---
    st.sidebar.header("Filter Data (Tab Analisis)")
    if not df_analytics.empty:
        pairs = df_analytics['base_currency'] + "/" + df_analytics['quote_currency']
        selected_pair = st.sidebar.selectbox("Pilih Pasangan Mata Uang:", pairs.unique())
    
        base_cc = selected_pair.split("/")[0]
        quote_cc = selected_pair.split("/")[1]
    
        df_pair_analytics = df_analytics[(df_analytics['base_currency'] == base_cc) & (df_analytics['quote_currency'] == quote_cc)]
        df_pair_analytics = df_pair_analytics.sort_values("date")
    
        if not df_ml.empty:
            df_pair_ml = df_ml[(df_ml['base_currency'] == base_cc) & (df_ml['quote_currency'] == quote_cc)]
            df_pair_ml = df_pair_ml.sort_values("date")
        else:
            df_pair_ml = pd.DataFrame()
    
        # --- KARTU METRIK ATAS ---
        col1, col2, col3 = st.columns(3)
        with col1:
            latest_close = df_pair_analytics['price_close'].iloc[-1]
            st.metric(f"Harga Penutupan Terkini", f"{latest_close:.4f}")
            
        with col2:
            latest_ird = df_pair_analytics['IRD'].iloc[-1]
            st.metric("Interest Rate Differential (IRD)", f"{latest_ird:.2f}%")
            
        with col3:
            if not df_pair_ml.empty:
                signal = df_pair_ml['ml_trend_signal'].iloc[-1]
                signal_text = "🟢 BULLISH (Naik)" if signal == 1 else "🔴 BEARISH (Turun)"
                st.metric("Sinyal Prediksi AI (Besok)", signal_text)
            else:
                st.metric("Sinyal Prediksi AI", "Belum Tersedia")
    
        st.divider()
    
        # --- GRAFIK INTERAKTIF ---
        st.subheader(f"Tren Harga & Makroekonomi ({selected_pair})")
        chart_tab1, chart_tab2 = st.tabs(["📈 Grafik Harga", "📊 Carry-to-Risk Ratio"])
    
        with chart_tab1:
            fig1 = px.line(df_pair_analytics, x='date', y='price_close', title=f"Pergerakan Harga Historis {selected_pair}")
            st.plotly_chart(fig1, use_container_width=True)
    
        with chart_tab2:
            fig2 = px.line(df_pair_analytics, x='date', y='carry_to_risk', title="Rasio Carry-to-Risk (IRD dibagi Volatilitas)")
            st.plotly_chart(fig2, use_container_width=True)
    
        st.divider()
    
        # --- TABEL DATA ---
        st.subheader("Tabel Data Lanjutan (Serving Layer)")
        with st.expander("Lihat Detail Tabel Advanced Analytics (Sistem)"):
            st.dataframe(df_pair_analytics.sort_values("date", ascending=False))
    
        if not df_pair_ml.empty:
            with st.expander("Lihat Detail Tabel ML Signals (Prediksi)"):
                st.dataframe(df_pair_ml.sort_values("date", ascending=False))

with main_tab2:
    st.header("🗺️ Silsilah Data (Data Lineage)")
    st.info("""
    **Alur Perjalanan Data Anda (Data Lineage):**
    
    1️⃣ **Ingestion Job (Penarikan Data)**: Menyedot data mentah langsung dari internet (API FRED & Alpha Vantage).
       - Menghasilkan 4 Tabel Mentah (*Raw Tables*).
       
    2️⃣ **Transformation Job (Pemrosesan)**: Menggabungkan ke-4 tabel tersebut, meratakan tanggal yang kosong, dan menghitung indikator makro (*IRD, Carry-to-Risk*).
       - Menghasilkan tabel `srv_advanced_analytics`.
       
    3️⃣ **Machine Learning Job (Prediksi)**: Mempelajari pola dari tabel Analytics menggunakan algoritma *Random Forest* untuk menebak arah harga masa depan.
       - Menghasilkan tabel `srv_ml_signals`.
    """)
    
    st.divider()
    st.header("🗄️ Eksplorasi Data Mentah (Raw Data Explorer)")
    st.markdown("Di sini Anda bisa melihat bentuk asli dari data-data yang ditarik sebelum dicampur dan diproses oleh sistem.")
    
    raw_option = st.selectbox(
        "Pilih Tabel Mentah yang ingin diinspeksi:",
        ("fact_fx_prices (Harga Valas)", "fact_macro_metrics (Indikator Makro)", "fact_commodity_prices (Harga Komoditas)", "fact_economic_events (Berita Ekonomi)")
    )
    
    if raw_option == "fact_fx_prices (Harga Valas)":
        if not df_raw_fx.empty: st.dataframe(df_raw_fx, use_container_width=True)
        else: st.warning("Tabel ini kosong.")
    elif raw_option == "fact_macro_metrics (Indikator Makro)":
        if not df_raw_macro.empty: st.dataframe(df_raw_macro, use_container_width=True)
        else: st.warning("Tabel ini kosong.")
    elif raw_option == "fact_commodity_prices (Harga Komoditas)":
        if not df_raw_comm.empty: st.dataframe(df_raw_comm, use_container_width=True)
        else: st.warning("Tabel ini kosong.")
    elif raw_option == "fact_economic_events (Berita Ekonomi)":
        if not df_raw_events.empty: st.dataframe(df_raw_events, use_container_width=True)
        else: st.warning("Tabel ini kosong.")
