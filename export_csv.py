import duckdb
import pandas as pd
import os
from config import DATABASE_URL, BASE_DIR

def export_data_to_csv():
    print("Mengekstrak data dari DuckDB...")
    
    # Connect to DuckDB
    db_path = DATABASE_URL.replace("duckdb:///", "")
    if not os.path.exists(db_path):
        print(f"File database tidak ditemukan di: {db_path}")
        return
        
    conn = duckdb.connect(db_path)
    
    # Create data directory if it doesn't exist
    data_dir = os.path.join(BASE_DIR, "data")
    os.makedirs(data_dir, exist_ok=True)
    
    # 1. Export Advanced Analytics
    try:
        df_analytics = conn.execute("SELECT * FROM srv_advanced_analytics ORDER BY date DESC").fetchdf()
        out_path = os.path.join(BASE_DIR, "data", "hasil_analisis_makro.csv")
        df_analytics.to_csv(out_path, index=False)
        print(f"✅ Berhasil mengekspor Data Analitik ke: {out_path}")
    except Exception as e:
        print(f"Error pada Data Analitik: {e}")
        
    # 2. Export ML Signals
    try:
        df_ml = conn.execute("SELECT * FROM srv_ml_signals ORDER BY date DESC").fetchdf()
        out_path_ml = os.path.join(BASE_DIR, "data", "hasil_prediksi_ml.csv")
        df_ml.to_csv(out_path_ml, index=False)
        print(f"✅ Berhasil mengekspor Prediksi ML ke: {out_path_ml}")
    except Exception as e:
        print(f"Error pada Prediksi ML: {e}")

    conn.close()

if __name__ == "__main__":
    export_data_to_csv()
