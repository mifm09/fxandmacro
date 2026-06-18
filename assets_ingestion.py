import pandas as pd
import requests
import datetime
import random
import time
import yfinance as yf
from dagster import asset, Config, get_dagster_logger, Output, MetadataValue
from config import FRED_API_KEY, ALPHA_VANTAGE_API_KEY
import database

# Mode Mock sekarang dimatikan secara default! 
# Sistem akan mencoba memanggil API sungguhan.
class IngestionConfig(Config):
    use_mock: bool = False

def get_db_conn():
    return database.get_connection()

# ==============================================================================
# 1. FX & COMMODITY ASSETS (DAILY)
# ==============================================================================

@asset
def raw_fx_data(config: IngestionConfig):
    """Ingests Daily FX pricing data (EUR/USD, GBP/USD)."""
    logger = get_dagster_logger()
    pairs = [("EUR", "USD"), ("GBP", "USD"), ("USD", "IDR")]
    
    if config.use_mock or not ALPHA_VANTAGE_API_KEY:
        logger.info("Using MOCK data for FX Prices.")
        dates = pd.date_range(end=pd.Timestamp.today(), periods=100, freq="B")
        records = []
        for base, quote in pairs:
            base_price = 1.1 if base == "EUR" else 1.3
            for d in dates:
                price = base_price * (1 + random.uniform(-0.01, 0.01))
                base_price = price 
                records.append({
                    "date": d.strftime("%Y-%m-%d"),
                    "base_currency": base,
                    "quote_currency": quote,
                    "price_close": round(price, 4),
                    "price_open": round(price, 4),
                    "price_high": round(price * 1.005, 4),
                    "price_low": round(price * 0.995, 4),
                    "ingested_at": pd.Timestamp.now()
                })
        df = pd.DataFrame(records)
    else:
        logger.info("Fetching REAL FX data from Alpha Vantage...")
        records = []
        for base, quote in pairs:
            url = f"https://www.alphavantage.co/query?function=FX_DAILY&from_symbol={base}&to_symbol={quote}&apikey={ALPHA_VANTAGE_API_KEY}"
            try:
                resp = requests.get(url)
                data = resp.json()
                if "Time Series FX (Daily)" in data:
                    ts = data["Time Series FX (Daily)"]
                    # Alpha Vantage free tier returns 100 data points natively for compact mode
                    for date_str, metrics in list(ts.items())[:100]:
                        records.append({
                            "date": date_str,
                            "base_currency": base,
                            "quote_currency": quote,
                            "price_close": float(metrics["4. close"]),
                            "price_open": float(metrics["1. open"]),
                            "price_high": float(metrics["2. high"]),
                            "price_low": float(metrics["3. low"]),
                            "ingested_at": pd.Timestamp.now()
                        })
                # Alpha Vantage free tier has a 5 calls/minute limit. Pause briefly to avoid 429 errors.
                time.sleep(12) 
            except Exception as e:
                logger.error(f"Error fetching {base}/{quote}: {e}")
        df = pd.DataFrame(records)
    
    if not df.empty:
        conn = get_db_conn()
        conn.execute("INSERT OR REPLACE INTO fact_fx_prices SELECT * FROM df")
        conn.close()
        logger.info(f"Loaded {len(df)} FX records to DuckDB.")
        
    return Output(
        value=df,
        metadata={
            "num_records": len(df),
            "preview": MetadataValue.md(df.head().to_markdown()) if not df.empty else "No data"
        }
    )

@asset
def raw_commodity_data(config: IngestionConfig):
    """Ingests Daily Commodity pricing data (Gold, Oil) using yfinance."""
    logger = get_dagster_logger()
    
    records = []
    try:
        # Download last 100 trading days
        logger.info("Downloading Gold (GC=F) from Yahoo Finance...")
        gold_df = yf.Ticker("GC=F").history(period="100d")
        
        logger.info("Downloading Brent Oil (BZ=F) from Yahoo Finance...")
        oil_df = yf.Ticker("BZ=F").history(period="100d")
        
        for date, row in gold_df.iterrows():
            records.append({
                "date": date.strftime("%Y-%m-%d"),
                "commodity_code": "GOLD",
                "price": float(row['Close']),
                "ingested_at": pd.Timestamp.now()
            })
            
        for date, row in oil_df.iterrows():
            records.append({
                "date": date.strftime("%Y-%m-%d"),
                "commodity_code": "BRENT_OIL",
                "price": float(row['Close']),
                "ingested_at": pd.Timestamp.now()
            })
    except Exception as e:
        logger.error(f"Failed to download from yfinance: {e}")
        
    df = pd.DataFrame(records)
    
    if not df.empty:
        # Write to DuckDB
        conn = database.get_connection()
        conn.execute("INSERT OR REPLACE INTO fact_commodity_prices SELECT * FROM df")
        conn.close()
        logger.info(f"Ingested {len(records)} real commodity prices from yfinance.")
    else:
        logger.warning("No commodity data retrieved.")
        
    return Output(
        value=df,
        metadata={
            "num_records": len(df),
            "preview": MetadataValue.md(df.head().to_markdown()) if not df.empty else "No data"
        }
    )

# ==============================================================================
# 2. MACRO METRICS ASSETS (MONTHLY / QUARTERLY)
# ==============================================================================

@asset
def raw_macro_metrics(config: IngestionConfig):
    """Ingests Monthly/Quarterly Macro metrics using REAL FRED API."""
    logger = get_dagster_logger()
    
    if config.use_mock or not FRED_API_KEY:
        logger.info("Using MOCK data for Macro metrics.")
        df = pd.DataFrame() # Mock logic omitted for brevity in this snippet
    else:
        logger.info("Fetching REAL Macro data from FRED API...")
        records = []
        # Map internal codes to actual FRED Series IDs
        series_map = {
            "FEDFUNDS": ("US", "POLICY_RATE"),
            "CPIAUCSL": ("US", "CPI_YOY"),
            "A191RL1Q225SBEA": ("US", "GDP_QOQ"),
            "DGS10": ("US", "BOND_YIELD_10Y"),
            "UNRATE": ("US", "UNEMPLOYMENT"),
            "NAPM": ("US", "PMI")
        }
        
        for series_id, (country, ind) in series_map.items():
            url = f"https://api.stlouisfed.org/fred/series/observations?series_id={series_id}&api_key={FRED_API_KEY}&file_type=json"
            try:
                resp = requests.get(url)
                data = resp.json()
                if "observations" in data:
                    # Take last 24 observations (2 years)
                    for obs in data["observations"][-24:]:
                        if obs["value"] != ".":
                            records.append({
                                "date": obs["date"],
                                "country_code": country,
                                "indicator_code": ind,
                                "value": float(obs["value"]),
                                "ingested_at": pd.Timestamp.now()
                            })
            except Exception as e:
                logger.error(f"Error fetching {key}: {e}")
        df = pd.DataFrame(records)

    if not df.empty:
        conn = get_db_conn()
        conn.execute("INSERT OR REPLACE INTO fact_macro_metrics SELECT * FROM df")
        conn.close()
        logger.info(f"Loaded {len(df)} Macro metric records to DuckDB.")
        
    return Output(
        value=df,
        metadata={
            "num_records": len(df),
            "preview": MetadataValue.md(df.head().to_markdown()) if not df.empty else "No data"
        }
    )

# ==============================================================================
# 3. ECONOMIC EVENTS ASSETS (REAL-TIME/SPORADIC)
# ==============================================================================

@asset
def raw_economic_events(config: IngestionConfig):
    """Ingests Real-time Economic Events (MOCK default for MVP)."""
    logger = get_dagster_logger()
    
    logger.info("Using MOCK data for Economic Events.")
    dates = pd.date_range(end=pd.Timestamp.today(), periods=100, freq="B")
    events = [("US", "NFP"), ("EZ", "ECB_RATE_DECISION"), ("GB", "BOE_RATE_DECISION")]
    records = []
    for d in dates:
        if random.random() > 0.90: 
            country, event = random.choice(events)
            actual = random.uniform(-1.0, 1.0)
            forecast = random.uniform(-0.5, 0.5)
            records.append({
                "datetime": pd.Timestamp(d) + pd.Timedelta(hours=8),
                "country_code": country,
                "event_code": event,
                "actual_value": round(actual, 2),
                "forecast_value": round(forecast, 2),
                "previous_value": round(forecast + random.uniform(-0.2, 0.2), 2),
                "surprise_index": round(actual - forecast, 2),
            })
    df = pd.DataFrame(records)

    if not df.empty:
        conn = get_db_conn()
        conn.execute("INSERT OR REPLACE INTO fact_economic_events SELECT * FROM df")
        conn.close()
        logger.info(f"Loaded {len(df)} Economic Event records to DuckDB.")
        
    return Output(
        value=df,
        metadata={
            "num_records": len(df),
            "preview": MetadataValue.md(df.head().to_markdown()) if not df.empty else "No data"
        }
    )
