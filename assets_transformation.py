import pandas as pd
import numpy as np
from dagster import asset, get_dagster_logger, Output, MetadataValue
import database

def get_db_conn():
    return database.get_connection()

def _map_currency_to_country(currency_code: str) -> str:
    """Maps EUR -> EZ, USD -> US, GBP -> GB, JPY -> JP"""
    if currency_code == "EUR": return "EZ"
    if currency_code == "USD": return "US"
    if currency_code == "GBP": return "GB"
    if currency_code == "JPY": return "JP"
    return currency_code[:2]

@asset
def srv_advanced_analytics(
    raw_fx_data: pd.DataFrame, 
    raw_macro_metrics: pd.DataFrame, 
    raw_commodity_data: pd.DataFrame,
    raw_economic_events: pd.DataFrame
):
    """
    Transforms raw normalized facts into the Serving/Analytical Layer.
    Performs forward-fill to align daily, monthly, and sporadic data.
    Calculates IRD and Carry-to-Risk.
    """
    logger = get_dagster_logger()
    
    if raw_fx_data is None or raw_fx_data.empty:
        logger.warning("No FX data to transform. Pipeline stopping.")
        return pd.DataFrame()
        
    # 1. Start with daily FX dates as the spine
    df_fx = raw_fx_data.copy()
    df_fx['date'] = pd.to_datetime(df_fx['date'])
    
    # 2. Process Macro Metrics (Pivot to columns)
    if not raw_macro_metrics.empty:
        df_macro = raw_macro_metrics.copy()
        df_macro['date'] = pd.to_datetime(df_macro['date'])
        
        # Create unique columns for each country_indicator pair (e.g., US_POLICY_RATE)
        df_macro['col_name'] = df_macro['country_code'] + "_" + df_macro['indicator_code']
        # Handle duplicates if any by taking the mean or last
        df_macro = df_macro.drop_duplicates(subset=['date', 'col_name'], keep='last')
        df_macro_p = df_macro.pivot(index='date', columns='col_name', values='value').reset_index()
    else:
        df_macro_p = pd.DataFrame(columns=['date'])
        
    # 3. Merge FX with Macro using merge_asof (Forward Fill logic)
    # We must sort both dataframes by date for merge_asof
    df_fx = df_fx.sort_values('date')
    df_macro_p = df_macro_p.sort_values('date')
    
    # merge_asof with direction='backward' ensures we only use data known ON or BEFORE the fx date
    df_merged = pd.merge_asof(
        df_fx, 
        df_macro_p, 
        on='date', 
        direction='backward' 
    )
    
    # 4. Calculate Advanced Metrics (IRD, Carry-to-Risk)
    def calc_ird(row):
        base_cc = _map_currency_to_country(row['base_currency'])
        quote_cc = _map_currency_to_country(row['quote_currency'])
        
        base_rate_col = f"{base_cc}_POLICY_RATE"
        quote_rate_col = f"{quote_cc}_POLICY_RATE"
        
        if base_rate_col in row and quote_rate_col in row:
            # Pandas iterrows or apply handles missing columns cleanly, but we must check na
            val1 = row.get(base_rate_col)
            val2 = row.get(quote_rate_col)
            if pd.notna(val1) and pd.notna(val2):
                return val1 - val2
        return 0.0

    df_merged['IRD'] = df_merged.apply(calc_ird, axis=1)
        
    # Volatility (Annualized) - 21 day rolling
    df_merged['returns'] = df_merged.groupby(['base_currency', 'quote_currency'])['price_close'].pct_change()
    
    # Calculate 21-day rolling standard deviation of returns, then annualize
    df_merged['volatility_ann'] = df_merged.groupby(['base_currency', 'quote_currency'])['returns'].transform(
        lambda x: x.rolling(21, min_periods=5).std() * np.sqrt(252)
    )
    
    # Carry-to-Risk = IRD / Volatility (Avoid division by zero)
    df_merged['carry_to_risk'] = np.where(
        df_merged['volatility_ann'] > 0, 
        df_merged['IRD'] / df_merged['volatility_ann'], 
        0.0
    )
    
    # Clean up NaNs before DB insert
    df_merged = df_merged.fillna(0)
    
    # Convert dates back to string for SQLite/DuckDB consistency if needed
    df_merged['date'] = df_merged['date'].dt.strftime("%Y-%m-%d")
    
    # Drop intermediate column
    if 'returns' in df_merged.columns:
        df_merged = df_merged.drop(columns=['returns'])
    
    # Write to DuckDB
    conn = get_db_conn()
    # Create table schema dynamically if it doesn't exist
    conn.execute("CREATE TABLE IF NOT EXISTS srv_advanced_analytics AS SELECT * FROM df_merged WHERE 1=0")
    
    # For DuckDB, we can use CREATE OR REPLACE to fully overwrite the view with the latest transformations
    conn.execute("CREATE OR REPLACE TABLE srv_advanced_analytics AS SELECT * FROM df_merged")
    conn.close()
    
    logger.info(f"Successfully transformed and loaded {len(df_merged)} analytics records to DuckDB.")
    return Output(
        value=df_merged,
        metadata={
            "num_records": len(df_merged),
            "preview": MetadataValue.md(df_merged.head().to_markdown()) if not df_merged.empty else "No data"
        }
    )
