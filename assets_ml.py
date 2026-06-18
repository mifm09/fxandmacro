import pandas as pd
import numpy as np
from dagster import asset, get_dagster_logger, Output, MetadataValue
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score
import database

def get_db_conn():
    return database.get_connection()

@asset
def ml_trend_signals(srv_advanced_analytics: pd.DataFrame):
    """
    Machine Learning Engine: Predicts FX price direction (1 for UP, 0 for DOWN)
    based on Macro features (Carry-to-Risk, IRD, and volatility).
    """
    logger = get_dagster_logger()
    
    if srv_advanced_analytics is None or srv_advanced_analytics.empty:
        logger.warning("No analytical data available for ML Engine.")
        return pd.DataFrame()
        
    df = srv_advanced_analytics.copy()
    
    # 1. Feature Engineering
    # We want to predict if the price will go up tomorrow
    # Target: 1 if next day's close > today's close, else 0
    df = df.sort_values(by=['base_currency', 'quote_currency', 'date'])
    
    # Shift(-1) brings tomorrow's price to today's row to act as our training target
    df['target'] = df.groupby(['base_currency', 'quote_currency'])['price_close'].shift(-1)
    df['target_signal'] = np.where(df['target'] > df['price_close'], 1, 0)
    
    # Drop rows where we don't have a target (e.g. the very last row in history) for training
    df_clean = df.dropna(subset=['target'])
    
    # Define features generated from the transformation pipeline
    features = ['IRD', 'volatility_ann', 'carry_to_risk', 'US_BOND_YIELD_10Y', 'US_UNEMPLOYMENT']
    
    results = []
    
    # Train a separate model for each currency pair
    for (base, quote), group in df_clean.groupby(['base_currency', 'quote_currency']):
        logger.info(f"Training ML Model for {base}/{quote}")
        
        X = group[features]
        y = group['target_signal']
        
        if len(X) < 50: # Need enough historical data to train
            logger.warning(f"Not enough data to train model for {base}/{quote}")
            continue
            
        # Time-series split: train on older data, test on the most recent 20%
        X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, shuffle=False)
        
        # Initialize a basic Random Forest
        model = RandomForestClassifier(n_estimators=50, random_state=42, max_depth=3)
        model.fit(X_train, y_train)
        
        acc = accuracy_score(y_test, model.predict(X_test))
        logger.info(f"Model accuracy for {base}/{quote}: {acc:.2f}")
        
        # Inference: Generate signals for the *entire* dataset for historical visualization
        # In a real system, you'd only predict the latest row to act on tomorrow
        X_all = group[features]
        predictions = model.predict(X_all)
        
        group['ml_trend_signal'] = predictions
        
        # Map 0 to -1 (Bearish) and 1 to 1 (Bullish) for easier analytical querying
        group['ml_trend_signal'] = group['ml_trend_signal'].map({0: -1, 1: 1})
        
        results.append(group)
        
    if not results:
        logger.warning("No models were successfully trained.")
        return pd.DataFrame()
        
    df_final = pd.concat(results)
    
    # Clean up training targets so we only store the signals
    df_final = df_final.drop(columns=['target', 'target_signal'])
    
    # Write the predictions to DuckDB
    conn = get_db_conn()
    conn.execute("CREATE OR REPLACE TABLE srv_ml_signals AS SELECT * FROM df_final")
    conn.close()
    
    logger.info(f"ML Pipeline finished. Generated AI trend signals for {len(df_final)} records.")
    return Output(
        value=df_final,
        metadata={
            "num_records": len(df_final),
            "preview": MetadataValue.md(df_final.head().to_markdown()) if not df_final.empty else "No data"
        }
    )
