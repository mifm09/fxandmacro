import duckdb
from config import DATABASE_URL

def get_connection():
    """Establish a connection to the DuckDB database."""
    # Remove the sqlalchemy prefix if present
    db_path = DATABASE_URL.replace("duckdb:///", "")
    return duckdb.connect(db_path)

def initialize_database():
    """Initialize the schema for Landing and Normalized layers in DuckDB."""
    conn = get_connection()
    
    # 1. Landing Zone (Raw Layer)
    conn.execute("""
        CREATE SEQUENCE IF NOT EXISTS raw_payloads_seq;
        CREATE TABLE IF NOT EXISTS raw_payloads (
            id INTEGER DEFAULT nextval('raw_payloads_seq'),
            source VARCHAR,
            endpoint VARCHAR,
            params_json VARCHAR,
            payload_text VARCHAR,
            ingested_at TIMESTAMP
        )
    """)

    # 2. Normalized Layer - Dimension Tables
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dim_currency (currency_code VARCHAR PRIMARY KEY, name VARCHAR);
        CREATE TABLE IF NOT EXISTS dim_country (country_code VARCHAR PRIMARY KEY, name VARCHAR);
        CREATE TABLE IF NOT EXISTS dim_indicator (indicator_code VARCHAR PRIMARY KEY, name VARCHAR, unit VARCHAR);
        CREATE TABLE IF NOT EXISTS dim_commodity (commodity_code VARCHAR PRIMARY KEY, name VARCHAR);
        CREATE TABLE IF NOT EXISTS dim_event (event_code VARCHAR PRIMARY KEY, name VARCHAR);
    """)

    # 3. Normalized Layer - Fact Tables
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fact_fx_prices (
            date DATE,
            base_currency VARCHAR,
            quote_currency VARCHAR,
            price_close DOUBLE,
            price_open DOUBLE,
            price_high DOUBLE,
            price_low DOUBLE,
            ingested_at TIMESTAMP,
            PRIMARY KEY (date, base_currency, quote_currency)
        );

        CREATE TABLE IF NOT EXISTS fact_macro_metrics (
            date DATE,
            country_code VARCHAR,
            indicator_code VARCHAR,
            value DOUBLE,
            ingested_at TIMESTAMP,
            PRIMARY KEY (date, country_code, indicator_code)
        );

        CREATE TABLE IF NOT EXISTS fact_commodity_prices (
            date DATE,
            commodity_code VARCHAR,
            price DOUBLE,
            ingested_at TIMESTAMP,
            PRIMARY KEY (date, commodity_code)
        );

        CREATE TABLE IF NOT EXISTS fact_economic_events (
            datetime TIMESTAMP,
            country_code VARCHAR,
            event_code VARCHAR,
            actual_value DOUBLE,
            forecast_value DOUBLE,
            previous_value DOUBLE,
            surprise_index DOUBLE,
            PRIMARY KEY (datetime, country_code, event_code)
        );
    """)
    
    # Note: Analytical / Serving layer tables and views will be generated 
    # dynamically via Dagster transformations later.
    
    conn.close()

if __name__ == "__main__":
    initialize_database()
    print("DuckDB database and schema initialized successfully.")
