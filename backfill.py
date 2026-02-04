import datetime as dt
import upstox_client
import os
import psycopg2
from psycopg2.extras import execute_values
from upstox_client.rest import ApiException
import time
from feature_pipeline import full_feature_engineering, save_to_postgres as save_features
import pandas as pd

# --- Configuration --- #
tokenFile = "accessToken.txt"
script_dir = os.path.dirname(os.path.abspath(__file__))
file_path = os.path.join(script_dir, tokenFile)

with open(file_path, "r") as file:
    access_token = file.read().strip()

# --- Database Configuration --- #
DB_CONFIG = {
    "dbname": "TradingDB",
    "user": "postgres",
    "password": "12345678",
    "host": "localhost",
    "port": 5432
}

# --- Upstox API Configuration --- #
configuration = upstox_client.Configuration()
configuration.access_token = access_token
api_instance = upstox_client.HistoryApi(upstox_client.ApiClient(configuration))

# ========================================
# Database Helper Functions
# ========================================

def get_connection():
    """Get PostgreSQL connection"""
    return psycopg2.connect(**DB_CONFIG)

def check_existing_candles(symbol):
    """Check how many candles exist in database"""
    conn = get_connection()
    cur = conn.cursor()
    
    cur.execute("""
        SELECT COUNT(*) as count,
               MIN(ts) as oldest,
               MAX(ts) as latest
        FROM bars 
        WHERE symbol = %s
    """, (symbol,))
    
    result = cur.fetchone()
    cur.close()
    conn.close()
    
    return {
        'count': result[0],
        'oldest': result[1],
        'latest': result[2]
    }

def get_last_saved_datetime(symbol):
    """Get the last datetime from database to determine backfill start point"""
    try:
        conn = get_connection()
        cur = conn.cursor()
        
        cur.execute("""
            SELECT MAX(ts) FROM bars WHERE symbol = %s
        """, (symbol,))
        
        result = cur.fetchone()[0]
        cur.close()
        conn.close()
        
        return result
    except Exception as e:
        print(f"⚠️  Error reading database: {e}")
        return None

# ========================================
# Modified Save Functions (PostgreSQL)
# ========================================

def save_historical_candles_to_db(symbol, candles):
    """
    Save historical candles to PostgreSQL bars table
    
    Args:
        symbol (str): Trading symbol (e.g., "NSE_INDEX|Nifty 50")
        candles (list): List of candle data [timestamp, open, high, low, close, volume, oi]
    """
    
    if not candles:
        print("⚠️  No candles to save")
        return 0
    
    conn = get_connection()
    cur = conn.cursor()
    
    # Prepare data for batch insert
    df = pd.DataFrame(candles, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume', 'oi'])
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    df.set_index('timestamp', inplace=True)

    # Resample to 5-minute OHLC
    df_5min = df.resample('5T').agg({
        'open': 'first',
        'high': 'max',
        'low': 'min',
        'close': 'last'
    }).dropna()

    # Prepare data for batch insert
    values = []
    for timestamp, row in df_5min.iterrows():
        values.append((
            symbol,
            timestamp,
            float(row['open']),
            float(row['high']),
            float(row['low']),
            float(row['close'])
        ))

    print(f"📊 Aggregated {len(candles)} 1-min candles → {len(values)} 5-min candles")
    
    # Batch insert with conflict handling
    # Batch insert with conflict handling - UPDATE if exists
    insert_query = """
        INSERT INTO bars (symbol, ts, open, high, low, close)
        VALUES %s
        ON CONFLICT (symbol, ts) DO UPDATE SET
            open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close
    """

    execute_values(cur, insert_query, values, page_size=1000)

    # Get actual inserted/updated count
    cur.execute("SELECT COUNT(*) FROM bars WHERE symbol = %s", (symbol,))
    total_count = cur.fetchone()[0]
    inserted_count = len(values)  # Count what we tried to insert
    conn.commit()
    cur.close()
    conn.close()
    
    print(f"💾 Saved {inserted_count} candles to database")
    
    # Print sample data
    print(f"\n📊 Sample Historical Data (first 5 candles):")
    for i, candle in enumerate(candles[:5]):
        timestamp = dt.datetime.strptime(candle[0], "%Y-%m-%dT%H:%M:%S%z")
        print(f"  {i+1}. {timestamp.strftime('%Y-%m-%d %H:%M:%S')} | O:{candle[1]} H:{candle[2]} L:{candle[3]} C:{candle[4]}")
    
    if len(candles) > 5:
        print(f"  ... and {len(candles) - 5} more candles")
    
    return inserted_count

# ========================================
# Backfill Functions (Modified)
# ========================================

def backfill_historical_data(instrument_key, from_date, to_date, interval="5minute"):
    """
    Backfill historical data for given date range
    
    Args:
        instrument_key (str): "NSE_INDEX|Nifty 50"
        from_date (str): Start date in YYYY-MM-DD format
        to_date (str): End date in YYYY-MM-DD format
        interval (str): Data interval - "1minute", "5minute", "15minute", "30minute", "1hour", "1day"
    
    Returns:
        int: Number of candles saved (0 if failed)
    """
    
    try:
        print(f"📥 Fetching historical data from {from_date} to {to_date} ({interval})...")
        
        # Call the Upstox API
        api_response = api_instance.get_historical_candle_data1(
            instrument_key=instrument_key,
            interval=interval,
            to_date=to_date,
            from_date=from_date,
            api_version="2.0"
        )
        
        if api_response.status == "success" and api_response.data and api_response.data.candles:
            candles = api_response.data.candles
            print(f"✅ Retrieved {len(candles)} candles from API")
            
            # Save to PostgreSQL instead of CSV
            inserted_count = save_historical_candles_to_db(instrument_key, candles)
            return inserted_count
        else:
            print("⚠️  No data received or API error")
            return 0
            
    except ApiException as e:
        print(f"❌ Exception when calling HistoryApi: {e}")
        return 0
    except Exception as e:
        print(f"❌ Error: {e}")
        return 0

def backfill_multiple_days(instrument_key, start_date, end_date, interval="5minute"):
    """
    Backfill data for multiple days (Upstox has daily limits)
    
    Args:
        instrument_key (str): "NSE_INDEX|Nifty 50"
        start_date (datetime): Start date
        end_date (datetime): End date
        interval (str): Data interval
    
    Returns:
        int: Total number of candles saved
    """
    
    current_date = start_date
    total_inserted = 0
    
    while current_date <= end_date:
        from_date_str = current_date.strftime("%Y-%m-%d")
        to_date_str = current_date.strftime("%Y-%m-%d")
        
        print(f"\n{'='*60}")
        print(f"📅 Backfilling for {from_date_str}")
        print(f"{'='*60}")
        
        inserted = backfill_historical_data(
            instrument_key=instrument_key,
            from_date=from_date_str,
            to_date=to_date_str,
            interval=interval
        )
        
        if inserted > 0:
            print(f"✅ Successfully backfilled {from_date_str} ({inserted} candles)")
            total_inserted += inserted
        else:
            print(f"⚠️  No new data for {from_date_str}")
        
        # Move to next day
        current_date += dt.timedelta(days=1)
        
        # Add delay to respect rate limits
        time.sleep(2)
    
    return total_inserted
def check_data_consistency(symbol, days_to_check=10):
    """
    Check if data is consistent for the last N days (no missing days)
    
    Args:
        symbol: Trading symbol
        days_to_check: Number of recent days to check for gaps
    
    Returns:
        list: List of missing dates that need backfilling
    """
    conn = get_connection()
    cur = conn.cursor()
    
    # Get all unique dates in last N days
    end_date = dt.datetime.now().date()
    start_date = end_date - dt.timedelta(days=days_to_check)
    
    cur.execute("""
        SELECT DISTINCT DATE(ts) as trade_date
        FROM bars
        WHERE symbol = %s 
        AND ts >= %s
        ORDER BY trade_date
    """, (symbol, start_date))
    
    existing_dates = [row[0] for row in cur.fetchall()]
    cur.close()
    conn.close()
    
    # Generate expected trading days (exclude weekends)
    expected_dates = []
    current = start_date
    while current <= end_date:
        # Only include weekdays (Monday=0 to Friday=4)
        if current.weekday() < 5:
            expected_dates.append(current)
        current += dt.timedelta(days=1)
    
    # Find missing dates
    missing_dates = [date for date in expected_dates if date not in existing_dates]
    
    return missing_dates
def smart_backfill(symbol="NSE_INDEX|Nifty 50", days_back=10, interval="1minute",check_consistency_days=10):
    """
    Smart backfill - automatically detect gaps and fill them
    
    Args:
        symbol (str): Trading symbol
        days_back (int): Number of days to backfill if no data exists
        interval (str): Data interval
        check_consistency_days: Check last N days for gaps (default: 10)
    
    """
    
    print(f"\n{'='*60}")
    print(f"🔍 SMART BACKFILL - DATABASE CHECK")
    print(f"{'='*60}")
    
    # Check existing data
    stats = check_existing_candles(symbol)
    
    print(f"Current database status:")
    print(f"  📊 Total candles: {stats['count']}")
    if stats['oldest']:
        print(f"  📅 Oldest: {stats['oldest']}")
        print(f"  📅 Latest: {stats['latest']}")
    # 🆕 Check for gaps in last N days
    print(f"\n🔍 Checking data consistency for last {check_consistency_days} days...")
    missing_dates = check_data_consistency(symbol, check_consistency_days)
    
    if missing_dates:
        print(f"⚠️  Found {len(missing_dates)} missing days in recent data:")
        for date in missing_dates[:5]:  # Show first 5
            print(f"    • {date}")
        if len(missing_dates) > 5:
            print(f"    ... and {len(missing_dates) - 5} more")
        
        # Backfill missing dates
        print(f"\n{'='*60}")
        print(f"🔄 FILLING GAPS IN RECENT DATA")
        print(f"{'='*60}")
        
        total_inserted = 0
        for missing_date in missing_dates:
            print(f"\n{'='*60}")
            print(f"📅 Backfilling missing date: {missing_date}")
            print(f"{'='*60}")
            
            inserted = backfill_historical_data(
                instrument_key=symbol,
                from_date=missing_date.strftime("%Y-%m-%d"),
                to_date=missing_date.strftime("%Y-%m-%d"),
                interval=interval
            )
            
            if inserted > 0:
                print(f"✅ Filled gap for {missing_date} ({inserted} candles)")
                total_inserted += inserted
            else:
                print(f"⚠️  No data for {missing_date} (possibly holiday)")
            
            time.sleep(0.5)  # Rate limiting
        
        print(f"\n📊 Gap filling complete: {total_inserted} candles added")
    else:
        print(f"✅ No gaps found in last {check_consistency_days} days")
    
    # Continue with normal backfill logic
    print(f"\n{'='*60}")
    print(f"🔍 CHECKING FOR FORWARD GAP")
    print(f"{'='*60}")
    # Get last saved datetime
    last_saved = get_last_saved_datetime(symbol)
    
    if last_saved:
        # Calculate days gap
        days_gap = (dt.datetime.now().date() - last_saved.date()).days
        
        # Always backfill from last saved date + 1 day (fill entire gap)
        start_date = last_saved.date() + dt.timedelta(days=1)
        
        if days_gap > 0:
            print(f"\n⚠️  Gap detected: {days_gap} days")
            print(f"🔄 Backfilling ALL missing days from {start_date} to today")
            
            if days_gap > 30:
                print(f"⚠️  Large gap! This may take 10-15 minutes...")
        else:
            print(f"\n✅ Found existing data. Last saved: {last_saved}")
            print(f"✅ No gap detected - data is current")
    else:
        # No existing data, backfill from specified days back
        start_date = (dt.datetime.now() - dt.timedelta(days=days_back)).date()
        print(f"\n⚠️  No existing data found")
        print(f"🔄 Will backfill last {days_back} days from {start_date}")
        # No existing data, backfill from specified days back
        start_date = (dt.datetime.now() - dt.timedelta(days=days_back)).date()
        print(f"\n⚠️  No existing data found")
        print(f"🔄 Will backfill last {days_back} days from {start_date}")
    
    end_date = dt.datetime.now().date()
    
    if last_saved and last_saved.date() >= end_date:
        print(f"\n✅ Data is up to date - no backfill needed")
        return True
    
    print(f"\n{'='*60}")
    print(f"🚀 STARTING BACKFILL")
    print(f"{'='*60}")
    
    total_inserted = backfill_multiple_days(
        instrument_key=symbol,
        start_date=dt.datetime.combine(start_date, dt.time.min),
        end_date=dt.datetime.combine(end_date, dt.time.min),
        interval=interval
    )
    
    print(f"\n{'='*60}")
    print(f"📊 BACKFILL SUMMARY")
    print(f"{'='*60}")
    print(f"Total candles inserted: {total_inserted}")
    
    # Check final status
    final_stats = check_existing_candles(symbol)
    print(f"Final database status:")
    print(f"  📊 Total candles: {final_stats['count']}")
    print(f"  📅 Date range: {final_stats['oldest']} to {final_stats['latest']}")
    
    if total_inserted > 0:
        print(f"\n{'='*60}")
        print(f"📈 CALCULATING FEATURES")
        print(f"{'='*60}")
        print(f"⏳ This may take a few minutes...\n")
        
        try:
            # Calculate features for all historical data
            final_df = full_feature_engineering(symbol)
            save_features(final_df, symbol)
            
            print(f"\n{'='*60}")
            print(f"✅ BACKFILL COMPLETE")
            print(f"{'='*60}")
            print(f"🎯 All technical indicators calculated")
            print(f"🟢 System ready for live streaming!\n")
            
            return True
        except Exception as e:
            print(f"❌ Error calculating features: {e}")
            return False
    else:
        print(f"\n⚠️  No new data was inserted")
        return False

def manual_backfill(symbol="NSE_INDEX|Nifty 50", from_date_str="2025-01-01", to_date_str="2025-01-31", interval="5minute"):
    """
    Manual backfill for specific date range
    
    Args:
        symbol (str): Trading symbol
        from_date_str (str): Start date in YYYY-MM-DD format
        to_date_str (str): End date in YYYY-MM-DD format
        interval (str): Data interval
    
    Returns:
        bool: True if successful
    """
    
    print(f"\n{'='*60}")
    print(f"🔧 MANUAL BACKFILL")
    print(f"{'='*60}")
    print(f"Symbol: {symbol}")
    print(f"Date Range: {from_date_str} to {to_date_str}")
    print(f"Interval: {interval}")
    print(f"{'='*60}\n")
    
    from_date = dt.datetime.strptime(from_date_str, "%Y-%m-%d").date()
    to_date = dt.datetime.strptime(to_date_str, "%Y-%m-%d").date()
    
    total_inserted = backfill_multiple_days(
        instrument_key=symbol,
        start_date=dt.datetime.combine(from_date, dt.time.min),
        end_date=dt.datetime.combine(to_date, dt.time.min),
        interval=interval
    )
    
    if total_inserted > 0:
        print(f"\n{'='*60}")
        print(f"📈 CALCULATING FEATURES")
        print(f"{'='*60}")
        
        try:
            final_df = full_feature_engineering(symbol)
            save_features(final_df, symbol)
            print(f"✅ Features calculated successfully\n")
            return True
        except Exception as e:
            print(f"❌ Error calculating features: {e}")
            return False
    
    return False

# ========================================
# Main Execution
# ========================================

if __name__ == "__main__":
    print("\n" + "="*60)
    print("🚀 NIFTY 50 HISTORICAL DATA BACKFILL")
    print("="*60 + "\n")
    
    # Choose your backfill strategy:
    
    # ✅ Option 1: Smart backfill (RECOMMENDED - automatically detect gaps)
    print("Starting smart backfill...")
    smart_backfill(
        symbol="NSE_INDEX|Nifty 50",
        days_back=3,  # Backfill last 10 days if no data exists
        interval="1minute",  # Changed to 5-minute to match your system
        check_consistency_days=10  # 🆕 Check last 10 days
    )
    
    # Option 2: Manual backfill for specific date range
    # print("Starting manual backfill...")
    # manual_backfill(
    #     symbol="NSE_INDEX|Nifty 50",
    #     from_date_str="2025-01-01",
    #     to_date_str="2025-01-31",
    #     interval="5minute"
    # )
    
    # Option 3: Single day backfill
    # print("Starting single day backfill...")
    # backfill_historical_data(
    #     instrument_key="NSE_INDEX|Nifty 50",
    #     from_date="2025-11-08",
    #     to_date="2025-11-08",
    #     interval="5minute"
    # )
    
    print("\n" + "="*60)
    print("🏁 BACKFILL PROCESS COMPLETED")
    print("="*60 + "\n")