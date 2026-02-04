import datetime as dt
import upstox_client
import psycopg2
import os

from feature_pipeline import compute_features_for_new_bar

# Import your existing backfill module
from backfill import smart_backfill, check_existing_candles
from model_predictor import TradingModelPredictor
import pandas as pd

# Initialize model (do this ONCE at startup)
MODEL_PATH = "ag_models_sell_label_wfv_2024-12-11"  # Your actual model path
trading_model = None  # Will be loaded in main()

# Store latest signals per symbol
trading_signals = {}  # {symbol: {"action": "BUY"/"HOLD", "confidence": float}}

# --- Database Configuration --- #
DB_CONFIG = {
    "dbname": "TradingDB",
    "user": "postgres",
    "password": "12345678",
    "host": "localhost",
    "port": 5432
}

# --- Access Token --- #
tokenFile = "accessToken.txt"
script_dir = os.path.dirname(os.path.abspath(__file__))
file_path = os.path.join(script_dir, tokenFile)

with open(file_path, "r") as file:
    access_token = file.read().strip()

# --- OHLC Data Tracker for Nifty 50 --- #
ohlc_data = {
    "open": None,
    "high": float('-inf'),
    "low": float('inf'),
    "close": None,
    "minute": None
}

# --- PostgreSQL Connection --- #
def get_connection():
    return psycopg2.connect(**DB_CONFIG)

def save_to_postgres(symbol, data):
    """Insert or update OHLC data into PostgreSQL bars table"""
    conn = get_connection()
    cur = conn.cursor()
    insert_query = """
        INSERT INTO bars (symbol, ts, open, high, low, close)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (symbol, ts) DO UPDATE
        SET open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close;
    """
    cur.execute(insert_query, (
        symbol,
        data["minute"],
        round(data["open"], 4),
        round(data["high"], 4),
        round(data["low"], 4),
        round(data["close"], 4)
    ))
    conn.commit()
    cur.close()
    conn.close()
    print(f"[SAVED] {symbol} @ {data['minute']} | O:{data['open']} H:{data['high']} L:{data['low']} C:{data['close']}")
    
    try:
        compute_features_for_new_bar(symbol, data["minute"])
        
        # 🆕 Get latest features and generate trading signal
        if trading_model is not None:
            latest_features = get_latest_features(symbol, data["minute"])
            if latest_features is not None:
                signal = trading_model.predict_signal(latest_features)
                trading_signals[symbol] = signal
                
                if signal["action"] == "BUY":
                    print(f"🟢 BUY SIGNAL: {symbol} | Confidence: {signal['confidence']:.4f} | Expected Return: {signal['predicted_return']:.4f}")
                
    except Exception as e:
     print(f"[ERROR] Feature calculation failed: {e}")

# --- Process Ticks --- #
def process_tick(symbol, ltp):
    now = dt.datetime.now().replace(second=0, microsecond=0)
    d = ohlc_data

    # If new minute started, save the previous OHLC
    if d["minute"] is not None and now > d["minute"]:
        save_to_postgres(symbol, d)
        d["open"] = ltp
        d["high"] = ltp
        d["low"] = ltp
        d["close"] = ltp
        d["minute"] = now
        return

    # First tick of the minute
    if d["minute"] is None:
        d["open"] = ltp
        d["high"] = ltp
        d["low"] = ltp
        d["close"] = ltp
        d["minute"] = now
    else:
        d["close"] = ltp
        if ltp > d["high"]:
            d["high"] = ltp
        if ltp < d["low"]:
            d["low"] = ltp
def get_latest_features(symbol, timestamp):
    """
    Fetch the latest calculated features for a symbol
    
    Args:
        symbol: Trading symbol
        timestamp: Timestamp of the candle
    
    Returns:
        DataFrame with single row of features, or None if not found
    """
    try:
        conn = get_connection()
        cur = conn.cursor()
        
        # Get all feature columns
        cur.execute("""
            SELECT column_name 
            FROM information_schema.columns 
            WHERE table_name = 'features' 
            AND column_name NOT IN ('symbol', 'ts', 'id')
        """)
        
        feature_columns = [row[0] for row in cur.fetchall()]
        
        # Fetch latest features
        query = f"""
            SELECT {', '.join(feature_columns)}
            FROM features
            WHERE symbol = %s AND ts = %s
        """
        
        cur.execute(query, (symbol, timestamp))
        row = cur.fetchone()
        cur.close()
        conn.close()
        
        if row:
            return pd.DataFrame([row], columns=feature_columns)
        else:
            return None
            
    except Exception as e:
        print(f"[ERROR] Failed to fetch features: {e}")
        return None
# --- Message Handler --- #
def on_message(message):
    feeds = message.get("feeds", {})
    if "NSE_INDEX|Nifty 50" in feeds:
        nifty50_data = feeds["NSE_INDEX|Nifty 50"]["fullFeed"]["indexFF"]
        ltp = nifty50_data["ltpc"]["ltp"]
        process_tick("NSE_INDEX|Nifty 50", ltp)

# ========================================
# 🆕 System Initialization
# ========================================

def initialize_system(symbol, min_candles=200):
    """
    Check if system has enough data, backfill if needed
    
    Args:
        symbol (str): Trading symbol
        min_candles (int): Minimum required candles (200 for EMA_200)
    
    Returns:
        bool: True if system is ready, False otherwise
    """
    
    print(f"\n{'='*60}")
    print(f"🔍 SYSTEM INITIALIZATION CHECK")
    print(f"{'='*60}\n")
    
    # Check current database status
    stats = check_existing_candles(symbol)
    
    print(f"Database Status:")
    print(f"  📊 Current candles: {stats['count']}")
    print(f"  🎯 Required minimum: {min_candles}")
    
    if stats['count'] >= min_candles:
        print(f"  ✅ Sufficient data available")
        if stats['oldest'] and stats['latest']:
            print(f"  📅 Date range: {stats['oldest']} to {stats['latest']}")
        
        # 🆕 Check if data is up to date
        from backfill import get_last_saved_datetime
        last_saved = get_last_saved_datetime(symbol)
        
        if last_saved:
            now = dt.datetime.now(last_saved.tzinfo)  # Match timezone
            time_gap = (now - last_saved).total_seconds() / 60  # Minutes
            
            if time_gap > 5:  # More than 5 minutes old
                print(f"\n⚠️  Data is outdated by {int(time_gap)} minutes")
                print(f"🔄 Backfilling gap from {last_saved} to now...")
                
                # Backfill the gap
                success = smart_backfill(
                    symbol=symbol,
                    days_back=1,  # Only today's data
                    interval="1minute",
                    check_consistency_days=10  # 🆕 Check last 10 days
                )
                
                if not success:
                    print(f"⚠️  Gap backfill failed, continuing with existing data")
            else:
                print(f"  ✅ Data is up to date (last: {last_saved})")
        
        print(f"\n{'='*60}")
        print(f"🟢 SYSTEM READY")
        print(f"{'='*60}\n")
        return True
    else:
        print(f"  ⚠️  Insufficient data ({stats['count']}/{min_candles})")
        print(f"\n{'='*60}")
        print(f"🔄 STARTING BACKFILL PROCESS")
        print(f"{'='*60}\n")
        
        # Use your existing smart_backfill function
        success = smart_backfill(
            symbol=symbol,
            days_back=3,  # Fetch last 10 trading days
            interval="1minute"
        )
        
        if success:
            # Verify after backfill
            final_stats = check_existing_candles(symbol)
            if final_stats['count'] >= min_candles:
                return True
            else:
                print(f"⚠️  After backfill: {final_stats['count']} candles (need {min_candles})")
                print(f"💡 Try running backfill.py manually for more days")
                return False
        else:
            print(f"❌ Backfill failed")
            return False
def is_market_open():
    """Check if Indian stock market is currently open"""
    now = dt.datetime.now()
    
    # Check if weekend
    if now.weekday() >= 5:  # Saturday=5, Sunday=6
        return False, "Market closed - Weekend"
    
    # Check market hours (9:15 AM - 3:30 PM IST)
    market_open = now.replace(hour=9, minute=15, second=0, microsecond=0)
    market_close = now.replace(hour=15, minute=30, second=0, microsecond=0)
    
    if now < market_open:
        return False, f"Market opens at 9:15 AM (currently {now.strftime('%H:%M')})"
    elif now > market_close:
        return False, f"Market closed at 3:30 PM (currently {now.strftime('%H:%M')})"
    
    return True, "Market is open"
# --- Main --- #
def main():
    symbol = "NSE_INDEX|Nifty 50"
    
    # 🆕 Initialize system (backfill if needed)
    if not initialize_system(symbol, min_candles=150):
        print("\n❌ SYSTEM INITIALIZATION FAILED")
        print("💡 Troubleshooting:")
        print("   1. Run 'python backfill.py' manually first")
        print("   2. Check your Upstox access token")
        print("   3. Verify database connection")
        print("   4. Ensure market hours or use historical dates")
        return
    # 🆕 Load trading model
    global trading_model
    try:
        trading_model = TradingModelPredictor(MODEL_PATH)
        print(f"✅ Trading model loaded and ready")
    except Exception as e:
        print(f"⚠️  Failed to load model: {e}")
        print(f"💡 Continuing without model (signals disabled)")
    is_open, message = is_market_open()
    print(f"\n📊 Market Status: {message}")
    
    if not is_open:
        print(f"⚠️  Cannot start live stream - {message}")
        print(f"💡 Live streaming only works during market hours:")
        print(f"   Monday-Friday, 9:15 AM - 3:30 PM IST")
        print(f"\n✅ Your system is ready. Run this script during market hours.")
        return
    # Start live streaming
    configuration = upstox_client.Configuration()
    configuration.access_token = access_token

    streamer = upstox_client.MarketDataStreamerV3(
        upstox_client.ApiClient(configuration),
        [symbol],
        "full"
    )

    streamer.on("message", on_message)
    
    print(f"{'='*60}")
    print(f"🔴 STARTING LIVE STREAM")
    print(f"{'='*60}")
    print(f"📡 Symbol: {symbol}")
    print(f"⏰ Started: {dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"🛑 Press Ctrl+C to stop")
    print(f"{'='*60}\n")
    
    streamer.connect()

if __name__ == "__main__":
    main()