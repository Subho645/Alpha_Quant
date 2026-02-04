import pandas as pd
import numpy as np
import psycopg2
from psycopg2.extras import execute_values
from tqdm import tqdm
from ta.momentum import RSIIndicator, StochasticOscillator
from ta.trend import EMAIndicator, MACD, CCIIndicator
from ta.volatility import BollingerBands, AverageTrueRange

# tqdm settings for pandas
tqdm.pandas()

# === Configuration ===
TIMEFRAME = "5T"
EMA_PERIODS = [5, 21, 50, 200]
BB_WINDOW = 20
ATR_PERIOD = 14
LOOKBACK_BARS = 200  # lookback window for incremental calculation

# === PostgreSQL CONFIG ===
DB_CONFIG = {
    "dbname": "TradingDB",
    "user": "postgres",
    "password": "12345678",  # 🔒 change to your actual password
    "host": "localhost",
    "port": "5432"
}

# === Load data directly from bars table ===
def load_from_bars(symbol='NIFTY 50'):
    conn = psycopg2.connect(**DB_CONFIG)
    query = f"""
        SELECT ts AS date, open AS "Open", high AS "High", low AS "Low", close AS "Close"
        FROM bars
        WHERE symbol = '{symbol}'
        ORDER BY ts ASC;
    """
    df = pd.read_sql_query(query, conn)
    conn.close()
    df['date'] = pd.to_datetime(df['date'])
    print(f"📊 Retrieved {len(df)} rows of {symbol} data from bars table.")
    return df

# === Indicator Functions ===
def add_technical_indicators(df):
    tqdm.write("➕ Adding technical indicators...")
    df['rsi'] = RSIIndicator(close=df['Close'], window=14).rsi()
    stoch = StochasticOscillator(high=df['High'], low=df['Low'], close=df['Close'])
    df['stoch_k'] = stoch.stoch()
    df['stoch_d'] = stoch.stoch_signal()

    for period in tqdm(EMA_PERIODS, desc="  ➤ EMA"):
        df[f'ema_{period}'] = EMAIndicator(close=df['Close'], window=period).ema_indicator()

    macd = MACD(close=df['Close'])
    df['macd_line'] = macd.macd()
    df['macd_signal'] = macd.macd_signal()
    df['macd_hist'] = macd.macd_diff()

    bb = BollingerBands(close=df['Close'], window=BB_WINDOW)
    df['bb_upper'] = bb.bollinger_hband()
    df['bb_lower'] = bb.bollinger_lband()
    df['bb_percent'] = bb.bollinger_pband()

    df['atr'] = AverageTrueRange(high=df['High'], low=df['Low'], close=df['Close'], window=ATR_PERIOD).average_true_range()
    df['cci'] = CCIIndicator(high=df['High'], low=df['Low'], close=df['Close'], window=20).cci()
    return df

def add_time_features(df):
    tqdm.write("🕒 Adding time-based features...")
    df['hour'] = df['date'].dt.hour
    df['minute'] = df['date'].dt.minute
    df['day_of_week'] = df['date'].dt.dayofweek
    df['is_opening_range'] = df['hour'].between(9, 10)
    df['is_midday_chop'] = df['hour'].between(12, 14)
    df['is_power_hour'] = df['hour'].between(14, 15)
    return df

# === SMC & Pattern functions ===
def is_swing_high(series):
    return ((series.shift(-2) < series) & (series.shift(-1) < series) &
            (series.shift(1) < series) & (series.shift(2) < series))

def is_swing_low(series):
    return ((series.shift(-2) > series) & (series.shift(-1) > series) &
            (series.shift(1) > series) & (series.shift(2) > series))

def get_premium_discount_zone(close, max_price, min_price):
    mid = (max_price + min_price) / 2
    return np.where(close > mid, 'premium', 'discount')

def detect_order_blocks(df):
    ob = [np.nan] * len(df)
    for i in range(2, len(df) - 2):
        if df['swing_low'].iloc[i] and df['Close'].iloc[i-1] < df['Open'].iloc[i-1]:
            ob[i-1] = 'bullish'
        elif df['swing_high'].iloc[i] and df['Close'].iloc[i-1] > df['Open'].iloc[i-1]:
            ob[i-1] = 'bearish'
    return ob

def detect_bos_choch(df):
    bos, choch = [0]*len(df), [0]*len(df)
    prev_high, prev_low = df['High'].shift(1), df['Low'].shift(1)
    for i in range(2, len(df)):
        if df['Close'].iloc[i] > prev_high.iloc[i-1]: bos[i] = 1
        elif df['Close'].iloc[i] < prev_low.iloc[i-1]: bos[i] = -1
        if bos[i] == 1 and bos[i-1] == -1: choch[i] = 1
        elif bos[i] == -1 and bos[i-1] == 1: choch[i] = -1
    return bos, choch

def detect_equal_highs_lows(df, tolerance=0.05):
    eqh = (abs(df['High'] - df['High'].shift(1)) < tolerance).astype(int)
    eql = (abs(df['Low'] - df['Low'].shift(1)) < tolerance).astype(int)
    return eqh, eql

def detect_fvg(df):
    fvg = [0]*len(df)
    for i in range(2, len(df)-1):
        if df['Low'].iloc[i] > df['High'].iloc[i-2]: fvg[i] = 1
        elif df['High'].iloc[i] < df['Low'].iloc[i-2]: fvg[i] = -1
    return fvg

def session_filter(series):
    times = series.dt.time
    return np.select([
        (times >= pd.to_datetime('09:15').time()) & (times <= pd.to_datetime('10:00').time()),
        (times >= pd.to_datetime('11:30').time()) & (times <= pd.to_datetime('13:00').time()),
        (times >= pd.to_datetime('14:30').time()) & (times <= pd.to_datetime('15:30').time())
    ], ['open', 'mid', 'close'], default='avoid')

def generate_smc_features(df):
    tqdm.write("🔍 Generating SMC features...")
    df.sort_values('date', inplace=True)
    df['swing_high'] = is_swing_high(df['High'])
    df['swing_low'] = is_swing_low(df['Low'])
    df['order_block'] = detect_order_blocks(df)
    df['bos'], df['choch'] = detect_bos_choch(df)
    max_price, min_price = df['High'].rolling(50).max(), df['Low'].rolling(50).min()
    df['premium_discount'] = get_premium_discount_zone(df['Close'], max_price, min_price)
    df['equal_high'], df['equal_low'] = detect_equal_highs_lows(df)
    df['fvg'] = detect_fvg(df)
    df['session'] = session_filter(df['date'])
    return df

# === Candlestick Patterns ===
def detect_candlestick_patterns(df):
    tqdm.write("💡 Detecting candlestick patterns...")
    open_, close, high, low = df['Open'], df['Close'], df['High'], df['Low']
    patterns = {n: [0]*len(df) for n in [
        'bullish_engulfing','bearish_engulfing','hammer','hanging_man',
        'inverted_hammer','shooting_star','doji','morning_star','evening_star','tweezer_top','tweezer_bottom'
    ]}
    for i in range(2, len(df)):
        o, c, h, l = open_.iloc[i], close.iloc[i], high.iloc[i], low.iloc[i]
        prev_o, prev_c = open_.iloc[i-1], close.iloc[i-1]
        prev2_o, prev2_c = open_.iloc[i-2], close.iloc[i-2]
        body, rng = abs(c - o), h - l + 1e-9
        if prev_c < prev_o and c > o and c > prev_o and o < prev_c: patterns['bullish_engulfing'][i] = 1
        elif prev_c > prev_o and c < o and o > prev_c and c < prev_o: patterns['bearish_engulfing'][i] = 1
        if body < 0.1 * rng: patterns['doji'][i] = 1
        if h == high.iloc[i-1]: patterns['tweezer_top'][i] = 1
        if l == low.iloc[i-1]: patterns['tweezer_bottom'][i] = 1
    for k, v in patterns.items(): df[k] = v
    return df

# === Full Pipeline ===
def full_feature_engineering(symbol='NIFTY 50'):
    df = load_from_bars(symbol)
    df = add_time_features(df)
    df = add_technical_indicators(df)
    df = generate_smc_features(df)
    df = detect_candlestick_patterns(df)
    df.fillna(method='ffill', inplace=True)
    df.fillna(method='bfill', inplace=True)
    return df

# === Save to PostgreSQL ===
def save_to_postgres(df, symbol):
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    tqdm.write("💾 Inserting into PostgreSQL (features table)...")

    columns = [
        'symbol','ts','open','high','low','close','rsi','stoch_k','stoch_d',
        'ema_5','ema_21','ema_50','ema_200','macd_line','macd_signal','macd_hist',
        'bb_upper','bb_lower','bb_percent','atr','cci','hour','minute','day_of_week',
        'is_opening_range','is_midday_chop','is_power_hour','swing_high','swing_low',
        'order_block','bos','choch','premium_discount','equal_high','equal_low','fvg',
        'session','bullish_engulfing','bearish_engulfing','hammer','hanging_man',
        'inverted_hammer','shooting_star','doji','morning_star','evening_star','tweezer_top','tweezer_bottom'
    ]
    # Convert flags based on their PostgreSQL column types
# Boolean columns (stored as boolean in database)
    boolean_columns = [
        'is_opening_range', 'is_midday_chop', 'is_power_hour',
        'swing_high', 'swing_low',
        'bullish_engulfing', 'bearish_engulfing', 'hammer', 'hanging_man',
        'inverted_hammer', 'shooting_star', 'doji', 'morning_star', 
        'evening_star', 'tweezer_top', 'tweezer_bottom'
    ]

    # Integer columns (stored as integer in database)
    integer_columns = ['bos', 'choch', 'equal_high', 'equal_low', 'fvg']

    for col in boolean_columns:
        if col in df.columns:
            df[col] = df[col].astype(bool)

    for col in integer_columns:
        if col in df.columns:
            df[col] = df[col].astype(int)

    values = [
        (
            symbol, row['date'], row['Open'], row['High'], row['Low'], row['Close'],
            row.get('rsi'), row.get('stoch_k'), row.get('stoch_d'),
            row.get('ema_5'), row.get('ema_21'), row.get('ema_50'), row.get('ema_200'),
            row.get('macd_line'), row.get('macd_signal'), row.get('macd_hist'),
            row.get('bb_upper'), row.get('bb_lower'), row.get('bb_percent'),
            row.get('atr'), row.get('cci'),
            row.get('hour'), row.get('minute'), row.get('day_of_week'),
            row.get('is_opening_range'), row.get('is_midday_chop'), row.get('is_power_hour'),
            row.get('swing_high'), row.get('swing_low'), row.get('order_block'),
            row.get('bos'), row.get('choch'), row.get('premium_discount'),
            row.get('equal_high'), row.get('equal_low'), row.get('fvg'), row.get('session'),
            row.get('bullish_engulfing'), row.get('bearish_engulfing'),
            row.get('hammer'), row.get('hanging_man'), row.get('inverted_hammer'),
            row.get('shooting_star'), row.get('doji'), row.get('morning_star'),
            row.get('evening_star'), row.get('tweezer_top'), row.get('tweezer_bottom')
        )
        for _, row in df.iterrows()
    ]

    execute_values(
        cur,
        f"INSERT INTO features ({','.join(columns)}) VALUES %s ON CONFLICT (symbol, ts) DO NOTHING",
        values
    )
    conn.commit()
    cur.close()
    conn.close()
    tqdm.write("✅ Successfully saved to PostgreSQL!")

# === 🔄 Compute features only for a new bar (Incremental) ===
def compute_features_for_new_bar(symbol, new_ts):
    """
    Called whenever a new bar is inserted.
    Fetches lookback bars (including previous day if needed), 
    computes indicators, and inserts features for that timestamp.
    
    Args:
        symbol: Trading symbol (e.g., 'NIFTY 50')
        new_ts: Timestamp of the new bar
    """
    print(f"🔄 Computing features for new bar: {symbol} at {new_ts}")
    
    conn = psycopg2.connect(**DB_CONFIG)
    
    # Fetch lookback bars (sorted DESC, then we'll reverse)
    lookback_query = f"""
        SELECT ts AS date, open AS "Open", high AS "High", low AS "Low", close AS "Close"
        FROM bars
        WHERE symbol = '{symbol}' AND ts <= '{new_ts}'
        ORDER BY ts DESC
        LIMIT {LOOKBACK_BARS};
    """
    df = pd.read_sql_query(lookback_query, conn)
    conn.close()
    
    if df.empty:
        print(f"⚠️ No data found for {symbol} at {new_ts}")
        return
    
    # Sort in ascending order for proper feature calculation
    df = df.sort_values('date').reset_index(drop=True)
    df['date'] = pd.to_datetime(df['date'])
    
    print(f"📊 Fetched {len(df)} bars for feature calculation (lookback window)")
    
    # --- Calculate all features on the lookback window ---
    df = add_time_features(df)
    df = add_technical_indicators(df)
    df = generate_smc_features(df)
    df = detect_candlestick_patterns(df)
    
    # Fill NaN values
    df.fillna(method='ffill', inplace=True)
    df.fillna(method='bfill', inplace=True)
    
    # Take only the latest row (the new candle)
    latest = df.iloc[-1:].copy()
    
    # Save only this row to database
    save_to_postgres(latest, symbol)
    print(f"✅ Features calculated and saved for {symbol} at {new_ts}")

# === Run full pipeline manually (batch mode) ===
if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "incremental":
        # Incremental mode: compute for a specific timestamp
        # Usage: python script.py incremental "NIFTY 50" "2025-01-15 10:30:00"
        if len(sys.argv) < 4:
            print("Usage: python script.py incremental <symbol> <timestamp>")
            sys.exit(1)
        
        symbol = sys.argv[2]
        new_ts = sys.argv[3]
        compute_features_for_new_bar(symbol, new_ts)
    else:
        # Batch mode: process all historical data
        symbol = "NIFTY 50"
        print(f"🚀 Running FULL pipeline for {symbol} from bars → features...")
        final_df = full_feature_engineering(symbol)
        save_to_postgres(final_df, symbol)
        print("🏁 All Done.")