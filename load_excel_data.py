import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from feature_pipeline import full_feature_engineering, save_to_postgres as save_features

DB_CONFIG = {
    "dbname": "TradingDB",
    "user": "postgres",
    "password": "12345678",
    "host": "localhost",
    "port": 5432
}

# Read CSV file
df = pd.read_csv('NIFTY 50_minute_data.csv')  # Change to your actual filename

# Parse date column to timestamp with timezone
df['timestamp'] = pd.to_datetime(df['date'], format='%m/%d/%Y %H:%M')
df['timestamp'] = df['timestamp'].dt.tz_localize('Asia/Kolkata')

print(f"📊 Total 1-min candles: {len(df)}")
print(f"📅 Date range: {df['timestamp'].min()} to {df['timestamp'].max()}")
# Remove duplicates - keep last occurrence
df_clean = df.drop_duplicates(subset=['timestamp'], keep='last')
duplicates_removed = len(df) - len(df_clean)

if duplicates_removed > 0:
    print(f"⚠️  Removed {duplicates_removed} duplicate timestamps")

df = df_clean

# Insert into database
conn = psycopg2.connect(**DB_CONFIG)
cur = conn.cursor()

values = [
    ('NSE_INDEX|Nifty 50', row['timestamp'], float(row['open']), float(row['high']), float(row['low']), float(row['close']))
    for _, row in df.iterrows()
]

print(f"\n💾 Inserting {len(values)} candles...")

execute_values(
    cur,
    """INSERT INTO bars (symbol, ts, open, high, low, close) 
       VALUES %s 
       ON CONFLICT (symbol, ts) DO UPDATE SET
       open = EXCLUDED.open, high = EXCLUDED.high, 
       low = EXCLUDED.low, close = EXCLUDED.close""",
    values,
    page_size=1000
)

conn.commit()
cur.close()
conn.close()

print(f"✅ Inserted/Updated candles into bars table")

# Calculate features
print("\n📈 Calculating features...")
final_df = full_feature_engineering('NSE_INDEX|Nifty 50')
save_features(final_df, 'NSE_INDEX|Nifty 50')
print("✅ All done!")