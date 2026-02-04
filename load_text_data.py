import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from datetime import datetime
from feature_pipeline import full_feature_engineering, save_to_postgres as save_features
import os

DB_CONFIG = {
    "dbname": "TradingDB",
    "user": "postgres",
    "password": "12345678",
    "host": "localhost",
    "port": 5432
}
file_path = os.path.join(os.path.dirname(__file__), '2025 DEC NIFTY.txt')
# Read text file
df = pd.read_csv(
    file_path,
    names=['symbol', 'date', 'time', 'open', 'high', 'low', 'close', 'vol1', 'vol2']
)
# Combine date and time into timestamp
df['timestamp'] = pd.to_datetime(
    df['date'].astype(str) + ' ' + df['time'].astype(str),
    format='%Y%m%d %H:%M'
)

# Add timezone (IST = UTC+05:30)
df['timestamp'] = df['timestamp'].dt.tz_localize('Asia/Kolkata')

print(f"📊 Total 1-min candles: {len(df)}")

# Insert into database
conn = psycopg2.connect(**DB_CONFIG)
cur = conn.cursor()

values = [
    ('NSE_INDEX|Nifty 50', row['timestamp'], float(row['open']), float(row['high']), float(row['low']), float(row['close']))
    for _, row in df.iterrows()
]

execute_values(
    cur,
    """INSERT INTO bars (symbol, ts, open, high, low, close) 
       VALUES %s 
       ON CONFLICT (symbol, ts) DO UPDATE SET
       open = EXCLUDED.open, high = EXCLUDED.high, 
       low = EXCLUDED.low, close = EXCLUDED.close""",
    values
)

conn.commit()
inserted = cur.rowcount
cur.close()
conn.close()

print(f"✅ Inserted/Updated {inserted} candles into bars table")

# Calculate features
print("\n📈 Calculating features...")
final_df = full_feature_engineering('NSE_INDEX|Nifty 50')
save_features(final_df, 'NSE_INDEX|Nifty 50')
print("✅ Features calculated and saved!")