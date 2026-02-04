import upstox_client
import os
from datetime import datetime, timedelta

# Read token
tokenFile = "accessToken.txt"
script_dir = os.path.dirname(os.path.abspath(__file__))
file_path = os.path.join(script_dir, tokenFile)

with open(file_path, "r") as file:
    access_token = file.read().strip()

# Configure API
configuration = upstox_client.Configuration()
configuration.access_token = access_token
api_instance = upstox_client.HistoryApi(upstox_client.ApiClient(configuration))

# Try last 5 days to find latest available data
print("🔍 Checking Upstox API for last available data...\n")

for days_ago in range(0, 10):  # Check last 10 days
    check_date = (datetime.now() - timedelta(days=days_ago)).strftime("%Y-%m-%d")
    
    try:
        api_response = api_instance.get_historical_candle_data1(
            instrument_key="NSE_INDEX|Nifty 50",
            interval="1minute",
            to_date=check_date,
            from_date=check_date,
            api_version="2.0"
        )
        
        if api_response.status == "success" and api_response.data.candles:
            candles = api_response.data.candles
            print(f"✅ Found data for {check_date}: {len(candles)} candles")
            print(f"\n📊 LAST AVAILABLE DATA FROM UPSTOX API:")
            print("="*70)
            print(f"Date: {check_date}")
            print(f"\nFirst candle (earliest):")
            print(f"  {candles[-1][0]} | O:{candles[-1][1]} H:{candles[-1][2]} L:{candles[-1][3]} C:{candles[-1][4]}")
            print(f"\nLast candle (most recent):")
            print(f"  {candles[0][0]} | O:{candles[0][1]} H:{candles[0][2]} L:{candles[0][3]} C:{candles[0][4]}")
            break
        else:
            print(f"⚠️  No data for {check_date}")
            
    except Exception as e:
        print(f"❌ Error for {check_date}: {e}")
else:
    print("\n❌ No data found in last 10 days")