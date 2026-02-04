import datetime as dt
import upstox_client
import os

today = str(dt.date.today())
tokenFile = "accessToken.txt"

# Get the absolute path of the file in the same folder as webs.py
script_dir = os.path.dirname(os.path.abspath(__file__))
file_path = os.path.join(script_dir, tokenFile)

with open(file_path, "r") as file:
    access_token = file.read()

def on_message(message):
    # Check if 'feeds' exists and specifically for India VIX
    if "feeds" in message and "NSE_INDEX|India VIX" in message["feeds"]:
        india_vix_data = message["feeds"]["NSE_INDEX|India VIX"]["fullFeed"]["indexFF"]
        
        # Extract Last Traded Price (LTP)
        ltp = india_vix_data["ltpc"]["ltp"]
        
        print(f"India VIX Live Price: {ltp}")

def main():
    configuration = upstox_client.Configuration()
    configuration.access_token = access_token
    
    # Subscribe ONLY to India VIX
    streamer = upstox_client.MarketDataStreamerV3(
        upstox_client.ApiClient(configuration),
        ["NSE_INDEX|India VIX"],   # ✅ only India VIX
        "full"
    )
    
    streamer.on("message", on_message)
    streamer.connect()

if __name__ == "__main__":
    main()