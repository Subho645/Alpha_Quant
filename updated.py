import datetime as dt
import upstox_client
import os
import csv
import time

today = str(dt.date.today())
tokenFile = "accessToken.txt"

# Get the absolute path of the file in the same folder as webs.py
script_dir = os.path.dirname(os.path.abspath(__file__))
file_path = os.path.join(script_dir, tokenFile)

with open(file_path, "r") as file:
    access_token = file.read()

# CSV paths
nifty_csv = os.path.join(script_dir, "nifty_minute.csv")
vix_csv = os.path.join(script_dir, "vix_minute.csv")

# Initialize OHLC trackers
ohlc_data = {
    "NSE_INDEX|Nifty 50": {"open": None, "high": float('-inf'), "low": float('inf'), "close": None, "minute": None},
    "NSE_INDEX|INDIA VIX": {"open": None, "high": float('-inf'), "low": float('inf'), "close": None, "minute": None}
}

# Write headers if CSV doesn't exist
for csv_file in [nifty_csv, vix_csv]:
    if not os.path.exists(csv_file):
        with open(csv_file, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["Datetime", "Open", "High", "Low", "Close"])

def save_to_csv(symbol, data):
    csv_file = nifty_csv if symbol == "NSE_INDEX|Nifty 50" else vix_csv
    with open(csv_file, "a", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            data["minute"], data["open"], data["high"], data["low"], data["close"]
        ])

def process_tick(symbol, ltp):
    now = dt.datetime.now().replace(second=0, microsecond=0)  # minute precision

    d = ohlc_data[symbol]

    # If new minute starts → save old data and reset
    if d["minute"] is not None and now > d["minute"]:
        save_to_csv(symbol, d)
        # reset for new minute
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
        # Update OHLC
        d["close"] = ltp
        if ltp > d["high"]:
            d["high"] = ltp
        if ltp < d["low"]:
            d["low"] = ltp

def on_message(message):
    feeds = message.get("feeds", {})
    if "NSE_INDEX|Nifty 50" in feeds:
        nifty50_data = feeds["NSE_INDEX|Nifty 50"]["fullFeed"]["indexFF"]
        ltp = nifty50_data["ltpc"]["ltp"]
        process_tick("NSE_INDEX|Nifty 50", ltp)

    if "NSE_INDEX|INDIA VIX" in feeds:
        vix_data = feeds["NSE_INDEX|INDIA VIX"]["fullFeed"]["indexFF"]
        ltp = vix_data["ltpc"]["ltp"]
        process_tick("NSE_INDEX|INDIA VIX", ltp)

def main():
    configuration = upstox_client.Configuration()
    configuration.access_token = access_token

    # Subscribe to both Nifty50 & VIX
    streamer = upstox_client.MarketDataStreamerV3(
        upstox_client.ApiClient(configuration),
        ["NSE_INDEX|Nifty 50", "NSE_INDEX|INDIA VIX"],
        "full"
    )

    streamer.on("message", on_message)
    streamer.connect()

if __name__ == "__main__":
    main()
