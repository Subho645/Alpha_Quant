# import datetime as dt
# import upstox_client
# import os

# today = str(dt.date.today())
# tokenFile = "accessToken.txt"

# # Get the absolute path of the file in the same folder as webs.py
# script_dir = os.path.dirname(os.path.abspath(__file__))
# file_path = os.path.join(script_dir, tokenFile)

# with open(file_path, "r") as file:
#     access_token = file.read()


# def on_message(message):
#     # Check if 'feeds' exists and specifically for Nifty 50
#     if "feeds" in message and "NSE_INDEX|Nifty 50" in message["feeds"]:
#         nifty50_data = message["feeds"]["NSE_INDEX|Nifty 50"]["fullFeed"]["indexFF"]

#         # Extract Last Traded Price (LTP)
#         ltp = nifty50_data["ltpc"]["ltp"]

#         print(f"Nifty 50 Live Price: {ltp}")


# def main():
#     configuration = upstox_client.Configuration()
#     configuration.access_token = access_token

#     # Subscribe ONLY to Nifty 50
#     streamer = upstox_client.MarketDataStreamerV3(
#         upstox_client.ApiClient(configuration),
#         ["NSE_INDEX|Nifty 50"],   # ✅ only Nifty 50
#         "full"
#     )

#     streamer.on("message", on_message)
#     streamer.connect()


# if __name__ == "__main__":
#     main()
import datetime as dt
import upstox_client
import os
import csv

tokenFile = "accessToken.txt"

# Get the absolute path of the file in the same folder as this script
script_dir = os.path.dirname(os.path.abspath(__file__))
file_path = os.path.join(script_dir, tokenFile)

with open(file_path, "r") as file:
    access_token = file.read().strip()

# CSV path
nifty_csv = os.path.join(script_dir, "nifty50_ohlc.csv")

# Write header if CSV doesn't exist
if not os.path.exists(nifty_csv):
    with open(nifty_csv, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["Datetime", "Open", "High", "Low", "Close"])

# Track OHLC
ohlc = {"open": None, "high": float('-inf'), "low": float('inf'), "close": None, "minute": None}


def save_to_csv(data):
    with open(nifty_csv, "a", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([data["minute"], data["open"], data["high"], data["low"], data["close"]])
    print(f"Saved Candle → {data}")


def process_tick(ltp):
    now = dt.datetime.now().replace(second=0, microsecond=0)  # round to minute
    global ohlc

    # If new minute started → save old candle
    if ohlc["minute"] is not None and now > ohlc["minute"]:
        save_to_csv(ohlc)
        # reset with new candle
        ohlc = {"open": ltp, "high": ltp, "low": ltp, "close": ltp, "minute": now}
        return

    # First tick of the minute
    if ohlc["minute"] is None:
        ohlc["open"] = ltp
        ohlc["high"] = ltp
        ohlc["low"] = ltp
        ohlc["close"] = ltp
        ohlc["minute"] = now
    else:
        # Update existing candle
        ohlc["close"] = ltp
        if ltp > ohlc["high"]:
            ohlc["high"] = ltp
        if ltp < ohlc["low"]:
            ohlc["low"] = ltp


def on_message(message):
    if "feeds" in message and "NSE_INDEX|Nifty 50" in message["feeds"]:
        nifty50_data = message["feeds"]["NSE_INDEX|Nifty 50"]["fullFeed"]["indexFF"]
        ltp = nifty50_data["ltpc"]["ltp"]
        process_tick(ltp)


def main():
    configuration = upstox_client.Configuration()
    configuration.access_token = access_token

    # Subscribe ONLY to Nifty 50
    streamer = upstox_client.MarketDataStreamerV3(
        upstox_client.ApiClient(configuration),
        ["NSE_INDEX|Nifty 50"],
        "full"
    )

    streamer.on("message", on_message)
    streamer.connect()


if __name__ == "__main__":
    main()
