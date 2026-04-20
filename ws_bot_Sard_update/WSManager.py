 
#----------------------------------------------
# WSManager.py 
#----------------------------------------------

#from importlib.resources import path
import os
#from os import path
import json
import time
import threading
import requests
import websocket
from dotenv import load_dotenv
import shutil
from datetime import datetime, timezone, timedelta

from event_queue import publish, make_event
from protection_registry import is_protection_active

load_dotenv() 

# --- GLOBAL basics ---

API_KEY = os.getenv("BINANCE_API_KEY")

"""
FOR LIVE TRADING:
BASE_URL = "https://fapi.binance.com"
WS_BASE = "wss://fstream.binance.com/ws/"
"""

"""
FOR TESTNET:
"""

BASE_URL = "https://testnet.binancefuture.com"
WS_BASE = "wss://stream.binancefuture.com/ws/"

last_msg_time = time.time()  # define ititial value once, then update in on_message() to monitor staleness
msg_count = 0
KEEP_LINES = 2000
ws_app = None

LOG = "WSMan"

def log(*args):
    print(f"[{LOG}]", *args)

# --- create and maintain the websocket connection
# get listen key
# keep alive listen key
# reconnect if needed (last block see at end of script)
---

def get_listen_key():
    try:
        res = requests.post(
            BASE_URL + "/fapi/v1/listenKey",
            headers={"X-MBX-APIKEY": API_KEY}
        )
        data = res.json()
        if "listenKey" not in data:
            log("LISTEN_KEY ERROR:", data)
            return None
        return data["listenKey"]
    except Exception as e:
        log("LISTEN_KEY EXCEPTION:", e)
        return None

def keepalive_listen_key(listen_key):
    while True:
        time.sleep(30 * 60)  # 30 minutes
        try:
            requests.put(
                BASE_URL + "/fapi/v1/listenKey",
                headers={"X-MBX-APIKEY": API_KEY},
                params={"listenKey": listen_key}
            )
        except Exception as e:
            log("KEEPALIVE ERROR:", e)

# --- if msg received, timestamp and log raw JSONs first, then route data further ---

def on_message(ws, message):
    global last_msg_time
    last_msg_time = time.time()
    try:
        data = json.loads(message)
        event_type = data.get("e")
        log("WS event:", event_type)

        # first ALWAYS store raw (truth layer)
        append_jsonl("history_all.jsonl", data)

        # then split storage for cleaner overview
        if event_type == "ORDER_TRADE_UPDATE":
            append_jsonl("history_order_trade_update.jsonl", data)
        elif event_type == "ALGO_UPDATE":
            append_jsonl("history_algo_update.jsonl", data)
        elif event_type == "ACCOUNT_UPDATE":
            append_jsonl("history_account_update.jsonl", data)        

        # finally create and publish event
        log("EVENT FLOW: on_message/append_jsonl() done")

        # handle mark price explicitly
        if event_type == "markPriceUpdate":
            update_price(data["s"], data["p"])              # update internal price store
            if is_protection_active(): 
                publish(make_event(
                    event_type="MARK_PRICE_UPDATE",
                    payload={
                    "symbol": data["s"],
                    "current_price": float(data["p"],
                    "ts": data.get("E"))
                    },
                    strategy_id=None
                ))
            return

        if event_type != "markPriceUpdate"?
            publish(make_event(
                event_type=event_type,
                payload=data,
                strategy_id=None  # WS doesn't know strategy yet
            ))

        log("EVENT FLOW: on_message/publish(make_event() done")

    except Exception as e:
        log("on_message ERROR:", e)
        return

# --- log incoming WS messages as a new line to the specified file ---

def append_jsonl(path, obj):
    global msg_count
    try:
        with open(path, "a") as f:
            f.write(json.dumps(obj) + "\n")
            f.flush()  # push data from RAM to OS
            os.fsync(f.fileno())  # force OS to write to physical storage (slower but safer)
            msg_count += 1
            log("EVENT FLOW: append_jsonl() done")
    except Exception as e:
        print("append_JSONL WRITE ERROR:", e)

# --- daily at 21hrs check if json file is over 3k lines
# if so, create backup (with timestamped name into the archives) and
# --- to prevent the file from growing indefinitely, keep only the last 2k lines for further appending

def daily_maintenance():
    last_run_day = None
    while True:
        now = datetime.now(timezone.utc)
        today = now.date()

        if now.hour == 21 and last_run_day != today:
            trim_file_with_archive("history_order_trade_update.jsonl")
            trim_file_with_archive("history_account_update.jsonl")
            last_run_day = today

        time.sleep(60*60)  # check once per hour, maybe not at 21:00:00 sharp but 21:0something, which is enough, vs eg. checking 1x per minute all day long unnecessarily for a daily check

def trim_file_with_archive(path, max_lines=3000, archive_dir="archives"):
    if not os.path.exists(archive_dir):
        os.makedirs(archive_dir)

    tmp_file = path + ".tmp"

    try:
        with open(path, "r") as f:
            lines = f.readlines()

            if len(lines) > max_lines:
                # first backup the full file with a timestamped name in the archive_dir
                ts = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H%M")
                archive_path = os.path.join(archive_dir, f"{ts}_{os.path.basename(path)}")
                shutil.copy2(path, archive_path)

                # then trim and keep only the last max_lines lines, [-max_lines:] negative index counts from the end
                lines = lines[-KEEP_LINES:]

                with open(tmp_file, "w") as f:
                    f.writelines(lines)

                # finally: atomic swap
                os.replace(tmp_file, path)

                log(f"Balances JSONL trimmed to {KEEP_LINES} lines. Archive: {archive_path}")
                return True

    except Exception as e:
        log("Balances JSONL trimming ERROR:", e)

        if os.path.exists(tmp_file):
            os.remove(tmp_file)

    return False

# --- to-log in different ws events ---

def on_error(ws, error):
    log("WS ERROR:", error)

def on_close(ws, close_status_code, close_msg):
    log("WS CLOSED:", close_status_code, close_msg)

def on_open(ws):
    log("WS CONNECTED")



prices = {}

def update_price(symbol, price):
    prices[symbol] = float(price)

def get_price(symbol):
    return prices.get(symbol)


# --- main loop (durable connection) ---

def run_ws():
    from event_queue import start_event_loop
    start_event_loop()

    threading.Thread(target=daily_maintenance, daemon=True).start()

    global ws_app

    while True:
        try:

            # below comes an endless loop, so before starting it, check if we wanted to stop it from outside, e.g. from ceo.py, for maintenance, debugging, etc.
            # usage: enter in the bash:
            # STOP = touch stop.flag
            # RESTART = rm stop.flag
            # MUST REMOVE FLAG BEFORE RESTARTING, otherwise the flag will stop the websocket from starting
            # after that: python WSManager.py

            if os.path.exists("stop.flag"):
                log("STOP FLAG DETECTED → shutting down websocket")
                break

            # if no flag, then start the websocket connection as normal, into infinity

            listen_key = get_listen_key()

            if not listen_key:
                log ("failed to get listenKey, retrying...")
                time.sleep(5)
                continue

            # start keepalive thread
            threading.Thread(
                target=keepalive_listen_key,
                args=(listen_key,),
                daemon=True
            ).start()

            ws_app = websocket.WebSocketApp(
                WS_BASE + listen_key,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
                on_open=on_open
            )

            #ws.on_open = on_open
            ws_app.run_forever(ping_interval=30, ping_timeout=10)  #, ping_payload="keepalive")

        except Exception as e:
            if os.path.exists("stop.flag"):
                log("STOP FLAG DETECTED → aborted ws reconnect loop")
                break

            log("WS RECONNECTING...", e)
            time.sleep(5)

if __name__ == "__main__":
    run_ws()

# 2315