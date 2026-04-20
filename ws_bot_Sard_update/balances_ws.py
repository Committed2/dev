

#----------------------------------------------
# balances_ws.py 
#----------------------------------------------
 

from ctypes.wintypes import LONG
from datetime import timezone
from datetime import datetime, timezone, timedelta
import time
import threading
import json

from event_scheduler import schedule_order_lifecycle
from order_registry import active_orders

LOG = "Balances_ws"

def log(*args):
    print(f"[{LOG}]", *args)

# the balances_ws_snapshot will hold the latest position info for each symbol, updated via the websocket
# to be adjusted via REST-API after downtime, broken connection, etc.,
# WSManager.py will call update_position() or update_order() whenever it gets an ACCOUNT_UPDATE or ORDER_TRADE_UPDATE event

balances_ws_snapshot = {}

def parse_account_update(msg):
    try:
        positions = msg["a"]["P"]
        for p in positions:
            symbol = p["s"]
            size = float(p["pa"])
            side = p["ps"]  # BUY, SELL, or FLAT

            balances_ws_snapshot[(symbol, side)] = {
                "size": size,
                "entry": float(p["ep"]),
                "side": side,
                "updated": time.time()
            }

        log("EVENT FLOW: parse_account_update() done")

    except Exception as e:
        log("update_position ERROR:", e)


# ceo.py will call this for info
def get_position(symbol, side):
    return balances_ws_snapshot.get((symbol, side))
    # deliberately no default to flat, in order to distinguish between "no info" vs "flat"


# GLOBAL DATABASES
state = {}      # strategy_id → { orders: {order_key: order_obj} }
id_index = {}   # any_id → order_obj
pending = {}    # any_id → [events]
latest_prices = {}

lock = threading.Lock()


# HELPERS
def update_price(symbol, price):
    latest_prices[symbol] = price

def get_price(symbol):
    return latest_prices.get(symbol)


def valid(x):
    return x not in [None, "", 0, "0"]


def extract_ids_from_event(data):
    ids = set()
    o = data.get("o", {})

    for k in ["c", "i", "ai", "caid", "aid"]:
        v = o.get(k)
        if v:
            ids.add(str(v))

    log(f"EVENT FLOW: extract_ids_from_event() done, returning {ids}")
    return ids


def extract_ids_from_order(order):
    ids = set()

    for k in ["clientOrderId", "orderId", "ai", "caid", "aid"]:
        v = order.get(k)
        if v:
            ids.add(str(v))

    log(f"EVENT FLOW: extract_ids_from_order() done, returning {ids}")
    return ids


def register_ids(order):
    for _id in extract_ids_from_order(order):
        if valid(_id):
            id_index[_id] = order

    log("EVENT FLOW: register_ids() done")


def find_order_by_ids(ids):
    for _id in ids:
        if _id in id_index:
            return id_index[_id]

    log("EVENT FLOW: register_ids() done, returning id_index[_id]")
    return None


PENDING_FILE = "pending.jsonl"


def add_pending(ids, data):
    for _id in ids:
        pending.setdefault(_id, []).append(data)

    with open(PENDING_FILE, "a") as f:
        f.write(json.dumps(data) + "\n")

    log("EVENT FLOW: add_pending() done")


def collect_pending(ids):
    events = []
    used_keys = set()

    for _id in ids:
        if _id in pending:
            events.extend(pending[_id])
            used_keys.add(_id)

    for k in used_keys:
        del pending[k]

    log("EVENT FLOW: collect_pending() done, returning events")
    return events


def upsert_order_response(response, strategy_id, action):
    with lock:
        # --- UPSERT ENTRY ORDERS
        # note: ALWAYS use .get() for external data: feed may miss fields and crash the system! But, without data we MUST receive, better crash, than disguise!
        # fields/flags owned by the own system (not by the exchange) are safe to set up with default values (eg. 0.0, False)
        order_obj = {
            "strategy_id": strategy_id,
            "action": action,
            # --- IDs ---
            "clientOrderId": response.get("clientOrderId"),
            "orderId": response.get("orderId"),
            "caid": response.get("caid"),
            "aid": response.get("aid"),
            "ai": response.get("ai"),
            # --- exchange truth ---
            "status": response["status"],                       # exchange status
            "executedQty": float(response["executedQty"]),      # accumulated fills
            "origQty": float(response["origQty"]),              # original order size
            # DRAFT - check to which exec or orig we MUST have an init Zero "guaranteed" for SL/emergency?
            # DRAFT – algo orders have other format for exec? and origQty? # init. Those fields as well!
            # --- SL tracking (STRICT initial values) ---
            "sl_price": None,       # DRAFT – initialize with Entry – must have, if not, calculate??
            "sl_buffer": None,      # DRAFT - HERE FALLBACK OR FIX % IS NEEDED !!! NOT ZERO !!! # never update
            # IN EMERGENCY: WORKFLOW: CX ALL SLX AND EMERGENCY EXIT FULL FILLED AMOUNT => NEED TO TRIGGER BEFORE THE SLs would !!
            "sl_covered_qty": 0.0,
            "sl_expected_qty": 0.0,     # DRAFT - check if this arg is currently used
            "sl_pending": False,
            # --- lifecycle flags ---
            "cancelling_remainder": False,
            "entry_finalized": False,
            "unfilledEntry_noPosition": False,
            "protection_until": 0,              # DRAFT - zero as init? Or time.time() to create the format properly, and then update if Entry only?
            # --- emergency ---
            "emergency_exit": False,
            "protection_mode": "NONE",                          # "NONE" | "SL" | "EMERGENCY"
            "emergency_sent_qty": 0.0,
            # --- misc ---
            "data": response,
            "updated": time.time()
        }
        
        # --- ENTRY-specific initialization ---
        if action == "ENTRY":
            order_obj["protection_until"] = time.time() + 120   # pricefeed via ws is getting event-published (for SL buffer and Emergency evaluation purposes) only during necessity (otherwise noise muted)
            # DRAFT - some of above parameters have to come in here, to ENTRY only!
        
        strat = state.setdefault(strategy_id, {"orders": {}})
        key = order_obj.get("clientOrderId") or order_obj.get("orderId")    # DRAFT - why get vs []?
        strat["orders"][key] = order_obj
        active_orders[key]   = order_obj

        log("EVENT FLOW: upsert_order_response/state.setdefault() done")

        register_ids(order_obj)
        log("EVENT FLOW: upsert_order_response/register_ids() done")

        clientOrderId = order_obj.get("clientOrderId")              # DRAFT - why get vs []?

        if strategy_id and clientOrderId and action == "ENTRY":
            schedule_order_lifecycle(strategy_id, clientOrderId)

        log("EVENT FLOW: upsert_order_response/schedule_order_lifecycle() done")

        # --- NOW CHECK IF OR ARRIVED AFTER OTU => LOOK FOR PENDING OTUs AND REPLAY THEM
        ids = extract_ids_from_order(order_obj)
        log("EVENT FLOW: upsert_order_response/extract_ids_from_order() done")

        events = collect_pending(ids)
        log("EVENT FLOW: upsert_order_response/collect_pending() done")

        if events:
            events.sort(key=lambda x: x.get("T", 0))
            for e in events:
                route_event(e, resolving_from_pending=True)


        # --- UPSERT STOPLOSS ORDERS
        client_id = order_obj["clientOrderId"]
        if "SL_EMERGENCY" in client_id:
            return          # no need to increase SL coverage, cos emergency exits the position = emergency reduces position, not protects it
            # DRAFT - disagree with above return - okay, no SLcoverage increase, but we still should book the OR, even if it is emergency 
        if "SL_EARLY" in client_id or "SL_FINAL" in client_id:
            # this is protective SL placed → increase coverage in state dbase
            sl_qty = float(order_obj["origQty"])
            strat = state[strategy_id]
            for o in strat["orders"].values():
                o["sl_covered_qty"] += sl_qty
                o["sl_pending"] = False



def upsert_order_trade_update(data, resolving_from_pending=False):
    with lock:

        ids = extract_ids_from_event(data)
        log("EVENT FLOW: upsert_order_trade_update/extract_ids_from_order() done")

        order = find_order_by_ids(ids)
        log("EVENT FLOW: upsert_order_trade_update/collect_pending() done")

        if not order:
            if not resolving_from_pending:
                add_pending(ids, data)
            return

        o = data["o"]

        new_qty = float(o["z"])
        old_qty = order["executedQty"]

        if new_qty < old_qty:
            return

        order["executedQty"] = new_qty
        order["status"] = o["X"]
        order["data"].update(o)
        order["updated"] = time.time()

        register_ids(order)
        log("EVENT FLOW: upsert_order_trade_update/register_ids() done")


def upsert_algo_update(data, resolving_from_pending=False):
    with lock:

        ids = extract_ids_from_event(data)
        log("EVENT FLOW: upsert_algo_update/extract_ids_from_order() done")

        order = find_order_by_ids(ids)
        log("EVENT FLOW: upsert_algo_update/find_order_by_ids() done")

        if not order:
            if not resolving_from_pending:
                add_pending(ids, data)
                log("EVENT FLOW: upsert_algo_update/add_pending() done")
            return

        o = data["o"]

        new_qty = float(o["aq"])
        old_qty = float(order["executedQty"])

        if new_qty < old_qty:
            return

        order["executedQty"] = new_qty
        order["status"] = o["X"]
        order["data"].update(o)
        order["updated"] = time.time()

        register_ids(order)
        log("EVENT FLOW: upsert_algo_update/register_ids() done")


def route_event(data, resolving_from_pending=False):
    event_type = data.get("e")

    if event_type == "ORDER_TRADE_UPDATE":
        upsert_order_trade_update(data, resolving_from_pending)

    elif event_type == "ALGO_UPDATE":
        upsert_algo_update(data, resolving_from_pending)

    elif event_type == "ACCOUNT_UPDATE":
        parse_account_update(data)

    log("EVENT FLOW: route_event() done")


def reduce_event(event: dict):
    log("EVENT FLOW: reduce_event() received event")

    data = event.get("payload", {})
    event_type = event.get("type")

    if event_type in ["ORDER_TRADE_UPDATE", "ALGO_UPDATE", "ACCOUNT_UPDATE"]:
        route_event(data)
    
    elif event_type == "ORDER_RESPONSE":
        upsert_order_response(
            response=data["response"],
            strategy_id=data["strategy_id"],
            action=data["action"]
        )

    #elif event_type == "MARK_PRICE_UPDATE" <= handled in WSManager

    log("EVENT FLOW: reduce_event() done")
    

    #0909