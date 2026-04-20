#----------------------------------------------
# event_queue.py 
#----------------------------------------------


import asyncio
import time
import threading

EVENT_LOOP = None
LOG = "EVENT_QUEUE"

def log(*args):
    print(f"[{LOG}]", *args)


_event_queue: asyncio.Queue = asyncio.Queue()


def make_event(event_type: str, payload: dict, strategy_id=None):
    log("EVENT FLOW: make_event() done")
    return {
        "type": event_type,
        "ts": time.time(),
        "strategy_id": strategy_id,
        "payload": payload
    }


def publish(event: dict):
    global EVENT_LOOP

    if EVENT_LOOP is None:
        log("ERROR: EVENT LOOP NOT INITIALIZED")
        return

    try:
        asyncio.run_coroutine_threadsafe(
            _event_queue.put(event),
            EVENT_LOOP
        )
        log("EVENT FLOW: publish() done")

    except Exception as e:
        log("PUBLISH ERROR:", e)


async def consume():
    log("Event consumer started")

    while True:
        event = await _event_queue.get()
        try:
            await handle_event(event)
        except Exception as e:
            log("EVENT HANDLING ERROR:", e, event)


async def handle_event(event: dict):
    if "type" not in event:
        log("INVALID EVENT:", event)
        return

    log("handling", event["type"], "event for strategy:", event.get("strategy_id"))

    from balances_ws import reduce_event
    reduce_event(event)

    from ceo import on_event
    await on_event(event)


def start_event_loop():
    def _run():
        global EVENT_LOOP

        loop = asyncio.new_event_loop()
        EVENT_LOOP = loop
        asyncio.set_event_loop(loop)

        log("Loop thread started")
        loop.run_until_complete(consume())

    threading.Thread(target=_run, daemon=True).start()


#1651