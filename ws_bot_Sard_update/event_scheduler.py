

#----------------------------------------------
# event_scheduler.py 
#----------------------------------------------


import asyncio
import time

from event_queue import publish, make_event

LOG = "EVENT_SCHEDULER"

def log(*args):
    print(f"[{LOG}]", *args)


def schedule_order_lifecycle(strategy_id: str, clientOrderId: str):

    publish_later(
        delay=15,
        event=make_event(
            "TIMER_SL_EARLY",
            {"entryClientOrderId": clientOrderId, "timer_type": "SL_EARLY"},
            strategy_id
        )
    )

    publish_later(
        delay=100,
        event=make_event(
            "TIMER_SL_FINAL",
            {"entryClientOrderId": clientOrderId, "timer_type": "SL_FINAL"},
            strategy_id
        )
    )

    log(f"End of scheduled lifecycle timers for {clientOrderId}")


def publish_later(delay: float, event: dict):
    try:
        loop = asyncio.get_event_loop()

        if loop.is_running():
            asyncio.create_task(_delayed_event(delay, event))
        else:
            asyncio.run(_delayed_event(delay, event))

    except Exception as e:
        log("SCHEDULER ERROR:", e)


async def _delayed_event(delay: float, event: dict):
    await asyncio.sleep(delay)
    publish(event)
    log("EVENT FLOW: _delayed_event/publish() done")


#1652