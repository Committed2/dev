 


            trader.cancel_remainder(order)

    current_price = trader.get_latest_price(order["symbol"])    # for SL





     if is_price_near_sl(current_price, sl_price, buffer):
        trader.place_market_exit(order, qty)            # too close => market order
    else:
        trader.place_stop_order(order, qty, sl_price)   # safe distance => limit order = conditional = algo endpoint



        trader.cancel_all_sl_orders(order)	        # “all” is all that belong to this strategy-family, in trader´s function() restricted
        trader.place_market_exit(order, missing)



def place_market_exit(order, qty):
    # reduce-only market order
    pass


def place_stop_order(order, qty, sl_price):
    # conditional STOP order
    pass





def cancel_remainder(order):
    pass

# DRAFT - to above cancel_remainder, the update of upsertOR will be necessary - sg.like this:
#if order_obj["action"] == "CANCEL":
 #   parent = state[strategy_id]
#
 #   for o in parent["orders"].values():
  #      if o["action"] == "ENTRY":
   #         o["cancelling_remainder"] = False




def cancel_all_sl_orders(order):
    strategy_id = order["strategy_id"]  # DRAFT - CANCEL ONLY THAT ARE STILL ALIVE - TO AVOID EXCHANGE-REJECTION
    strat = state.get(strategy_id)
    if not strat:
        return
    for o in strat["orders"].values():
        client_id = o["clientOrderId"]
        if "SL" in client_id and o["status"] in ["NEW", "PARTIALLY_FILLED"]:
            cancel_order(o)


def get_latest_price(symbol):
    # from cache (updated by WS)
    return 0


# 1650