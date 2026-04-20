#----------------------------------------------
# protection_registry.py 
#----------------------------------------------

import time

# active_protection for Entry positions before finalisation
# if active_protection on, then ws pricefeed is being published and evaluated for SL-buffer and Emergency evaluation 

def is_protection_active():
    from ceo import all_active_orders  # local import avoids circular

    now = time.time()
    for order in all_active_orders():
        if now < order.get("protection_until", 0):
            return True         # DRAFT - why fallback time 0??
    return False

#2130