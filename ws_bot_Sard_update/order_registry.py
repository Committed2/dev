#----------------------------------------------
# order_registry.py 
#----------------------------------------------


active_orders = {}  # key: orderKey -> order_obj

def all_active_orders_fast():
    return active_orders.values()

# DRAFT - This approach is currently not used # the idea was: to act fast 
# "we can optimize is_protection_active() performance, so it doesn’t scan all orders each tick."
# But then not calling this function() anywhere (yet)

#2242
