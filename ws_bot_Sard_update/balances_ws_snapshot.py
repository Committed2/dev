

#----------------------------------------------
# balances_ws_snapshot.py 
#----------------------------------------------

# currently not in use # plan is to use for Account Update (AU) ws feed 

AU is:

NOT required for SL logic
BUT CRITICAL for:
reconciliation
recovery after downtime
sanity checks


# --- ACCOUNT UPDATE (optional, for reconciliation only) ---
on ACCOUNT_UPDATE:
    update position snapshot

#1650