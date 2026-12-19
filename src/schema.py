"""Schema validation for order events (the contract producers must honour)."""
REQUIRED={"event_id":str,"order_id":str,"customer_id":str,"sku":str,
          "quantity":int,"unit_price_inr":(int,float),"event_ts":str}
def validate_event(e):
    errors=[]
    if not isinstance(e,dict): return ["not_an_object"]
    for f,t in REQUIRED.items():
        if f not in e or e[f] in (None,""): errors.append(f"missing:{f}")
        elif not isinstance(e[f],t) or isinstance(e[f],bool): errors.append(f"type:{f}")
    if isinstance(e.get("quantity"),int) and e["quantity"]<=0: errors.append("invalid:quantity<=0")
    return errors
