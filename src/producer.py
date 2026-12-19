"""Sample producer (SAMPLE DATA). Key = customer_id, so all events for one
customer land on the same partition and stay ordered."""
import random
def sample_events(n=60,seed=7,bad=4):
    rng=random.Random(seed); out=[]
    for i in range(n):
        out.append({"event_id":f"evt-{i:04d}","order_id":f"ORD-{20000+i}",
          "customer_id":f"CUST-{rng.randint(1,15):04d}","sku":rng.choice(["SKU-100","SKU-101","SKU-102"]),
          "quantity":rng.randint(1,3),"unit_price_inr":rng.choice([499,799,1899]),
          "event_ts":"2026-01-10T10:00:00+00:00"})
    for j in range(bad):  # poison messages for the DLQ path
        e=dict(out[j]); e["event_id"]=f"evt-bad-{j}"; e["quantity"]=-1; out.append(e)
    out.append(dict(out[0]))  # duplicate delivery
    return out
def produce_all(broker,events,topic="orders"):
    return [broker.produce(topic,e.get("customer_id"),e) for e in events]
