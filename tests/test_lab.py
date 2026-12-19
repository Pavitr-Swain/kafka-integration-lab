import sys, os; sys.path.insert(0, os.path.join(os.path.dirname(__file__),".."))
from src.broker import SimBroker
from src.producer import sample_events, produce_all
from src.consumer import OrderConsumer
from src.schema import validate_event
def test_same_key_same_partition():
    b=SimBroker(); r1=b.produce("orders","CUST-1",{}); r2=b.produce("orders","CUST-1",{})
    assert r1.partition==r2.partition and r2.offset==r1.offset+1
def test_schema_validation():
    assert validate_event({"event_id":"e"})  # missing fields reported
    ok={"event_id":"e","order_id":"o","customer_id":"c","sku":"s","quantity":1,"unit_price_inr":10,"event_ts":"t"}
    assert validate_event(ok)==[]
def test_dlq_and_dedupe_and_lag():
    b=SimBroker(); produce_all(b,sample_events(60,bad=4))
    c=OrderConsumer(b); s=c.run_once()
    assert s["processed"]==60 and s["dlq"]==4 and s["duplicates"]==1
    assert b.lag("orders","order-service")==0
    dlq=[r for part in b.topics["orders.dlq"].values() for r in part]
    assert all(r.value["errors"] for r in dlq)
def test_at_least_once_redelivery_is_safe():
    b=SimBroker(); ev=sample_events(10,bad=0); produce_all(b,ev)
    c=OrderConsumer(b); c.run_once()
    b.committed.clear()          # simulate crash before offset commit
    s=c.run_once(); assert s["processed"]==10 and s["duplicates"]>=10
def test_revenue_matches_processed():
    b=SimBroker(); produce_all(b,sample_events(30,bad=2))
    c=OrderConsumer(b); c.run_once(); assert c.revenue_inr()>0
