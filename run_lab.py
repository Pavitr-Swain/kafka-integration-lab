#!/usr/bin/env python3
"""Run the whole lab in simulation mode: python3 run_lab.py
Produces sample events -> consumer validates/dedupes/DLQs -> prints stats + lag."""
import json
from src.broker import SimBroker
from src.producer import sample_events, produce_all
from src.consumer import OrderConsumer
def main():
    broker=SimBroker(partitions=3)
    produce_all(broker,sample_events())
    consumer=OrderConsumer(broker); stats=consumer.run_once()
    result={"sample_data":True,"stats":stats,"revenue_inr":consumer.revenue_inr(),
            "consumer_lag_after":broker.lag("orders","order-service"),
            "dlq_depth":sum(len(v) for v in broker.topics.get("orders.dlq",{}).values())}
    print(json.dumps(result,indent=2)); return result
if __name__=="__main__": main()
