"""Consumer with the three behaviours that matter in production:
schema validation, idempotent processing (dedupe by event_id), and a
dead-letter queue (DLQ) so one poison message never blocks a partition."""
from .schema import validate_event
class OrderConsumer:
    def __init__(self,broker,group="order-service",topic="orders",dlq_topic="orders.dlq"):
        self.broker,self.group,self.topic,self.dlq=broker,group,topic,dlq_topic
        self.processed={}; self.stats={"processed":0,"duplicates":0,"dlq":0}
    def run_once(self,max_records=1000):
        for rec in self.broker.poll(self.topic,self.group,max_records):
            errors=validate_event(rec.value)
            if errors:
                self.broker.produce(self.dlq,rec.key,
                    {"original":rec.value,"errors":errors,"source_partition":rec.partition,"source_offset":rec.offset})
                self.stats["dlq"]+=1
            elif rec.value["event_id"] in self.processed:
                self.stats["duplicates"]+=1   # at-least-once redelivery: safe no-op
            else:
                self.processed[rec.value["event_id"]]=rec.value; self.stats["processed"]+=1
            self.broker.commit(self.group,rec)  # commit only after handling
        return dict(self.stats)
    def revenue_inr(self):
        return round(sum(e["quantity"]*e["unit_price_inr"] for e in self.processed.values()),2)
