# Integration Troubleshooting Runbook

Generalised, vendor-neutral checks for Kafka / Kafka Connect style pipelines.
(Written from public documentation and lab practice - no employer-internal
systems, schemas or procedures.)

## 1. Consumer lag keeps growing
- Check: is the consumer alive? `kafka-consumer-groups --describe` (lag per partition).
- One hot partition? Key skew (e.g. one huge customer) - re-key or add partitions.
- Slow downstream (DB writes)? Batch, add indexes, check sink task errors.
- Fix pattern: scale consumers up to partition count; never beyond (idle members).

## 2. Connector task FAILED
- Read the first exception in the Connect worker log / `GET /connectors/{name}/status`.
- Common causes: bad config key, unreachable DB, schema mismatch, missing converter.
- Restart only the failed task first; fix config, then restart the connector.

## 3. Poison message blocks a partition
- Symptom: offset stuck, same record retried forever.
- Fix: `errors.tolerance=all` + dead-letter queue topic; validate schema at
  the consumer edge (this lab does exactly that); alert on DLQ depth > 0.

## 4. Duplicates after restart
- Expected with at-least-once delivery. Make processing idempotent:
  dedupe/upsert on a stable key (`event_id`) - see `src/consumer.py`.

## 5. Schema / deserialization errors
- Producer changed a field type or dropped a required field.
- Fix: backward-compatible changes only; validate against the contract in CI.

## 6. Rebalancing storms
- Consumer processing longer than `max.poll.interval.ms`, or GC pauses.
- Fix: smaller batches, async processing, tune session/poll timeouts.

## 7. "No brokers available"
- `advertised.listeners` wrong for the client network (classic Docker issue),
  DNS, or firewall. Verify from the client's network namespace, not the broker's.
