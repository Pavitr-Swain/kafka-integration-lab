# Kafka Integration Lab

A hands-on lab for the integration patterns behind event-driven data
pipelines: keyed partitioning, consumer groups, offset commits, consumer
lag, schema validation, idempotent processing and dead-letter queues.

**Live demo:** https://kafka-integration-lab-demo.vercel.app — run a batch
in the browser (produce -> validate -> idempotent consume -> DLQ, lag back
to 0). The hosted demo is a serverless *simulation of pipeline semantics*,
not a live broker. Runs **without a broker** in simulation mode (in-memory
Kafka-style broker, fully unit-tested), and ships `docker-compose.yml` +
Kafka Connect connector configs for real Kafka.

> Sample data only. Personal project by
> [Pavitr Kumar Swain](https://github.com/Pavitr-Swain) - generalised
> patterns from public docs; no employer systems or data.

## Architecture

```mermaid
flowchart LR
  P[Producer<br/>key = customer_id] --> T[(Topic: orders<br/>3 partitions)]
  T --> C{Consumer group<br/>order-service}
  C -- valid + new --> S[(Processed store<br/>idempotent by event_id)]
  C -- duplicate --> D[Skipped safely]
  C -- invalid --> Q[(orders.dlq<br/>with error reasons)]
  K[Kafka Connect<br/>JDBC sink config] --> DB[(PostgreSQL)]
  T -.-> K
```

## Run it

```bash
python3 run_lab.py        # simulation: produce -> consume -> DLQ/dedupe stats
pip install pytest && pytest -q
docker compose up -d      # optional: real Kafka + PostgreSQL
```

Sample run: 60 processed, 4 poison messages routed to DLQ with reasons,
1 duplicate safely skipped, consumer lag back to 0.

## What's inside

```
src/broker.py     topics/partitions/offsets/consumer-group simulation
src/producer.py   keyed sample producer (incl. poison + duplicate events)
src/schema.py     event contract validation
src/consumer.py   validation + idempotency + DLQ + offset commits
connectors/       Kafka Connect JDBC sink & file source configs (DLQ enabled)
RUNBOOK.md        troubleshooting: lag, failed tasks, poison messages,
                  duplicates, schema errors, rebalancing, listeners
demo/             hosted live demo (UI + /api/health + /api/run serverless)
tests/            pytest suite incl. crash-before-commit redelivery + demo API
```

## Key ideas demonstrated

- **Ordering where it matters**: key by `customer_id` -> same partition.
- **At-least-once + idempotency** beats pretending exactly-once is free.
- **DLQ over blocking**: one bad record must never stall a partition.
- **Commit after handling**, and lag as the health signal.
