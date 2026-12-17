# Architecture

How the pieces fit together, why they are built this way, and what happens when something breaks.

---

## 1. The big picture

```mermaid
flowchart LR
    Client([Client])

    subgraph App["Your machine"]
        API[FastAPI<br/>main.py]
        W[Worker<br/>consumer.py]
        ES[(Elasticsearch<br/>Docker)]
    end

    subgraph Cloud["Free cloud services"]
        PG[(Postgres<br/>Neon)]
        K[[Kafka topic: jobs<br/>Aiven]]
        DLQ[[Kafka topic: jobs-dlq]]
    end

    Client -->|create / update / delete| API
    Client -->|search| API
    API -->|1. save| PG
    API -->|2. job_id| K
    K -->|3. job_id| W
    W -->|4. read latest| PG
    W -->|5. index / delete| ES
    W -.->|failed job| DLQ
    API -->|search| ES
```

| Component | Role | File |
|---|---|---|
| **FastAPI** | HTTP API. Writes go to Postgres, searches go to Elasticsearch. | `main.py`, `jobs/router.py` |
| **Postgres** | **Source of truth.** The real data lives only here. | `database.py`, `jobs/model.py` |
| **Kafka `jobs` topic** | A queue of "this job changed" messages. | `kafka_config.py`, `jobs/events.py` |
| **Worker** | Reads the queue and copies jobs into Elasticsearch. | `consumer.py` |
| **Elasticsearch** | A **search copy** of the jobs. Can always be rebuilt from Postgres. | `elasticsearch_config.py`, `jobs/search_service.py` |
| **Kafka `jobs-dlq` topic** | "Failed box" for jobs that could not be indexed. | `consumer.py` |

---

## 2. Write path: creating or updating a job

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant P as Postgres
    participant K as Kafka (jobs)
    participant W as Worker
    participant E as Elasticsearch

    C->>A: POST /jobs
    A->>P: INSERT job
    P-->>A: saved
    A->>K: {"job_id": "job_abc"} (key = job_abc)
    K-->>A: received
    A-->>C: 201 Created

    Note over K,W: a moment later, in the background
    K->>W: {"job_id": "job_abc"}
    W->>P: SELECT job_abc
    P-->>W: latest data
    W->>E: index job_abc
    E-->>W: ok
    W->>K: commit offset ("done")
```

The client gets its answer as soon as Postgres and Kafka have the data. It does **not** wait for
Elasticsearch, so a slow or broken Elasticsearch never slows down or breaks writes.

**Delete** uses the same path. The worker can't find the job in Postgres, so it deletes it
from Elasticsearch.

## 3. Read path

| Endpoint | Reads from | Why |
|---|---|---|
| `GET /jobs/{id}`, `GET /jobs/` | Postgres | Always correct and up to date |
| `GET /jobs/search` | Elasticsearch | Fast, ranked, typo-tolerant |

---

## 4. Design decisions

### Postgres is the source of truth
Elasticsearch is not a database you trust with your only copy. If its index is lost, it can be
rebuilt by sending every job ID through Kafka again.

### Only the job ID goes through Kafka
The worker always reads the latest row from Postgres. This makes every message:
- **Idempotent:** processing it twice gives the same result.
- **Never stale:** an old message still produces the current data.
- **Small:** one ID, no matter how big the job is.

### The job ID is the message key
Kafka sends messages with the same key to the same partition, and one partition is read by one
worker in order. So updates to one job are never applied out of order.

### Commit after the work, not before
`enable.auto.commit` is off. The worker tells Kafka "done" only after the job is in Elasticsearch
or in the DLQ. If the worker crashes halfway, Kafka sends the message again (**at-least-once delivery**).
That is safe because of idempotency.

### Two kinds of failure, two different reactions

```mermaid
flowchart TD
    M[Message: job_id] --> S{Sync to<br/>Elasticsearch}
    S -->|ok| D[Commit offset]
    S -->|TransportError:<br/>Elasticsearch down| Wt[Wait 10 s] --> S
    S -->|Other error:<br/>bad data etc.| R{Retried<br/>2 times?}
    R -->|no| Wr[Wait 2 s] --> S
    R -->|yes| Q[Send to jobs-dlq] --> D
```

| Failure | Reaction | Why |
|---|---|---|
| **Elasticsearch down** | Retry the same job every 10 s, forever | Every job would fail right now, so moving on would only fill the DLQ. Later jobs wait safely in Kafka. |
| **Problem with one job** | Retry 2 times, then DLQ | Retrying won't fix bad data. Parking it lets all the other jobs continue. |

### Scaling the worker
Run more copies of `consumer.py`. They share the `jobs-indexer` consumer group, and Kafka splits
the partitions between them. You can have at most one active worker per partition.

---

## 5. Consistency

- **Postgres reads** are always up to date.
- **Search** is *eventually consistent*: a change appears after the worker picks it up and
  Elasticsearch refreshes (about 1 s). If Elasticsearch is down, search shows old data until it
  is back and the worker catches up.

---

## 6. Known gaps

| Gap | What can go wrong | Possible fix |
|---|---|---|
| **Dual write** | The API saves to Postgres and then publishes to Kafka. If Kafka is down at that moment, the job never reaches search. | **Outbox pattern:** save the event in a Postgres table in the same transaction and publish it from there. |
| **No backfill** | Jobs saved before the worker was running are not indexed. | A one-time script that publishes every job ID. |
| **DLQ is manual** | Nothing replays the DLQ automatically. | Fix the cause, then send the IDs back to `jobs`. |
| **No auth on Elasticsearch** | Fine for local use only. | Enable `xpack.security` before exposing it. |

---

## 7. Where everything runs (this experiment)

| Component | Hosting | Cost |
|---|---|---|
| API, worker | Local Python | Free |
| Elasticsearch 9.6 | Local Docker (`docker-compose.yml`) | Free (Basic license) |
| Postgres 18 | Neon, AWS us-east-2 | Free tier |
| Kafka | Aiven | Free tier |

Performance of this setup: [EVALUATION.md](EVALUATION.md).
