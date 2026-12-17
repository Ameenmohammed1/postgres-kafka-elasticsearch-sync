# Job Search with Postgres, Kafka and Elasticsearch

A small, readable experiment that shows how to add fast, typo-tolerant search to an
app without slowing down its writes.

- **Postgres** is the source of truth. Every job is saved there first.
- **Kafka** carries a tiny message (`{"job_id": ...}`) every time a job changes.
- **A worker** reads that message, loads the job from Postgres and saves it in **Elasticsearch**.
- **Elasticsearch** answers the search requests.

The whole setup runs on free tiers: Neon (Postgres), Aiven (Kafka), and Elasticsearch in Docker on your own machine.

> This is a learning project, not a production template. The code is kept short and
> commented so a beginner can read all of it in one sitting.

---

## Architecture

```mermaid
flowchart LR
    Client -->|POST / PUT / DELETE /jobs| API[FastAPI]
    API -->|1. save job| PG[(Postgres<br/>source of truth)]
    API -->|2. send job_id| K[[Kafka topic: jobs]]
    K -->|3. read job_id| W[Worker<br/>consumer.py]
    W -->|4. load latest job| PG
    W -->|5. index or delete| ES[(Elasticsearch)]
    W -.->|bad job after 2 retries| DLQ[[Kafka topic: jobs-dlq]]
    Client -->|GET /jobs/search| API
    API -->|search| ES
```

More detail, sequence diagrams and design decisions: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

### Why only the job ID goes through Kafka

The worker always reads the **latest** row from Postgres, so:

- Processing the same message twice is harmless (it writes the same data again).
- A delete needs no special message: if the job is gone from Postgres, the worker removes it from Elasticsearch.
- Messages are small, and nothing in Kafka can go stale.

The job ID is also the Kafka **message key**, so every change to one job lands on the
same partition and is processed in order.

### What happens when something fails

| Situation | What the worker does |
|---|---|
| Elasticsearch is down (connection error, timeout) | Waits 10 s and retries the **same** job, until Elasticsearch is back. Later jobs wait safely in Kafka. Nothing is lost. |
| Any other error (for example bad data) | Retries 2 times. If it still fails, sends the job ID and the error to the `jobs-dlq` topic and moves on, so one bad job does not block the rest. |
| Worker crashes mid-job | The Kafka offset is committed only **after** a job is handled, so the message is delivered again on restart. |
| Kafka is down when the API saves a job | ⚠️ Not handled yet: the job is saved in Postgres but never reaches search. See [Limitations](#limitations). |

---

## Project structure

```
main.py                  FastAPI app (entry point)
database.py              Postgres connection
elasticsearch_config.py  Elasticsearch connection + index mapping
kafka_config.py          Kafka connection settings and topic names
consumer.py              Worker: Kafka -> Postgres -> Elasticsearch
jobs/
  model.py               "jobs" table
  schema.py              Request / response shapes
  router.py              HTTP endpoints
  service.py             Save to Postgres, then publish to Kafka
  events.py              Kafka producer
  search_service.py      Index, delete and search in Elasticsearch
benchmarks/
  benchmark.py           Postgres vs Elasticsearch benchmark
  results.json           Results of the last run
docs/
  ARCHITECTURE.md        Design, diagrams and decisions
  EVALUATION.md          Full evaluation and study notes
docker-compose.yml       Local Elasticsearch
```

---

## Getting started

### 1. Requirements

- Python 3.12+
- Docker Desktop
- A free Postgres database (for example [Neon](https://neon.tech))
- A free Kafka service (for example [Aiven](https://aiven.io)) with two topics: `jobs` and `jobs-dlq`

### 2. Install

```bash
python -m venv venv
venv\Scripts\activate          # Windows
# source venv/bin/activate     # macOS / Linux
pip install -r requirements.txt
```

### 3. Configure

```bash
copy .env.example .env         # Windows
# cp .env.example .env         # macOS / Linux
```

Fill in your own values. For Aiven, download the CA certificate from the service
overview page and save it as `certs/kafka-ca.pem`.

### 4. Start Elasticsearch

```bash
docker compose up -d
```

Open http://127.0.0.1:9200. You should see a JSON response with `"number" : "9.6.0"`.

### 5. Run the API and the worker (two terminals)

```bash
uvicorn main:app --reload
```

```bash
python consumer.py
```

API docs: http://127.0.0.1:8000/docs

---

## API

| Method | Path | What it does |
|---|---|---|
| `POST` | `/jobs/` | Create a job |
| `GET` | `/jobs/` | List all jobs (from Postgres) |
| `GET` | `/jobs/{job_id}` | Get one job (from Postgres) |
| `PUT` | `/jobs/{job_id}` | Update a job |
| `DELETE` | `/jobs/{job_id}` | Delete a job |
| `GET` | `/jobs/search` | Search (from Elasticsearch) |

Search parameters: `q`, `location`, `min_salary`, `max_salary`, `page`, `limit`.

```bash
curl "http://127.0.0.1:8000/jobs/search?q=pyhton%20develper&location=Kochi&min_salary=50000"
```

Note the typo: Elasticsearch still finds "Python Developer".

---

## Running the benchmark

```bash
python -m benchmarks.benchmark --rows 50000 --runs 20
```

It loads fake jobs into a **separate** table (`jobs_bench`) and index (`jobs_bench`),
runs the same searches on Postgres and Elasticsearch, and deletes both at the end.
Your real data is not touched.

---

## Results (50,000 jobs)

Postgres on Neon free tier (us-east-2), Elasticsearch 9.6 in local Docker. Full study: [docs/EVALUATION.md](docs/EVALUATION.md).

| Search | Postgres `ILIKE` | Postgres full-text (GIN) | Elasticsearch |
|---|---|---|---|
| `python developer`: time inside the database | 74.6 ms | **9.3 ms** | 17 ms |
| `python developer`: total time a user waits | 1,658 ms | 1,631 ms | **25 ms** |
| `pyhton develper` (typo): results | **0** | **0** | **37,700**, best match first |
| Kochi + salary 50k–100k: time inside the database | — | 1.1 ms (B-tree) | 3 ms |
| Storage | 73 MB with search indexes | | **12 MB** |
| New job searchable after | immediately | | ~1 s |

**Key takeaways**

1. At 50k rows, well-indexed Postgres full-text search is as fast as Elasticsearch inside the database. Elasticsearch wins on **features**: typo tolerance, relevance ranking across fields, and compact storage.
2. On free tiers, **where your database runs matters more than which database you use**. Neon in the US added ~1.4 s to every request from India.
3. On Windows, use `127.0.0.1` instead of `localhost` for Elasticsearch: 48 ms → 4 ms per search.

---

## Limitations

- **Lost events:** if Kafka is down when a job is saved, the job is in Postgres but never reaches search. The fix is the [outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html).
- **Eventual consistency:** a new job appears in search about 1 second after it is saved.
- **No backfill:** jobs saved before the worker was running are not indexed automatically.
- **Local only:** Elasticsearch runs without a password. Don't expose port 9200 to the internet.

## Contributing

Issues and pull requests are welcome. Please keep the code short and commented: the goal is
that a beginner can understand every file.

## License

[MIT](LICENSE)
