# Evaluation: Postgres search vs Elasticsearch, on free tiers

This document is the "study" part of the experiment. It explains what was measured,
how, what the numbers mean, and what I learned about Elasticsearch along the way.

Raw numbers: [`benchmarks/results.json`](../benchmarks/results.json).
Reproduce them with `python -m benchmarks.benchmark --rows 50000 --runs 20`.

---

## 1. Questions

1. Is Elasticsearch actually faster than Postgres for job search?
2. Does it find **better** results, for example with typos?
3. What does it cost: storage, write speed, delay before new data is searchable?
4. Does the Kafka worker keep search correct when Elasticsearch fails?
5. What do free tiers do to all of this?

---

## 2. Setup

| Part | Where it runs | Tier |
|---|---|---|
| API + worker + benchmark | Windows 11 laptop, 31 GB RAM, Python 3.14 | — |
| Postgres 18 | Neon, region **AWS us-east-2 (Ohio)** | Free |
| Elasticsearch 9.6.0 | Docker on the same laptop, 1 GB heap, single node | Free (Basic license) |
| Kafka | Aiven | Free |

**Data:** 50,000 generated jobs (25 titles, 40 skills, 50 companies, 14 cities, salaries 20k–300k,
5-sentence descriptions). Same data in both systems.

**Postgres was given a fair chance.** Besides the naive `ILIKE '%word%'`, it also got:
- a full-text search column (`tsvector`, weighted title > skills > description) with a **GIN index**,
- a **trigram** index (`pg_trgm`) on the title for typo tolerance,
- a **B-tree** index on `(lower(location), salary)` for filters.

**Elasticsearch** used the app's real search code (`jobs/search_service.py`): `multi_match`
over title^5, skills^3, description^2, company, location, with `fuzziness: AUTO`.

Each search ran 20 times. Two times are reported:
- **p50 / p95 total**: what a user of this app would feel (network included).
- **server**: time spent inside the database only (`EXPLAIN ANALYZE` for Postgres, `took` for Elasticsearch).

---

## 3. Results

### 3.1 Network: the biggest factor

| Measurement | p50 |
|---|---|
| Postgres `SELECT 1`, one network round trip (Neon, us-east-2) | **330 ms** |
| Postgres `SELECT 1` the way the app does it (pool checkout + pre-ping + query + rollback) | **1,385 ms** |
| Elasticsearch ping (local Docker) | 2.5 ms |

From India, Neon in Ohio is about 330 ms away, and the app makes about **4 round trips per request**.
So any Postgres-backed request costs ~1.4 s before Postgres does any work.

### 3.2 Search speed (50,000 jobs)

| Search | Postgres method | Postgres total p50 | Postgres server | Elasticsearch total p50 | Elasticsearch server |
|---|---|---|---|---|---|
| `python developer` | ILIKE | 1,658 ms | 74.6 ms | **25 ms** | 17 ms |
| | Full-text + GIN | 1,631 ms | **9.3 ms** | | |
| | Trigram | 1,732 ms | 91.5 ms | | |
| `pyhton develper` (typo) | ILIKE | 1,743 ms | 75.0 ms | **20 ms** | 16 ms |
| | Full-text + GIN | 1,631 ms | 0.05 ms | | |
| | Trigram | 1,690 ms | 68.3 ms | | |
| `kafka elasticsearch` | ILIKE | 1,627 ms | 72.6 ms | **18 ms** | 16 ms |
| | Full-text + GIN | 1,639 ms | **1.6 ms** | | |
| Kochi + salary 50k–100k | B-tree | 1,604 ms | **1.1 ms** | **8 ms** | 3 ms |

### 3.3 Search quality

| Search | ILIKE | Postgres full-text | Trigram | Elasticsearch |
|---|---|---|---|---|
| `python developer` | 9,776 hits, top result "React Developer" ❌ | 7,986, top = Python Developer ✅ | 21,933, top = Python Developer ✅ | 37,700, top = Python Developer ✅ |
| `pyhton develper` (typo) | **0** ❌ | **0** ❌ | 7,942 ✅ | 37,700, top = Python Developer ✅ |
| `kafka elasticsearch` | 6,125 (only matched "kafka") | 696 (jobs with **both**) ✅ | 0 ❌ | 11,651 (either), best matches first |
| Kochi + 50k–100k | — | — | — | Same 664 jobs as Postgres ✅ |

### 3.4 Writes and storage

| Measurement | Postgres (Neon) | Elasticsearch (local) |
|---|---|---|
| Load 50,000 jobs | 13.9 s (`COPY`) + 6.0 s to build indexes | 3.4 s (bulk API) |
| Write one job | 1,677 ms | 6 ms |
| Time until a new job appears in search | immediately | **~1 s** (refresh interval) |
| Storage for 50,000 jobs | 73 MB (table + search column + 3 indexes) | **12 MB** |

### 3.5 Failure handling (worker)

Tested by really stopping the Elasticsearch container while the worker was processing a job:

| Scenario | Result |
|---|---|
| Elasticsearch stopped, restarted after ~15 s | Worker printed "Elasticsearch is down, retrying..." every 10 s, then synced the job once it came back. Nothing went to the DLQ. ✅ |
| A job that always fails with a data error | Retried 2 times, then sent to `jobs-dlq` with the error message. ✅ |

### 3.6 Kafka

⚠️ **Not measured yet.** The Aiven CA certificate (`certs/kafka-ca.pem`) was not available, so
the API → Kafka → worker path could not run end to end. To do: measure publish latency
from the API and the full "save → searchable" delay.

---

## 4. What the numbers mean

1. **For a user of this app, Elasticsearch is 60–200× faster**, but mostly because it is local
   and Neon is on another continent. Inside the database, a well-indexed Postgres full-text
   query (1–9 ms) was as fast as or **faster than** Elasticsearch (16–17 ms) at 50,000 rows.
   Honest conclusion: *at this size, Elasticsearch does not win on raw speed. It wins on features.*

2. **Typos are where Elasticsearch clearly wins.** `pyhton develper` returned **nothing** from
   `ILIKE` or Postgres full-text. Trigram found results, but only on one field and with its own
   index. Elasticsearch handled it on every field with one setting (`fuzziness: AUTO`).

3. **Ranking matters more than hit count.** `ILIKE` put "React Developer" first for "python developer"
   because it cannot rank, only match. Elasticsearch and Postgres full-text both put the best match first.

4. **Elasticsearch's default is generous.** `operator: or` + fuzziness matched 37,700 of 50,000
   jobs for "python developer", because almost every title contains "Developer". The top results
   are right, but the total is misleading. Using `minimum_should_match` (e.g. `"75%"`) would make it stricter.

5. **Elasticsearch writes are cheap but not instant.** A new job is searchable after ~1 s.
   With the Kafka worker in between, users see "eventual consistency": a job may appear in
   `GET /jobs/{id}` slightly before it appears in search.

6. **Elasticsearch stores data compactly**: 12 MB against 73 MB for Postgres with its search indexes.

---

## 5. What I learned about Elasticsearch

- **Inverted index.** Like the index at the back of a book: for each word, a list of the documents
  that contain it. Search looks up words instead of scanning every row (which is what `ILIKE '%x%'` does).
- **Analyzers.** Text is split into words, lowercased and normalized when it is saved, so "Python",
  "python" and "PYTHON" all match.
- **Relevance scoring (BM25).** Each hit gets a score: rare words count more, matches in short fields
  count more, and boosts (`position^5`) say which fields matter most.
- **Fuzziness.** Matches words within 1–2 letter edits, so typos still find results.
- **`text` vs `keyword`.** `text` is analyzed for full-text search. `keyword` is stored as-is for exact filters,
  sorting and aggregations. This project maps location, company and skills as both.
- **Filters vs queries.** Filters (location, salary) are yes/no, don't affect the score, and are cached.
  That is why the filter search took 3 ms.
- **Near real-time.** New documents become searchable at the next refresh (1 s by default).
- **It is a copy, not the source of truth.** Postgres keeps the real data. Elasticsearch can always be
  rebuilt from it, which is why the worker reads Postgres instead of trusting the Kafka message.

### When Postgres alone is enough

If you have fewer than a few hundred thousand rows, need no typo tolerance, and want one less system to run,
Postgres full-text search with a GIN index is fast and simple. Elasticsearch earns its place
when you need typo tolerance, relevance tuning, many filters and facets, or search traffic that
should not load the main database.

---

## 6. Free-tier notes

| Service | Observation |
|---|---|
| **Neon (free)** | Compute sleeps when idle; the first query after a pause took **5.7 s** (cold start). Region choice dominates latency: us-east-2 is ~330 ms from India. Storage limit is 0.5 GB, so ~300k jobs of this size including search indexes. |
| **Elasticsearch (local Docker)** | Free forever (Basic license), no limits, but runs on your machine and needs ~1–2 GB RAM. Elastic Cloud's free option is a 14-day trial. |
| **Aiven Kafka (free)** | Topics must be created in the console. Needs the CA certificate for TLS. |

---

## 7. Recommendations (not yet applied)

1. **Create the Neon project in a region near your users** (for example AWS Singapore for India). Expected effect: round trip ~330 ms → ~50 ms.
2. **Reduce round trips per request**: `pool_pre_ping=True` adds one round trip to every request. On a far-away database this costs ~330 ms per request.
3. **Use `127.0.0.1` instead of `localhost`** for Elasticsearch on Windows. This one is already applied. Measured: 48 ms → 4 ms per search, because the Python client's `localhost` lookup on Windows added ~44 ms to every request with a body.
4. **Tighten the search**: add `"minimum_should_match": "75%"` to the `multi_match` query.
5. **Outbox pattern**: today, if Kafka is down when a job is saved, that job never reaches search. Saving the event in a Postgres table in the same transaction, and publishing it from there, closes this gap.
6. **Backfill**: jobs saved before the worker existed are not in Elasticsearch yet. A one-time script that publishes every job ID would fix this.

---

## 8. Limitations of this evaluation

- Postgres was remote and Elasticsearch local, so **total** times compare network distance as much as databases. Use the **server** columns to compare the engines.
- 50,000 generated jobs with a small vocabulary. Real text is more varied, and both engines behave differently at millions of rows.
- Single laptop, single run of 20 repetitions per query. There was no concurrent load test.
- The Kafka path was not measured (section 3.6).
