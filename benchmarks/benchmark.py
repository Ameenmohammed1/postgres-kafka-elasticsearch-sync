# ------------------------------------------------------------------
# Benchmark: Postgres search vs Elasticsearch search.
#
# What it does:
#   1. Generates fake jobs (same shape as the real ones).
#   2. Loads them into a separate Postgres table "jobs_bench"
#      and a separate Elasticsearch index "jobs_bench".
#      Your real "jobs" table and index are never touched.
#   3. Runs the same searches on both and measures speed and results.
#   4. Deletes the benchmark table and index at the end.
#
# Run it with:  python -m benchmarks.benchmark --rows 50000
# Results are saved to benchmarks/results.json
# ------------------------------------------------------------------

import argparse
import json
import random
import statistics
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from elasticsearch import helpers
from sqlalchemy import text

import elasticsearch_config
from database import engine
from elasticsearch_config import es
from jobs import search_service

BENCH_TABLE = "jobs_bench"
BENCH_INDEX = "jobs_bench"

# Point the app's own Elasticsearch code at the benchmark index,
# so we measure the exact search the API uses.
elasticsearch_config.JOB_INDEX = BENCH_INDEX
search_service.JOB_INDEX = BENCH_INDEX

RESULTS_FILE = Path(__file__).parent / "results.json"


# ---------------------------- fake data ----------------------------

POSITIONS = [
    "Python Developer", "Senior Python Developer", "Backend Engineer", "Frontend Developer",
    "Full Stack Developer", "Data Engineer", "Data Scientist", "Machine Learning Engineer",
    "DevOps Engineer", "Site Reliability Engineer", "Java Developer", "Android Developer",
    "iOS Developer", "QA Engineer", "Product Manager", "UI/UX Designer", "Cloud Architect",
    "Database Administrator", "Security Engineer", "React Developer", "Node.js Developer",
    "Go Developer", "Rust Developer", "Technical Lead", "Engineering Manager",
]
SKILLS = [
    "python", "fastapi", "django", "flask", "java", "spring", "kotlin", "swift", "react",
    "angular", "vue", "typescript", "javascript", "node", "go", "rust", "postgres", "mysql",
    "mongodb", "redis", "kafka", "elasticsearch", "docker", "kubernetes", "aws", "gcp",
    "azure", "terraform", "linux", "git", "pandas", "spark", "airflow", "pytorch",
    "tensorflow", "sql", "graphql", "rest", "ci/cd", "figma",
]
COMPANIES = [f"{a} {b}" for a in ["Blue", "Green", "Bright", "Quantum", "Nova", "Pixel", "Cloud",
                                  "Data", "Smart", "Rapid"]
             for b in ["Labs", "Systems", "Technologies", "Solutions", "Works"]]
LOCATIONS = ["Kochi", "Bangalore", "Chennai", "Hyderabad", "Pune", "Mumbai", "Delhi",
             "Trivandrum", "Kozhikode", "Remote", "Noida", "Gurgaon", "Kolkata", "Ahmedabad"]
SENTENCES = [
    "You will build and maintain scalable services.",
    "Work closely with product and design teams.",
    "Experience with {s1} and {s2} is required.",
    "Knowledge of {s3} is a plus.",
    "You will write clean, tested and well documented code.",
    "Help us design APIs used by thousands of customers.",
    "Own features from idea to production.",
    "Mentor junior developers and review code.",
    "We value ownership, curiosity and teamwork.",
    "Hybrid work with flexible hours.",
]


def make_job(i: int, rng: random.Random) -> dict:
    skills = rng.sample(SKILLS, rng.randint(3, 7))
    position = rng.choice(POSITIONS)
    sentences = rng.sample(SENTENCES, 5)
    description = " ".join(sentences).format(s1=skills[0], s2=skills[1], s3=skills[2])
    created = datetime.now(timezone.utc) - timedelta(minutes=rng.randint(0, 60 * 24 * 365))
    return {
        "id": f"bench_{i}",
        "position": position,
        "description": f"{position} role. {description}",
        "skills": skills,
        "company": rng.choice(COMPANIES),
        "salary": rng.randrange(20_000, 300_000, 1_000),
        "location": rng.choice(LOCATIONS),
        "created_at": created,
        "updated_at": created,
    }


# ---------------------------- helpers ----------------------------

def timed(fn, runs: int) -> dict:
    """Run fn() several times. Return latency stats in milliseconds and the last result."""
    times = []
    result = None
    for _ in range(runs):
        start = time.perf_counter()
        result = fn()
        times.append((time.perf_counter() - start) * 1000)
    times.sort()
    return {
        "p50_ms": round(statistics.median(times), 1),
        "p95_ms": round(times[int(len(times) * 0.95) - 1], 1),
        "min_ms": round(times[0], 1),
        "result": result,
    }


def pg(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).all()


def pg_server_ms(sql: str, **params) -> float:
    """Time spent inside Postgres only (no network), from EXPLAIN ANALYZE."""
    with engine.connect() as conn:
        plan = conn.execute(text("EXPLAIN (ANALYZE, FORMAT JSON) " + sql), params).scalar()
    return round(plan[0]["Execution Time"], 2)


# ---------------------------- setup ----------------------------

def load_postgres(jobs: list[dict]) -> float:
    with engine.begin() as conn:
        conn.execute(text(f"DROP TABLE IF EXISTS {BENCH_TABLE}"))
        conn.execute(text(f"CREATE TABLE {BENCH_TABLE} (LIKE jobs INCLUDING ALL)"))

    start = time.perf_counter()
    raw = engine.raw_connection()
    try:
        with raw.cursor() as cur:
            columns = "id, position, description, skills, company, salary, location, created_at, updated_at"
            with cur.copy(f"COPY {BENCH_TABLE} ({columns}) FROM STDIN") as copy:
                for j in jobs:
                    copy.write_row([j["id"], j["position"], j["description"], j["skills"], j["company"],
                                    j["salary"], j["location"], j["created_at"], j["updated_at"]])
        raw.commit()
    finally:
        raw.close()
    return time.perf_counter() - start


def add_postgres_indexes() -> float:
    """The indexes a careful Postgres developer would add for these searches."""
    start = time.perf_counter()
    with engine.begin() as conn:
        conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
        # Full-text search column + GIN index.
        conn.execute(text(f"ALTER TABLE {BENCH_TABLE} ADD COLUMN tsv tsvector"))
        conn.execute(text(f"""
            UPDATE {BENCH_TABLE} SET tsv =
                setweight(to_tsvector('english', position), 'A') ||
                setweight(to_tsvector('english', array_to_string(skills, ' ')), 'B') ||
                setweight(to_tsvector('english', description), 'C')
        """))
        conn.execute(text(f"CREATE INDEX {BENCH_TABLE}_tsv ON {BENCH_TABLE} USING gin (tsv)"))
        # Trigram index for typo-tolerant matching on the job title.
        conn.execute(text(f"CREATE INDEX {BENCH_TABLE}_trgm ON {BENCH_TABLE} USING gin (position gin_trgm_ops)"))
        # B-tree index for the location + salary filter.
        conn.execute(text(f"CREATE INDEX {BENCH_TABLE}_loc_sal ON {BENCH_TABLE} (lower(location), salary)"))
        conn.execute(text(f"ANALYZE {BENCH_TABLE}"))
    return time.perf_counter() - start


def load_elasticsearch(jobs: list[dict]) -> float:
    if es.indices.exists(index=BENCH_INDEX):
        es.indices.delete(index=BENCH_INDEX)
    elasticsearch_config.create_job_index()

    start = time.perf_counter()
    actions = ({"_index": BENCH_INDEX, "_id": j["id"],
                "_source": {**j, "created_at": j["created_at"].isoformat(),
                            "updated_at": j["updated_at"].isoformat()}} for j in jobs)
    helpers.bulk(es, actions, chunk_size=2000)
    es.indices.refresh(index=BENCH_INDEX)
    return time.perf_counter() - start


def cleanup():
    with engine.begin() as conn:
        conn.execute(text(f"DROP TABLE IF EXISTS {BENCH_TABLE}"))
        # Leave the database exactly as we found it.
        conn.execute(text("DROP EXTENSION IF EXISTS pg_trgm"))
    if es.indices.exists(index=BENCH_INDEX):
        es.indices.delete(index=BENCH_INDEX)


# ---------------------------- searches ----------------------------

# Postgres, the simple way most projects start: ILIKE '%word%'.
SQL_LIKE = f"""
    SELECT position, count(*) OVER () AS total FROM {BENCH_TABLE}
    WHERE position ILIKE :p OR description ILIKE :p OR array_to_string(skills, ' ') ILIKE :p
    ORDER BY created_at DESC LIMIT 20
"""

# Postgres full-text search with a GIN index and ranking.
SQL_FTS = f"""
    SELECT position, count(*) OVER () AS total FROM {BENCH_TABLE}, plainto_tsquery('english', :q) query
    WHERE tsv @@ query
    ORDER BY ts_rank(tsv, query) DESC, created_at DESC LIMIT 20
"""

# Postgres trigram similarity (typo tolerant) on the title.
SQL_TRGM = f"""
    SELECT position, count(*) OVER () AS total FROM {BENCH_TABLE}
    WHERE position % :q
    ORDER BY similarity(position, :q) DESC LIMIT 20
"""

# Postgres exact filters: location + salary range.
SQL_FILTER = f"""
    SELECT position, count(*) OVER () AS total FROM {BENCH_TABLE}
    WHERE lower(location) = :loc AND salary BETWEEN :lo AND :hi
    ORDER BY created_at DESC LIMIT 20
"""


def summary(rows) -> dict:
    return {"total": rows[0].total if rows else 0, "top3": [r.position for r in rows[:3]]}


def es_summary(response) -> dict:
    return {"total": response["total"], "top3": [j["position"] for j in response["jobs"][:3]],
            "server_ms": response["took_ms"]}


def run_searches(runs: int) -> dict:
    cases = {
        "keyword: 'python developer'": "python developer",
        "typo: 'pyhton develper'": "pyhton develper",
        "multi-word: 'kafka elasticsearch'": "kafka elasticsearch",
    }
    results = {}

    for name, q in cases.items():
        first_word = q.split()[0]
        row = {}

        r = timed(lambda: pg(SQL_LIKE, p=f"%{first_word}%"), runs)
        row["postgres_ilike"] = {**{k: v for k, v in r.items() if k != "result"}, **summary(r["result"]),
                                 "server_ms": pg_server_ms(SQL_LIKE, p=f"%{first_word}%"),
                                 "note": f"ILIKE '%{first_word}%' (one word only)"}

        r = timed(lambda: pg(SQL_FTS, q=q), runs)
        row["postgres_fulltext"] = {**{k: v for k, v in r.items() if k != "result"}, **summary(r["result"]),
                                    "server_ms": pg_server_ms(SQL_FTS, q=q)}

        r = timed(lambda: pg(SQL_TRGM, q=q), runs)
        row["postgres_trigram"] = {**{k: v for k, v in r.items() if k != "result"}, **summary(r["result"]),
                                   "server_ms": pg_server_ms(SQL_TRGM, q=q)}

        r = timed(lambda: search_service.search_jobs(q=q), runs)
        row["elasticsearch"] = {**{k: v for k, v in r.items() if k != "result"}, **es_summary(r["result"])}

        results[name] = row

    # Filter only: location + salary range.
    name = "filter: Kochi, salary 50k-100k"
    row = {}
    r = timed(lambda: pg(SQL_FILTER, loc="kochi", lo=50_000, hi=100_000), runs)
    row["postgres_btree"] = {**{k: v for k, v in r.items() if k != "result"}, **summary(r["result"]),
                             "server_ms": pg_server_ms(SQL_FILTER, loc="kochi", lo=50_000, hi=100_000)}
    r = timed(lambda: search_service.search_jobs(location="Kochi", min_salary=50_000, max_salary=100_000), runs)
    row["elasticsearch"] = {**{k: v for k, v in r.items() if k != "result"}, **es_summary(r["result"])}
    results[name] = row

    return results


# ---------------------------- write path ----------------------------

def measure_writes(runs: int) -> dict:
    """How long one write takes, and how long until Elasticsearch can find it."""
    rng = random.Random(7)

    def pg_insert():
        j = make_job(10_000_000 + rng.randint(0, 10**9), rng)
        with engine.begin() as conn:
            conn.execute(text(f"""INSERT INTO {BENCH_TABLE} (id, position, description, skills, company,
                                  salary, location) VALUES (:id, :position, :description, :skills,
                                  :company, :salary, :location)"""),
                         {k: j[k] for k in ["id", "position", "description", "skills", "company", "salary", "location"]})

    pg_write = timed(pg_insert, runs)

    def es_write():
        j = make_job(20_000_000 + rng.randint(0, 10**9), rng)
        es.index(index=BENCH_INDEX, id=j["id"],
                 document={**j, "created_at": j["created_at"].isoformat(), "updated_at": j["updated_at"].isoformat()})
        return j["id"]

    es_write_stats = timed(es_write, runs)

    # Elasticsearch is "near real-time": a new document shows up in search after the next refresh (~1s).
    visible = []
    for _ in range(5):
        doc_id = es_write()
        start = time.perf_counter()
        while es.search(index=BENCH_INDEX, query={"ids": {"values": [doc_id]}})["hits"]["total"]["value"] == 0:
            time.sleep(0.02)
        visible.append((time.perf_counter() - start) * 1000)

    return {
        "postgres_insert_one_row": {k: v for k, v in pg_write.items() if k != "result"},
        "elasticsearch_index_one_doc": {k: v for k, v in es_write_stats.items() if k != "result"},
        "elasticsearch_time_until_searchable_ms": {"p50_ms": round(statistics.median(visible), 1),
                                                   "max_ms": round(max(visible), 1)},
    }


# ---------------------------- main ----------------------------

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=50_000)
    parser.add_argument("--runs", type=int, default=30)
    args = parser.parse_args()

    report = {"rows": args.rows, "runs_per_query": args.runs,
              "ran_at": datetime.now(timezone.utc).isoformat()}

    # Network round trip with no real work, to separate "distance" from "search time".
    with engine.connect() as conn:
        same_conn = timed(lambda: conn.execute(text("SELECT 1")).all(), args.runs)
    report["round_trip"] = {
        # One network round trip to the database.
        "postgres_select_1_same_connection": {k: v for k, v in same_conn.items() if k != "result"},
        # What the app pays per request: pool checkout + pre-ping + query + rollback.
        "postgres_select_1_like_the_app": {k: v for k, v in timed(lambda: pg("SELECT 1"), args.runs).items() if k != "result"},
        "elasticsearch_ping": {k: v for k, v in timed(lambda: es.info(), args.runs).items() if k != "result"},
    }

    print(f"Generating {args.rows} jobs...")
    rng = random.Random(42)
    jobs = [make_job(i, rng) for i in range(args.rows)]

    try:
        print("Loading Postgres...")
        report["load_seconds"] = {"postgres_copy": round(load_postgres(jobs), 1)}
        report["load_seconds"]["postgres_build_indexes"] = round(add_postgres_indexes(), 1)
        print("Loading Elasticsearch...")
        report["load_seconds"]["elasticsearch_bulk"] = round(load_elasticsearch(jobs), 1)

        with engine.connect() as conn:
            report["storage"] = {
                "postgres_table_and_indexes": conn.execute(
                    text(f"SELECT pg_size_pretty(pg_total_relation_size('{BENCH_TABLE}'))")).scalar()}
        stats = es.indices.stats(index=BENCH_INDEX, metric="store")
        report["storage"]["elasticsearch_index"] = f"{stats['_all']['primaries']['store']['size_in_bytes'] // 1024} kB"

        print("Running searches...")
        report["searches"] = run_searches(args.runs)

        print("Measuring writes...")
        report["writes"] = measure_writes(args.runs)
    finally:
        print("Cleaning up benchmark table and index...")
        cleanup()

    RESULTS_FILE.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
