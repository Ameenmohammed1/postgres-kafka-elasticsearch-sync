# ------------------------------------------------------------------
# Worker: keeps Elasticsearch in sync with the database.
#
# How it works:
#   1. The API saves a job in Postgres and sends its ID to Kafka.
#   2. This worker reads that ID from Kafka.
#   3. It loads the job from Postgres and saves it in Elasticsearch.
#      (If the job is no longer in Postgres, it was deleted,
#       so we delete it from Elasticsearch too.)
#
# What happens when something fails:
#   - Elasticsearch is down -> wait 10 seconds and try the SAME job again,
#     forever, until it is back. The next jobs wait safely in Kafka.
#   - Any other error (for example bad data) -> retry 2 times.
#     If it still fails, send the job ID to the DLQ topic and move on.
#
# Run it with:  python consumer.py
# ------------------------------------------------------------------

import json
import time

from confluent_kafka import Consumer, Producer
from elasticsearch import TransportError

from database import SessionLocal
from elasticsearch_config import create_job_index
from jobs.model import Job
from jobs import search_service
from kafka_config import KAFKA_CONFIG, JOBS_TOPIC, DLQ_TOPIC

# How many times to retry a job that fails for a reason other than Elasticsearch being down.
MAX_RETRIES = 2

# How long to wait before trying again when Elasticsearch is down.
WAIT_SECONDS = 10

# Reads messages from Kafka.
consumer = Consumer({
    **KAFKA_CONFIG,

    # All workers with the same group id share the work between them.
    "group.id": "jobs-indexer",

    # First time this group runs, start from the oldest message.
    "auto.offset.reset": "earliest",

    # We tell Kafka "done" ourselves, only after the job is handled.
    # So if the worker crashes, the message is not lost.
    "enable.auto.commit": False
})

# Sends failed job IDs to the DLQ (Dead Letter Queue) topic.
dlq_producer = Producer(KAFKA_CONFIG)


def sync_job(job_id: str):
    """Copy one job from Postgres to Elasticsearch."""

    with SessionLocal() as db:
        job = db.get(Job, job_id)

        if job is None:
            # The job was deleted from the database, so remove it from search too.
            search_service.delete_job_index(job_id)
        else:
            # The job was created or updated, so save its latest version in search.
            search_service.index_job(job)


def send_to_dlq(job_id: str, error: Exception):
    """Put a job that keeps failing into the DLQ topic, with the error message.

    The DLQ is a "failed box". A developer can look at it later,
    fix the problem, and send the job IDs back to the main topic.
    """

    dlq_producer.produce(
        DLQ_TOPIC,
        key=job_id,
        value=json.dumps({"job_id": job_id, "error": str(error)})
    )

    # Wait until Kafka confirms it received the message.
    dlq_producer.flush()


def handle(job_id: str):
    """Try to sync one job, and decide what to do if it fails."""

    retries = 0

    while True:
        try:
            sync_job(job_id)
            print(f"Synced {job_id}")
            return

        # Case 1: Elasticsearch is down (cannot connect / timeout).
        # Every job would fail right now, so there is no point moving on.
        # Wait, then try this same job again. The next jobs stay safely in Kafka.
        except TransportError:
            print(f"Elasticsearch is down, retrying {job_id} in {WAIT_SECONDS}s...")
            time.sleep(WAIT_SECONDS)

        # Case 2: Some other error, usually a problem with this job itself.
        # Retry a couple of times. If it still fails, send it to the DLQ
        # so one bad job does not block all the others.
        except Exception as error:
            if retries == MAX_RETRIES:
                send_to_dlq(job_id, error)
                print(f"Sent {job_id} to {DLQ_TOPIC}: {error}")
                return

            retries += 1
            print(f"Retry {retries} for {job_id}: {error}")
            time.sleep(2)


def main():
    """Listen to Kafka forever and handle each job ID that arrives."""

    # Make sure the Elasticsearch index exists before we write to it.
    create_job_index()

    consumer.subscribe([JOBS_TOPIC])
    print(f"Listening on {JOBS_TOPIC}...")

    try:
        while True:
            # Wait up to 1 second for a new message.
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                print(message.error())
                continue

            # The message looks like: {"job_id": "job_abc123"}
            job_id = json.loads(message.value())["job_id"]
            handle(job_id)

            # Tell Kafka this message is done, so it is not sent to us again.
            consumer.commit(message)

    except KeyboardInterrupt:
        # Ctrl+C stops the worker.
        pass

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
