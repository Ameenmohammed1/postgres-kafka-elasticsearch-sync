# ------------------------------------------------------------------
# Sends a message to Kafka whenever a job changes.
#
# We only send the job ID, not the whole job.
# The worker (consumer.py) uses the ID to load the latest data from the database.
# ------------------------------------------------------------------

import json

from confluent_kafka import Producer

from kafka_config import KAFKA_CONFIG, JOBS_TOPIC

# One producer for the whole app. It is reused for every message.
producer = Producer(KAFKA_CONFIG)


def publish_job_event(job_id: str):
    """Send {"job_id": ...} to the jobs topic."""

    producer.produce(
        JOBS_TOPIC,

        # Using the job ID as the key means all messages for the same job
        # go to the same partition, so they are processed in the right order.
        key=job_id,

        value=json.dumps({"job_id": job_id})
    )

    # Wait until Kafka confirms it received the message.
    producer.flush()
