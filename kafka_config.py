# ------------------------------------------------------------------
# Kafka settings, read from the .env file.
# Used by the API (to send job IDs) and by the worker (to read them).
# ------------------------------------------------------------------

import os

from dotenv import load_dotenv

# Load the values from the .env file.
load_dotenv()

# Topic where the API sends a job ID every time a job is created, updated or deleted.
JOBS_TOPIC = os.environ["KAFKA_JOBS_TOPIC"]

# "Dead Letter Queue" topic: job IDs that failed to sync even after retries end up here.
DLQ_TOPIC = os.environ["KAFKA_DLQ_TOPIC"]

# How to connect to the Kafka server (here: Aiven, with username + password over SSL).
KAFKA_CONFIG = {
    # Address of the Kafka server.
    "bootstrap.servers": os.environ["KAFKA_BROKERS"],

    # SASL_SSL = log in with username/password, and encrypt the connection.
    "security.protocol": os.environ["KAFKA_SECURITY_PROTOCOL"],

    # How the password is sent (for example SCRAM-SHA-256).
    "sasl.mechanism": os.environ["KAFKA_SASL_MECHANISM"],

    # Login details.
    "sasl.username": os.environ["KAFKA_USERNAME"],
    "sasl.password": os.environ["KAFKA_PASSWORD"],

    # Certificate file used to check that we are really talking to our Kafka server.
    "ssl.ca.location": os.environ["KAFKA_CA_CERT_PATH"],
}
