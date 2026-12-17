# ------------------------------------------------------------------
# Elasticsearch connection and the "jobs" index setup.
# Elasticsearch holds a copy of the jobs, only for fast searching.
# ------------------------------------------------------------------

import os

from dotenv import load_dotenv
from elasticsearch import Elasticsearch

load_dotenv()

# Connect to Elasticsearch. The API key is optional
# (a local Docker setup with security turned off doesn't need one).
es = Elasticsearch(
    os.environ["ELASTICSEARCH_URL"],
    api_key=os.getenv("ELASTICSEARCH_API_KEY") or None,
    request_timeout=10
)

# Name of the index (like a table) where jobs are stored.
JOB_INDEX = "jobs"

def create_job_index():
    """Create the jobs index, unless it already exists."""

    if es.indices.exists(index=JOB_INDEX):
        return

    es.indices.create(
        index=JOB_INDEX,

        settings={
            "number_of_shards": 1,
            "number_of_replicas": 0,

            # A "normalizer" that lowercases text, so filters like
            # location = "Kochi" also match "kochi".
            "analysis": {
                "normalizer": {
                    "lowercase_normalizer": {
                        "type": "custom",
                        "filter": ["lowercase"]
                    }
                }
            }
        },

        # Mappings = the type of each field.
        #   text    -> full-text search (matches words, typos allowed)
        #   keyword -> exact match, used for filters
        #   long / date -> numbers and dates, used for ranges and sorting
        mappings={
            "properties": {
                "id": {
                    "type": "keyword"
                },
                "position": {
                    "type": "text"
                },
                "description": {
                    "type": "text"
                },
                "skills": {
                    "type": "text",
                    "fields": {
                        "keyword": {
                            "type": "keyword",
                            "normalizer": "lowercase_normalizer"
                        }
                    }
                },
                "company": {
                    "type": "text",
                    "fields": {
                        "keyword": {
                            "type": "keyword",
                            "normalizer": "lowercase_normalizer"
                        }
                    }
                },
                "location": {
                    "type": "text",
                    "fields": {
                        "keyword": {
                            "type": "keyword",
                            "normalizer": "lowercase_normalizer"
                        }
                    }
                },
                "salary": {
                    "type": "long"
                },
                "created_at": {
                    "type": "date"
                },
                "updated_at": {
                    "type": "date"
                }
            }
        }
    )