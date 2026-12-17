# ------------------------------------------------------------------
# Everything that talks to Elasticsearch for jobs:
# saving, deleting and searching.
# ------------------------------------------------------------------

from elasticsearch import NotFoundError

from elasticsearch_config import es, JOB_INDEX
from .schema import JobResponse


def index_job(job):
    """Save a job in Elasticsearch. If it already exists, it is replaced."""

    document = JobResponse.model_validate(job)

    es.index(
        index=JOB_INDEX,
        id=job.id,
        document=document.model_dump(mode="json")
    )


def delete_job_index(job_id: str):
    """Remove a job from Elasticsearch. Does nothing if it isn't there."""

    try:
        es.delete(
            index=JOB_INDEX,
            id=job_id
        )

    except NotFoundError:
        pass

def search_jobs(
    q: str = "",
    location: str | None = None,
    min_salary: int | None = None,
    max_salary: int | None = None,
    page: int = 1,
    limit: int = 20
):
    """Search jobs by text, with optional location and salary filters.

    must    -> conditions that affect the score (how relevant a job is)
    filters -> yes/no conditions that don't affect the score
    should  -> optional extras that push better matches higher
    "^5" next to a field means a match there counts 5 times more.
    """

    must = []
    filters = []

    # Full-text search
    if q.strip():

        must.append({
            "multi_match": {
                "query": q,
                "fields": [
                    "position^5",
                    "skills^3",
                    "description^2",
                    "company",
                    "location"
                ],
                "type": "best_fields",
                "fuzziness": "AUTO",
                "operator": "or"
            }
        })

    # Exact location filter
    if location:

        filters.append({
            "term": {
                "location.keyword": location.lower()
            }
        })

    # Salary range filter
    if min_salary is not None or max_salary is not None:

        salary_range = {}

        if min_salary is not None:
            salary_range["gte"] = min_salary

        if max_salary is not None:
            salary_range["lte"] = max_salary

        filters.append({
            "range": {
                "salary": salary_range
            }
        })

    # Boost exact word-order matches in position
    should = []

    if q.strip():

        should.append({
            "match_phrase": {
                "position": {
                    "query": q,
                    "boost": 3
                }
            }
        })

    response = es.search(
        index=JOB_INDEX,

        query={
            "bool": {
                "must": must,
                "filter": filters,
                "should": should,
                "minimum_should_match": 0
            }
        },

        from_=(page - 1) * limit,
        size=limit,
        track_total_hits=True,

        sort=[
            {"_score": "desc"},
            {"created_at": "desc"},
            {"id": "asc"}
        ]
    )

    return {
        "total": response["hits"]["total"]["value"],
        "page": page,
        "limit": limit,
        "took_ms": response["took"],

        "jobs": [
            {
                **hit["_source"],
                "score": hit["_score"]
            }
            for hit in response["hits"]["hits"]
        ]
    }