# ------------------------------------------------------------------
# Business logic for jobs.
#
# Every write goes to Postgres first. After it is saved, we send the
# job ID to Kafka. The worker (consumer.py) then updates Elasticsearch.
# This way the API stays fast and works even if Elasticsearch is down.
# ------------------------------------------------------------------

from uuid import uuid4
from sqlalchemy import select
from sqlalchemy.orm import Session

from .model import Job
from .schema import JobCreate
from .events import publish_job_event

# Create a new job.
def create_job(db:Session, data: JobCreate):

    job = Job(
        id = f"job_{uuid4().hex}",
        **data.model_dump()
    )

    db.add(job)
    db.commit()
    db.refresh(job)

    # Tell the worker to add this job to Elasticsearch.
    publish_job_event(job.id)

    return job

# Get all jobs (straight from the database).

def get_jobs(db: Session):

    statement = select(Job)

    jobs = db.scalars(statement).all()

    return jobs

# Get one job by its ID.

def get_job(db: Session, job_id: str):
    return db.get(Job,job_id)

# Update a job. Returns None if it doesn't exist.
def update_job(
    db:Session,
    job_id : str,
    data:JobCreate
):
    job = db.get(Job,job_id)

    if job is None:
        return None

    for key,value in data.model_dump().items():
        setattr(job,key,value)

    db.commit()
    db.refresh(job)

    # Tell the worker to update this job in Elasticsearch.
    publish_job_event(job.id)

    return job

# Delete a job. Returns False if it doesn't exist.
def delete_job(db: Session, job_id: str):

    job = db.get(Job, job_id)

    if job is None:
        return False

    db.delete(job)
    db.commit()

    # Tell the worker. It won't find the job in the database,
    # so it will remove it from Elasticsearch.
    publish_job_event(job_id)

    return True
