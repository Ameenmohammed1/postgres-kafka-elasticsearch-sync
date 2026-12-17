# HTTP endpoints for /jobs.

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session

from database import get_db
from .schema import JobCreate, JobResponse
from . import service
from . import search_service


router = APIRouter(
    prefix="/jobs",
    tags=["Jobs"]
)


@router.post("/", response_model=JobResponse, status_code=201)
def create_job(
    data: JobCreate,
    db: Session = Depends(get_db)
):

    return service.create_job(db, data)


@router.get("/", response_model=list[JobResponse])
def get_jobs(
    db: Session = Depends(get_db)
):

    return service.get_jobs(db)


# Search jobs in Elasticsearch.
# Must be declared before /{job_id}, or "search" is treated as a job ID.
@router.get("/search")
def search_jobs(

    q: str = "",

    location: str | None = None,

    min_salary: int | None = Query(default=None, ge=0),

    max_salary: int | None = Query(default=None, ge=0),

    page: int = Query(default=1, ge=1),

    limit: int = Query(default=20, ge=1, le=100)
):

    if (
        min_salary is not None
        and max_salary is not None
        and min_salary > max_salary
    ):
        raise HTTPException(
            status_code=400,
            detail="Invalid salary range"
        )

    return search_service.search_jobs(
        q=q,
        location=location,
        min_salary=min_salary,
        max_salary=max_salary,
        page=page,
        limit=limit
    )


@router.get("/{job_id}", response_model=JobResponse)
def get_job(
    job_id: str,
    db: Session = Depends(get_db)
):

    job = service.get_job(db, job_id)

    if job is None:
        raise HTTPException(404, "Job not found")

    return job


@router.put("/{job_id}", response_model=JobResponse)
def update_job(
    job_id: str,
    data: JobCreate,
    db: Session = Depends(get_db)
):

    job = service.update_job(db, job_id, data)

    if job is None:
        raise HTTPException(404, "Job not found")

    return job


@router.delete("/{job_id}")
def delete_job(
    job_id: str,
    db: Session = Depends(get_db)
):

    deleted = service.delete_job(db, job_id)

    if not deleted:
        raise HTTPException(404, "Job not found")

    return {"message": "Job deleted successfully"}
