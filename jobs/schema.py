# Shapes of the data the API accepts and returns (validated by Pydantic).

from datetime import datetime
from pydantic import BaseModel, ConfigDict, Field


# What the client sends to create or update a job.
class JobCreate(BaseModel):

    position: str
    description: str
    skills: list[str]
    company: str
    salary: int = Field(gt=0)
    location: str


# What the API sends back: the job fields plus id and timestamps.
# Also used to build the document we save in Elasticsearch.
class JobResponse(JobCreate):

    id: str
    created_at: datetime
    updated_at: datetime

    # Allows building this from a database Job object.
    model_config = ConfigDict(
        from_attributes=True
    )