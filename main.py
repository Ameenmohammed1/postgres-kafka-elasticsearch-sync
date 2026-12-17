# ------------------------------------------------------------------
# Entry point of the API.
# Run it with:  uvicorn main:app --reload
# ------------------------------------------------------------------

from contextlib import asynccontextmanager
from fastapi import FastAPI

from database import Base, engine
from elasticsearch_config import es, create_job_index
from jobs.router import router as job_router


# Code before "yield" runs when the API starts.
# Code in "finally" runs when the API stops.
@asynccontextmanager
async def lifespan(app: FastAPI):

    try:
        # Create the database tables if they don't exist yet.
        Base.metadata.create_all(bind=engine)

        # Create the Elasticsearch index if it doesn't exist yet.
        create_job_index()

        yield

    finally:
        # Close connections cleanly.
        es.close()
        engine.dispose()


app = FastAPI(lifespan=lifespan)

# Add all the /jobs endpoints.
app.include_router(job_router)