# ------------------------------------------------------------------
# Postgres database connection (SQLAlchemy).
# Postgres is the "source of truth": the real data always lives here.
# ------------------------------------------------------------------

import os

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker,DeclarativeBase

load_dotenv()


DATABASE_URL = os.environ["DATABASE_URL"]

# Tell SQLAlchemy to use the psycopg 3 driver.
DATABASE_URL = DATABASE_URL.replace(
    "postgresql://",
    "postgresql+psycopg://",
    1
)

# The engine manages connections to the database.
# pool_pre_ping checks a connection is alive before using it.
engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True
)

# Use SessionLocal() to open a session (a short conversation with the database).
SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    expire_on_commit=False
)

# All database models (tables) inherit from this.
class Base(DeclarativeBase):
    pass

# Used by FastAPI endpoints: opens a session for one request
# and always closes it afterwards.
def get_db():
    db = SessionLocal()

    try:
        yield db
    finally:
        db.close()