# The "jobs" table in Postgres.

from datetime import datetime

from sqlalchemy import String, Text, Integer, DateTime, func
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import Mapped, mapped_column

from database import Base


class Job(Base):

    __tablename__ = "jobs"

    id: Mapped[str] = mapped_column(
        String(50),
        primary_key=True
    )

    position: Mapped[str] = mapped_column(
        String(225)
    )

    description: Mapped[str] = mapped_column(
        Text
    )

    skills: Mapped[list[str]] = mapped_column(
        ARRAY(String)
    )

    company: Mapped[str] = mapped_column(
        String(255)
    )

    salary: Mapped[int] = mapped_column(
        Integer
    )

    location: Mapped[str] = mapped_column(
        String(255)
    )

    # Set automatically by the database.
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now()
    )

    # Set automatically, and refreshed on every update.
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now()
    )

