from sqlalchemy import (
    MetaData, Table, Column, String, Integer, JSON, DateTime, text, TIMESTAMP
)
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
import os
from datetime import datetime
from typing import Optional

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:5432/task_queue")

engine = create_async_engine(DATABASE_URL, echo=False, future=True)
AsyncSessionLocal = sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
metadata = MetaData()

tasks_table = Table(
    "tasks",
    metadata,
    Column("id", String(36), primary_key=True),
    Column("task_type", String(100), nullable=False),
    Column("priority", String(20), nullable=False, server_default="normal"),
    Column("status", String(50), nullable=False, server_default="queued"),
    Column("payload", JSON, nullable=False),
    Column("result", JSON, nullable=True),
    Column("created_at", TIMESTAMP, server_default=text("now()")),
    Column("started_at", TIMESTAMP, nullable=True),
    Column("completed_at", TIMESTAMP, nullable=True),
    Column("retry_count", Integer, default=0),
    Column("max_retries", Integer, default=3),
    Column("error_message", String, nullable=True),
    Column("worker_id", String(100), nullable=True),
)

task_executions_table = Table(
    "task_executions",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("task_id", String(36), nullable=False),
    Column("attempt_number", Integer, nullable=False),
    Column("started_at", TIMESTAMP, server_default=text("now()")),
    Column("completed_at", TIMESTAMP, nullable=True),
    Column("duration_ms", Integer, nullable=True),
    Column("status", String(50), nullable=True),
    Column("error_details", JSON, nullable=True),
    Column("worker_id", String(100), nullable=True),
)

async def init_db():
    async with engine.begin() as conn:
        await conn.run_sync(metadata.create_all)