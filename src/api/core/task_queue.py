import os, json, time, logging
import redis
import uuid
from datetime import datetime, timedelta
from typing import Optional, Dict
from sqlalchemy import insert, select, update
from src.models.db import AsyncSessionLocal, tasks_table
from sqlalchemy.exc import SQLAlchemyError
from tenacity import retry, wait_exponential, stop_after_attempt

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
r = redis.Redis.from_url(REDIS_URL, decode_responses=True)

PRIORITY_SCORE = {"critical": 1, "high": 10, "normal": 50, "low": 100}

QUEUE_KEY = "task_queue"            
DELAY_KEY = "task_delayed"          
PROCESSING_KEY = "task_processing"  
DLQ_KEY = "task_deadletter"         

class TaskQueue:
    def __init__(self):
        self.redis = r

    async def enqueue(self, task: Dict, priority: str = "normal", delay_seconds: int = 0) -> str:
        task_id = task.get("id") or str(uuid.uuid4())
        now = datetime.utcnow().isoformat()
        async with AsyncSessionLocal() as session:
            try:
                await session.execute(
                    insert(tasks_table).values(
                        id=task_id,
                        task_type=task.get("task_type"),
                        priority=priority,
                        status="queued",
                        payload=task.get("payload"),
                        created_at=datetime.utcnow(),
                        retry_count=0,
                        max_retries=task.get("max_retries", 3)
                    ).on_conflict_do_nothing()
                )
                await session.commit()
            except SQLAlchemyError as e:
                logging.exception("DB insert failed")
        if delay_seconds and delay_seconds > 0:
            ts = int(time.time()) + delay_seconds
            self.redis.zadd(DELAY_KEY, {task_id: ts})
        else:
            score = PRIORITY_SCORE.get(priority, 50)
            self.redis.zadd(QUEUE_KEY, {task_id: score})
        return task_id

    def _pop_ready_delayed(self, max_count=100):
        now = int(time.time())
        ready = self.redis.zrangebyscore(DELAY_KEY, 0, now, start=0, num=max_count)
        if ready:
            for task_id in ready:
                self.redis.zrem(DELAY_KEY, task_id)
                self.redis.zadd(QUEUE_KEY, {task_id: PRIORITY_SCORE.get("normal", 50)})

    def dequeue(self, timeout: int = 1) -> Optional[str]:
        """
        Dequeue the next task id (blocking approach simulated by polling).
        Returns task_id or None.
        """
        self._pop_ready_delayed()
        items = self.redis.zrange(QUEUE_KEY, 0, 0, withscores=False)
        if not items:
            return None
        task_id = items[0]
        removed = self.redis.zrem(QUEUE_KEY, task_id)
        if removed:
            self.redis.sadd(PROCESSING_KEY, task_id)
            return task_id
        return None

    def acknowledge(self, task_id: str, result: Dict):
        self.redis.srem(PROCESSING_KEY, task_id)
        import asyncio
        asyncio.run(self._update_task_done(task_id, result))

    async def _update_task_done(self, task_id: str, result: Dict):
        async with AsyncSessionLocal() as session:
            await session.execute(
                update(tasks_table)
                .where(tasks_table.c.id == task_id)
                .values(status="completed", result=result, completed_at=datetime.utcnow())
            )
            await session.commit()

    def requeue(self, task_id: str, delay_seconds: int = 0):
        import asyncio
        asyncio.run(self._increment_retry_and_requeue(task_id, delay_seconds))

    async def _increment_retry_and_requeue(self, task_id: str, delay_seconds: int):
        async with AsyncSessionLocal() as session:
            q = select(tasks_table).where(tasks_table.c.id == task_id)
            res = await session.execute(q)
            row = res.first()
            if not row:
                return
            current = row._mapping
            retry_count = (current.get("retry_count") or 0) + 1
            max_retries = current.get("max_retries") or 3
            if retry_count > max_retries:
                self.redis.rpush(DLQ_KEY, task_id)
                await session.execute(
                    update(tasks_table).where(tasks_table.c.id==task_id)
                    .values(status="failed", retry_count=retry_count, error_message="max retries exceeded", completed_at=datetime.utcnow())
                )
                await session.commit()
                return
            await session.execute(
                update(tasks_table).where(tasks_table.c.id==task_id)
                .values(retry_count=retry_count, status="queued")
            )
            await session.commit()
            if delay_seconds and delay_seconds > 0:
                ts = int(time.time()) + delay_seconds
                self.redis.zadd(DELAY_KEY, {task_id: ts})
            else:
                self.redis.zadd(QUEUE_KEY, {task_id: PRIORITY_SCORE.get("normal",50)})

    def fail_task(self, task_id: str, error_message: str):
        self.redis.srem(PROCESSING_KEY, task_id)
        self.redis.rpush(DLQ_KEY, task_id)
        import asyncio
        asyncio.run(self._mark_failed(task_id, error_message))

    async def _mark_failed(self, task_id: str, error_message: str):
        async with AsyncSessionLocal() as session:
            await session.execute(update(tasks_table).where(tasks_table.c.id==task_id).values(status="failed", error_message=error_message, completed_at=datetime.utcnow()))
            await session.commit()