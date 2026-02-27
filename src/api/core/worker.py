import time, logging, os, json
from src.core.task_queue import TaskQueue
from src.models.db import AsyncSessionLocal, tasks_table
from sqlalchemy import select, update
import requests
from datetime import datetime

QUEUE = TaskQueue()

def process_task_payload(task_metadata: dict):
    """
    Example task processing function.
    Replace/extend this with plugin architecture per task_type.
    """
    payload = task_metadata["payload"]
    time.sleep(1)
    result = {"processed": True, "summary": {"items": payload.get("items", 0)}}
    return result

def run_worker_loop(worker_id: str="worker-1"):
    logging.info("Worker starting...")
    while True:
        task_id = QUEUE.dequeue()
        if not task_id:
            time.sleep(1)
            continue
        logging.info(f"Popped task {task_id} for processing")
        import asyncio
        asyncio.run(_mark_started(task_id, worker_id))
        async def get_task_row():
            async with AsyncSessionLocal() as session:
                r = await session.execute(select(tasks_table).where(tasks_table.c.id == task_id))
                row = r.first()
                return dict(row._mapping) if row else None
        task_meta = asyncio.run(get_task_row())
        if not task_meta:
            QUEUE.fail_task(task_id, "no metadata")
            continue
        try:
            start = datetime.utcnow()
            result = process_task_payload(task_meta)
            duration = int((datetime.utcnow() - start).total_seconds() * 1000)
            QUEUE.acknowledge(task_id, result)
            logging.info(f"Task {task_id} completed, duration_ms={duration}")
            cb = task_meta.get("payload", {}).get("callback_url") or task_meta.get("payload", {}).get("callback")
            if cb:
                try:
                    requests.post(cb, json={"task_id": task_id, "status": "completed", "result": result}, timeout=5)
                except Exception as e:
                    logging.warning("Callback failed: %s", e)
        except Exception as e:
            logging.exception("Task processing failed")
            retry_count = (task_meta.get("retry_count") or 0) + 1
            delay = min(60 * (2 ** (retry_count-1)), 3600)
            QUEUE.requeue(task_id, delay_seconds=delay)

async def _mark_started(task_id: str, worker_id: str):
    async with AsyncSessionLocal() as session:
        await session.execute(update(tasks_table).where(tasks_table.c.id==task_id).values(status="running", started_at=datetime.utcnow(), worker_id=worker_id))
        await session.commit()