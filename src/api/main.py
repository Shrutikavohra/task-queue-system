import os, asyncio, logging
from fastapi import FastAPI, HTTPException, BackgroundTasks, Request, status, Query
from fastapi.responses import JSONResponse
from src.schemas import TaskCreate, TaskResponse, TaskDetail
from src.core.task_queue import TaskQueue
from src.models.db import init_db, AsyncSessionLocal, tasks_table
from sqlalchemy import select
from datetime import datetime, timedelta
from src.utils.idutils import generate_uuid

app = FastAPI(title="Task Queue API")
QUEUE = TaskQueue()

@app.on_event("startup")
async def startup():
    logging.info("Initializing DB...")
    await init_db()

@app.post("/api/v1/tasks", response_model=TaskResponse, status_code=201)
async def create_task(payload: TaskCreate):
    task_id = generate_uuid()
    task_dict = {
        "id": task_id,
        "task_type": payload.task_type,
        "payload": payload.payload,
        "max_retries": payload.retry_config.max_retries
    }
    if payload.callback_url:
        task_dict["payload"]["callback_url"] = str(payload.callback_url)
    delay = 0
    tid = await QUEUE.enqueue(task_dict, priority=payload.priority, delay_seconds=delay)
    resp = TaskResponse(
        task_id=tid,
        status="queued",
        created_at=datetime.utcnow(),
        estimated_completion=(datetime.utcnow() + timedelta(seconds=60))
    )
    return resp

@app.get("/api/v1/tasks/{task_id}", response_model=TaskDetail)
async def get_task(task_id: str):
    async with AsyncSessionLocal() as session:
        r = await session.execute(select(tasks_table).where(tasks_table.c.id == task_id))
        row = r.first()
        if not row:
            raise HTTPException(status_code=404, detail="Task not found")
        return dict(row._mapping)

@app.get("/api/v1/tasks")
async def list_tasks(status: str = Query(None), priority: str = Query(None), limit: int = 50, offset: int = 0):
    async with AsyncSessionLocal() as session:
        q = select(tasks_table)
        if status:
            q = q.where(tasks_table.c.status == status)
        if priority:
            q = q.where(tasks_table.c.priority == priority)
        q = q.order_by(tasks_table.c.created_at.desc()).limit(limit).offset(offset)
        r = await session.execute(q)
        rows = r.fetchall()
        items = [dict(x._mapping) for x in rows]
        return {"items": items, "count": len(items)}

@app.delete("/api/v1/tasks/{task_id}")
async def delete_task(task_id: str):
    async with AsyncSessionLocal() as session:
        r = await session.execute(select(tasks_table).where(tasks_table.c.id==task_id))
        row = r.first()
        if not row:
            raise HTTPException(404, "Task not found")
        await session.execute(update(tasks_table).where(tasks_table.c.id==task_id).values(status="cancelled", completed_at=datetime.utcnow()))
        await session.commit()
        return JSONResponse(status_code=200, content={"task_id": task_id, "status": "cancelled"})

@app.get("/api/v1/health")
async def health():
    import redis
    from src.models.db import engine
    try:
        redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
        r = redis.Redis.from_url(redis_url)
        r.ping()
        async with AsyncSessionLocal() as session:
            await session.execute("SELECT 1")
        return {"status": "ok"}
    except Exception as e:
        return JSONResponse(status_code=503, content={"status": "down", "reason": str(e)})

@app.get("/api/v1/metrics")
async def metrics():
    import redis
    rr = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"))
    queue_len = rr.zcard("task_queue")
    dlq_len = rr.llen("task_deadletter")
    processing = rr.scard("task_processing")
    return {"queue_len": queue_len, "processing": processing, "dlq_len": dlq_len}