from pydantic import BaseModel, Field, HttpUrl
from typing import Any, Dict, Optional
from datetime import datetime

class RetryConfig(BaseModel):
    max_retries: int = 3
    retry_delay_seconds: int = 60
    exponential_backoff: bool = True

class TaskCreate(BaseModel):
    task_type: str
    priority: str = "normal"
    payload: Dict[str, Any]
    callback_url: Optional[HttpUrl] = None
    timeout_seconds: Optional[int] = 300
    retry_config: RetryConfig = RetryConfig()

class TaskResponse(BaseModel):
    task_id: str
    status: str
    created_at: datetime
    estimated_completion: Optional[datetime] = None

class TaskDetail(BaseModel):
    task_id: str = Field(..., alias="id")
    task_type: str
    priority: str
    payload: Dict[str, Any]
    result: Optional[Dict[str, Any]]
    status: str
    created_at: datetime
    started_at: Optional[datetime]
    completed_at: Optional[datetime]
    retry_count: int
    max_retries: int
    error_message: Optional[str]