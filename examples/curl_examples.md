# 🧪 Task Queue API — Example cURL Commands

This document provides quick examples for testing your **Task Queue System (FastAPI + Redis + PostgreSQL)**  
using `curl` from your local terminal.

> Base URL: `http://localhost:8000/api/v1`

---

## 🧩 1️⃣ Create a New Task

Creates a high-priority data processing task with callback support.

```bash
curl -X POST "http://localhost:8000/api/v1/tasks" \
  -H "Content-Type: application/json" \
  -d '{
        "task_type": "data_processing",
        "priority": "high",
        "payload": {
            "items": 10,
            "info": "sample job",
            "callback_url": "https://httpbin.org/post"
        },
        "retry_config": {
            "max_retries": 3,
            "retry_delay_seconds": 30,
            "exponential_backoff": true
        },
        "timeout_seconds": 120
      }'