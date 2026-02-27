# 🚀 Task Queue System — Distributed Job Processing (FastAPI + Redis + Postgres)

## 📘 Overview
This project implements a **scalable distributed task queue system** built with:
- **FastAPI** — RESTful API for submitting and managing tasks.
- **Redis** — Acts as a high-performance broker and in-memory queue.
- **PostgreSQL** — Stores persistent task metadata and execution logs.
- **Async Workers** — Poll tasks, process them, retry on failure, and report results.
- **Docker Compose** — For local orchestration of services.

This setup is part of the **Senior Python Engineer Assignment**, designed to demonstrate distributed systems design, asynchronous task handling, and observability.

---

## 🧩 Key Features
✅ Submit and track tasks via REST API  
✅ Priority queues (critical → low)  
✅ Delayed and scheduled tasks  
✅ Retries with exponential backoff  
✅ Dead-letter queue for failed tasks  
✅ Callback/webhook support  
✅ Health & metrics endpoints  
✅ Docker-based development environment  
✅ Extensible task processor architecture

---

## 🏗️ Architecture Diagram

::contentReference[oaicite:1]{index=1}


```text
          ┌──────────────┐
          │   Client     │
          │  (REST API)  │
          └──────┬───────┘
                 │ POST /tasks
                 ▼
        ┌──────────────────┐
        │   FastAPI API    │
        │ (Task Management)│
        └──────┬───────────┘
               │ Enqueue Task
               ▼
        ┌──────────────────┐
        │      Redis       │
        │  (Broker Queue)  │
        └──────┬───────────┘
               │ Dequeue
               ▼
        ┌──────────────────┐
        │     Worker(s)    │
        │ (Async Executor) │
        └──────┬───────────┘
               │ Update Status / Result
               ▼
        ┌──────────────────┐
        │   PostgreSQL     │
        │ (Task Metadata)  │
        └──────────────────┘