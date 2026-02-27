# 🏗️ Task Queue System Architecture

## 📘 Overview
This document describes the architecture of the **Task Queue System**, a distributed job processing service designed to handle asynchronous workloads with prioritization, retries, and persistence.

The system enables external clients to submit tasks through a REST API, which are then processed asynchronously by worker nodes.  
Core principles:
- **Scalability**
- **Reliability**
- **Fault Tolerance**
- **Observability**

---

## ⚙️ Core Components

::contentReference[oaicite:1]{index=1}


| Component | Description |
|------------|-------------|
| **FastAPI API Service** | Accepts incoming task requests, persists metadata in PostgreSQL, and enqueues task IDs into Redis. |
| **Redis Broker** | Manages in-memory task queues using *sorted sets* for priority ordering and *sets/lists* for processing and dead-letter tracking. |
| **PostgreSQL Database** | Persists task metadata, payload, results, retries, and execution logs. Enables querying and recovery. |
| **Worker Service** | Continuously polls Redis for pending tasks, executes them, retries on failure, and updates results back to PostgreSQL. |
| **Callback/Webhook** | Notifies external systems about task completion or failure. |
| **Metrics & Health APIs** | Expose queue stats and service health for observability. |

---

## 🧩 High-Level Architecture Diagram

```text
┌───────────────────────────────────────────────────────────────┐
│                           Client                              │
│   (Frontend, Webhooks, External Integrations, CLI Tools)       │
└───────────────┬───────────────────────────────────────────────┘
                │  REST API Calls (submit / check status)
                ▼
         ┌────────────────────────────────────┐
         │          FastAPI Service           │
         │  • /api/v1/tasks endpoints         │
         │  • Persists metadata in Postgres   │
         │  • Enqueues ID in Redis            │
         └────────────────────────────────────┘
                │ Redis enqueue (ZADD)
                ▼
         ┌────────────────────────────────────┐
         │              Redis                 │
         │  • Sorted Set for priority queues  │
         │  • Delayed Queue for scheduling    │
         │  • DLQ for failed tasks            │
         └────────────────────────────────────┘
                │ Dequeue (ZRANGE + ZREM)
                ▼
         ┌────────────────────────────────────┐
         │             Worker(s)              │
         │  • Poll Redis                      │
         │  • Process Task                    │
         │  • Retry + Backoff                 │
         │  • Update PostgreSQL               │
         │  • Send Webhook callback           │
         └────────────────────────────────────┘
                │
                ▼
         ┌────────────────────────────────────┐
         │            PostgreSQL              │
         │  • Tasks Table                     │
         │  • Executions Log                  │
         │  • Persistent State                │
         └────────────────────────────────────┘