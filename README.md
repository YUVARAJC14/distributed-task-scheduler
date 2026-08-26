# Distributed Task Scheduler

A distributed, retry-aware background job processing system — a simplified take on tools like Celery or Sidekiq. Built with FastAPI, RabbitMQ, and Postgres, with an independently-deployable producer/consumer architecture.

## What it does

Any client can submit a job through a REST API. The job is queued asynchronously, picked up by a separate worker process, executed, and automatically retried with exponential backoff if it fails — up to a configurable limit, after which it's routed to a dead-letter queue for inspection. Jobs also support priority, so urgent work gets processed ahead of routine work.

## Architecture

```
FastAPI (producer)  --->  RabbitMQ  --->  Worker (consumer)  --->  Postgres
     |                   priority queue         |                job state
     |                   + DLX retries          |
     +----------------------------------------> Postgres (writes job row)
```

- **FastAPI producer** — accepts `POST /jobs`, writes a job row to Postgres (`status=PENDING`), publishes a message to RabbitMQ.
- **RabbitMQ** — message broker. The main queue uses `x-max-priority` so higher-priority jobs are delivered first. Retries are handled via a **TTL + dead-letter-exchange pattern** (see below) — no polling, no external scheduler.
- **Worker (consumer)** — a standalone process that consumes from the main queue, executes the job, and updates Postgres. Runs independently of the API, so it can be scaled or restarted without touching the producer.
- **Postgres** — source of truth for job state (`pending`, `running`, `success`, `failed`, `dead`), independent of whatever's currently happening inside the queue.

The producer and worker are deliberately decoupled processes — not threads inside one app — so they can scale independently in production, exactly like real task queue systems.

## The retry mechanism

RabbitMQ has no built-in "retry in N seconds" feature, so the delay is built using a **TTL + dead-letter-exchange (DLX) trick**:

1. When a job fails, instead of immediately republishing it, the worker publishes it to one of several **retry queues** — one per backoff stage (5s, 30s, 2min).
2. Each retry queue has **no consumer** and a fixed **queue-level TTL** matching its stage. Messages just sit there.
3. When a message's TTL expires, RabbitMQ automatically dead-letters it back into the main exchange, and it's redelivered to a worker.
4. If a job exceeds its configured `max_retries`, it's routed to a permanent `dead_letter_queue` instead, and its Postgres status is set to `DEAD`.

Using **one queue per backoff stage** (rather than a single shared queue with different per-message TTLs) was a deliberate fix for a real bug encountered during development — see below.

## Setup

```bash
pip install -r requirements.txt
```

Create a `.env` file:
```
DATABASE_URL=postgresql+psycopg://user:pass@host/dbname
RABBITMQ_URL=amqps://user:pass@host/vhost
MAX_RETRIES=3
```

Run the API and worker in separate terminals:
```bash
uvicorn app.main:app --reload
python -m app.worker
```

## API

- `POST /jobs` — submit a job: `{"task_name": str, "payload": dict, "priority": int (0-10), "max_retries": int}`
- `GET /jobs/{job_id}` — check job status, retry count, and last error

Interactive docs available at `/docs` (Swagger UI).

## Testing

```bash
pytest -v
```

The suite mocks RabbitMQ exchanges and uses an in-memory SQLite database, so tests run fast and don't depend on live infrastructure. Coverage includes job submission, status lookup, retry-count incrementing, and dead-letter routing.

## Deployment

The API is deployed on Render's free tier. The worker runs locally rather than on a paid Render Background Worker instance — a deliberate cost decision at this project stage (Render's Background Worker pricing starts at $7/mo, with no free tier as of 2026), not a limitation of the architecture. The worker code is already structured to run as an independent service; deploying it is a configuration change, not a code change.

## Real bugs hit during development

**1. RabbitMQ queue arguments are immutable once declared.**
Redeclaring an existing queue with different arguments (e.g. a different `x-max-priority`) throws `PRECONDITION_FAILED`. Queues have to be deleted and recreated to change their configuration — there's no in-place alter.

**2. Neon Postgres silently drops idle connections.**
Neon's serverless compute suspends after inactivity, closing open connections without warning. SQLAlchemy's default pool doesn't detect this until a query fails mid-flight (`SSL connection has been closed unexpectedly`). Fixed with `pool_pre_ping=True` (test each connection before use) and `pool_recycle=300` (proactively recycle connections every 5 minutes).

**3. Head-of-line blocking with per-message TTL.**
The original design used a single shared retry queue with a different per-message TTL for each backoff stage. RabbitMQ only checks for expired messages **at the head of the queue** — so a short-TTL message queued behind a long-TTL message wouldn't expire until the one in front of it did, causing retries to silently stall for minutes. Diagnosed by inspecting queue depths directly in the RabbitMQ management UI rather than guessing from application logs. Fixed by redesigning to **one queue per backoff stage**, each with a fixed queue-level TTL — since every message in a given queue shares the same TTL, messages always expire in arrival order, eliminating the blocking entirely.

## Tech stack

FastAPI, aio-pika, RabbitMQ (CloudAMQP), SQLAlchemy, Postgres (Neon), pytest, pytest-asyncio, Render.