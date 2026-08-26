import json
import asyncio
import random
import aio_pika
from sqlalchemy.orm import Session

from app.database import SessionLocal
from app.models import Job, JobStatus
from app.queue_setup import (
    get_connection, setup_topology, TASKS_QUEUE, ROUTING_KEY_DEAD,
)

BACKOFF_SCHEDULE_MS = [5000, 30000, 120000]  # 5s, 30s, 2min


async def run_task(task_name: str, payload: dict):
    """Simulated work — swap for real logic later."""
    if task_name == "flaky_task" and random.random() < 0.6:
        raise RuntimeError("Simulated transient failure")
    await asyncio.sleep(1)
    return {"result": "ok"}


async def process_message(message: aio_pika.IncomingMessage, retry_exchanges, dlx_exchange):
    async with message.process(ignore_processed=True):
        data = json.loads(message.body)
        job_id = data["job_id"]

        db: Session = SessionLocal()
        job = db.query(Job).filter(Job.id == job_id).first()
        if not job:
            await message.ack()
            db.close()
            return

        job.status = JobStatus.RUNNING
        db.commit()

        try:
            await run_task(job.task_name, job.payload)
            job.status = JobStatus.SUCCESS
            job.error_message = None
            db.commit()
            await message.ack()
            print(f"Job {job_id} succeeded")

        except Exception as e:
            job.retry_count += 1
            job.error_message = str(e)

            if job.retry_count <= job.max_retries:
                job.status = JobStatus.PENDING
                db.commit()
                backoff_ms = BACKOFF_SCHEDULE_MS[min(job.retry_count - 1, len(BACKOFF_SCHEDULE_MS) - 1)]
                stage_exchange = retry_exchanges[backoff_ms]
                await stage_exchange.publish(
                    aio_pika.Message(body=message.body, delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
                    routing_key="retry",
                )
                await message.ack()
                print(f"Job {job_id} failed (attempt {job.retry_count}), retrying in {backoff_ms}ms")
            else:
                job.status = JobStatus.DEAD
                db.commit()
                await dlx_exchange.publish(
                    aio_pika.Message(body=message.body, delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
                    routing_key=ROUTING_KEY_DEAD,
                )
                await message.ack()
                print(f"Job {job_id} exceeded max retries -> DLQ")

        db.close()


async def main():
    connection = await get_connection()
    channel = await connection.channel()
    await channel.set_qos(prefetch_count=5)
    _, retry_exchanges, dlx_exchange = await setup_topology(channel)
    tasks_queue = await channel.get_queue(TASKS_QUEUE)

    print("Worker started, waiting for jobs...")
    await tasks_queue.consume(lambda msg: process_message(msg, retry_exchanges, dlx_exchange))
    await asyncio.Future()  # block forever


if __name__ == "__main__":
    asyncio.run(main())