import json
from fastapi import FastAPI, Depends
from sqlalchemy.orm import Session
from pydantic import BaseModel
import aio_pika

from app.database import Base, engine, get_db
from app.models import Job, JobStatus
from app.queue_setup import get_connection, setup_topology, ROUTING_KEY_TASK

app = FastAPI(title="Distributed Task Scheduler")
Base.metadata.create_all(bind=engine)

rabbit_connection = None
tasks_exchange = None


class JobSubmitRequest(BaseModel):
    task_name: str
    payload: dict
    priority: int = 5
    max_retries: int = 3


@app.on_event("startup")
async def startup():
    global rabbit_connection, tasks_exchange
    rabbit_connection = await get_connection()
    channel = await rabbit_connection.channel()
    tasks_exchange, _, _ = await setup_topology(channel)


@app.on_event("shutdown")
async def shutdown():
    await rabbit_connection.close()


@app.post("/jobs")
async def submit_job(req: JobSubmitRequest, db: Session = Depends(get_db)):
    job = Job(
        task_name=req.task_name, payload=req.payload,
        priority=req.priority, max_retries=req.max_retries,
        status=JobStatus.PENDING,
    )
    db.add(job)
    db.commit()
    db.refresh(job)

    message = aio_pika.Message(
        body=json.dumps({"job_id": job.id}).encode(),
        priority=req.priority,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    await tasks_exchange.publish(message, routing_key=ROUTING_KEY_TASK)
    return {"job_id": job.id, "status": job.status}


@app.get("/jobs/{job_id}")
def get_job(job_id: str, db: Session = Depends(get_db)):
    job = db.query(Job).filter(Job.id == job_id).first()
    if not job:
        return {"error": "job not found"}
    return {
        "id": job.id, "task_name": job.task_name, "status": job.status,
        "retry_count": job.retry_count, "error_message": job.error_message,
    }