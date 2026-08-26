import json
from unittest.mock import AsyncMock
import pytest

from app import worker as worker_module
from app.models import Job, JobStatus


class FakeMessage:
    """Stands in for aio_pika.IncomingMessage so we don't need a real broker."""
    def __init__(self, body: bytes):
        self.body = body
        self.ack = AsyncMock()

    def process(self, ignore_processed=True):
        class _Ctx:
            async def __aenter__(self_inner):
                return None
            async def __aexit__(self_inner, exc_type, exc, tb):
                return False
        return _Ctx()


@pytest.fixture()
def worker_db(monkeypatch, test_db):
    monkeypatch.setattr(worker_module, "SessionLocal", test_db)
    return test_db


def make_job(worker_db, **overrides):
    db = worker_db()
    defaults = {"task_name": "flaky_task", "payload": {}, "priority": 5, "max_retries": 1}
    defaults.update(overrides)
    job = Job(**defaults)
    db.add(job)
    db.commit()
    db.refresh(job)
    db.close()
    return job.id


def make_retry_exchanges():
    return {5000: AsyncMock(), 30000: AsyncMock(), 120000: AsyncMock()}


@pytest.mark.asyncio
async def test_process_message_success(worker_db, monkeypatch):
    job_id = make_job(worker_db)
    monkeypatch.setattr(worker_module, "run_task", AsyncMock(return_value={"result": "ok"}))

    message = FakeMessage(json.dumps({"job_id": job_id}).encode())
    retry_exchanges = make_retry_exchanges()
    dlx_exchange = AsyncMock()

    await worker_module.process_message(message, retry_exchanges, dlx_exchange)

    db = worker_db()
    job = db.query(Job).filter(Job.id == job_id).first()
    assert job.status == JobStatus.SUCCESS
    message.ack.assert_called_once()
    db.close()


@pytest.mark.asyncio
async def test_process_message_failure_retries(worker_db, monkeypatch):
    job_id = make_job(worker_db, max_retries=2)
    monkeypatch.setattr(worker_module, "run_task", AsyncMock(side_effect=RuntimeError("boom")))

    message = FakeMessage(json.dumps({"job_id": job_id}).encode())
    retry_exchanges = make_retry_exchanges()
    dlx_exchange = AsyncMock()

    await worker_module.process_message(message, retry_exchanges, dlx_exchange)

    db = worker_db()
    job = db.query(Job).filter(Job.id == job_id).first()
    assert job.status == JobStatus.PENDING
    assert job.retry_count == 1
    db.close()

    retry_exchanges[5000].publish.assert_called_once()
    dlx_exchange.publish.assert_not_called()


@pytest.mark.asyncio
async def test_process_message_exceeds_max_retries_goes_to_dlq(worker_db, monkeypatch):
    job_id = make_job(worker_db, max_retries=1, retry_count=1)
    monkeypatch.setattr(worker_module, "run_task", AsyncMock(side_effect=RuntimeError("boom")))

    message = FakeMessage(json.dumps({"job_id": job_id}).encode())
    retry_exchanges = make_retry_exchanges()
    dlx_exchange = AsyncMock()

    await worker_module.process_message(message, retry_exchanges, dlx_exchange)

    db = worker_db()
    job = db.query(Job).filter(Job.id == job_id).first()
    assert job.status == JobStatus.DEAD
    db.close()

    dlx_exchange.publish.assert_called_once()