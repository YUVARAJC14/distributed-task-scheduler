import pytest
from unittest.mock import AsyncMock
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from fastapi.testclient import TestClient

from app.database import Base, get_db
from app import main as main_module


@pytest.fixture()
def test_db():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    TestingSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    Base.metadata.create_all(bind=engine)

    def override_get_db():
        db = TestingSessionLocal()
        try:
            yield db
        finally:
            db.close()

    main_module.app.dependency_overrides[get_db] = override_get_db
    yield TestingSessionLocal
    main_module.app.dependency_overrides.clear()
    Base.metadata.drop_all(bind=engine)


@pytest.fixture()
def client(test_db, monkeypatch):
    mock_exchange = AsyncMock()
    monkeypatch.setattr(main_module, "tasks_exchange", mock_exchange)
    # NOT using `with TestClient(...)` on purpose — that would trigger the
    # real startup event and try connecting to actual CloudAMQP.
    c = TestClient(main_module.app)
    yield c, mock_exchange