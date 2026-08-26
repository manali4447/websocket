import os
import uuid

import pytest

os.environ.setdefault("DEFAULT_TENANT_ID", "00000000-0000-4000-8000-000000000001")
os.environ.setdefault("DEFAULT_USER_ID", "00000000-0000-4000-8000-000000000002")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379")


@pytest.fixture
def tenant_id() -> uuid.UUID:
    return uuid.uuid4()


@pytest.fixture
def user_id() -> uuid.UUID:
    return uuid.uuid4()
