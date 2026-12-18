import os
import uuid

import psycopg
import pytest

DSN = os.environ.get("TEST_DATABASE_URL")


@pytest.fixture
def dsn():
    if not DSN:
        pytest.skip("set TEST_DATABASE_URL to run database tests")
    return DSN


@pytest.fixture
def schema(dsn):
    name = "t_" + uuid.uuid4().hex[:8]
    yield name
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f'DROP SCHEMA IF EXISTS "{name}" CASCADE')
