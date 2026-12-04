"""ClickHouse needs a password: 127.0.0.1 is shared by every local user and every browser tab."""

from __future__ import annotations

import clickhouse_connect
import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from .conftest import CLICKHOUSE_HOST, CLICKHOUSE_PORT

pytestmark = pytest.mark.integration


def test_default_user_without_password_is_refused():
    with pytest.raises(DatabaseError, match="Authentication failed|516"):
        clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST, port=CLICKHOUSE_PORT, username="default", password=""
        )
