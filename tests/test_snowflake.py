"""Unit tests for the distributed 64-bit Snowflake ID generator."""

import pytest
from xunzhou.foundation.ids.snowflake import (
    DEFAULT_EPOCH_MS,
    ClockRollbackError,
    SnowflakeGenerator,
)


def test_snowflake_monotonic_unique_and_decodable() -> None:
    now_ms = DEFAULT_EPOCH_MS + 1_000_000
    gen = SnowflakeGenerator(worker_id=7, data_center_id=3, clock=lambda: now_ms)

    ids = [gen.next_id() for _ in range(100)]
    assert len(set(ids)) == 100
    assert ids == sorted(ids)

    parts = gen.decode(ids[0])
    assert parts.timestamp_ms == now_ms
    assert parts.worker_id == 7
    assert parts.data_center_id == 3
    assert parts.sequence == 0

    last_parts = gen.decode(ids[-1])
    assert last_parts.sequence == 99


def test_snowflake_clock_rollback_raises() -> None:
    current = [DEFAULT_EPOCH_MS + 5_000]
    gen = SnowflakeGenerator(worker_id=1, data_center_id=1, clock=lambda: current[0])
    gen.next_id()

    current[0] -= 5
    with pytest.raises(ClockRollbackError):
        gen.next_id()


@pytest.mark.parametrize(("worker_id", "dc_id"), [(-1, 0), (32, 0), (0, -1), (0, 32)])
def test_snowflake_bounds_validation(worker_id: int, dc_id: int) -> None:
    with pytest.raises(ValueError):
        SnowflakeGenerator(worker_id=worker_id, data_center_id=dc_id)
