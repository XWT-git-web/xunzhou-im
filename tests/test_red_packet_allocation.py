"""Unit tests for integer-fen red packet allocation algorithms."""

import random

import pytest
from red_packet_service.allocation import allocate_normal, allocate_random


def test_allocate_normal_exact_and_remainder() -> None:
    assert allocate_normal(100, 4) == [25, 25, 25, 25]
    assert allocate_normal(100, 3) == [34, 33, 33]
    assert allocate_normal(5, 5) == [1, 1, 1, 1, 1]
    assert allocate_normal(888, 1) == [888]


def test_allocate_random_conservation_and_bounds() -> None:
    rng = random.Random(42)
    for total_amount, total_count in [(1000, 10), (500, 7), (10_000, 50), (20, 10)]:
        shares = allocate_random(total_amount, total_count, rng=rng)
        assert len(shares) == total_count
        assert sum(shares) == total_amount
        assert all(share >= 1 for share in shares)


def test_allocate_random_edge_cases() -> None:
    assert allocate_random(200, 1) == [200]
    # When remaining < total_count, falls back to normal equal-plus-remainder split
    assert allocate_random(5, 3) == [2, 2, 1]
    assert allocate_random(3, 3) == [1, 1, 1]


def test_allocate_random_is_deterministic_with_seed() -> None:
    first = allocate_random(1000, 10, rng=random.Random(2026))
    second = allocate_random(1000, 10, rng=random.Random(2026))
    assert first == second


@pytest.mark.parametrize(
    ("total_amount", "total_count"),
    [(0, 1), (-10, 2), (10, 0), (10, -1), (3, 5)],
)
def test_allocate_invalid_inputs_raise(total_amount: int, total_count: int) -> None:
    with pytest.raises(ValueError):
        allocate_normal(total_amount, total_count)
    with pytest.raises(ValueError):
        allocate_random(total_amount, total_count)
