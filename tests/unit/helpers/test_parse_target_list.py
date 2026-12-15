"""Unit tests for parse_target_list."""

import pytest

from smus_cicd.helpers.utils import parse_target_list


@pytest.mark.parametrize(
    "raw, expected",
    [
        (None, []),
        ("", []),
        (" , ", []),
        ("dev", ["dev"]),
        (" a , b ", ["a", "b"]),
        ("a,,b,", ["a", "b"]),
        ("a,b,a", ["a", "b"]),
        ("b,a,b,a", ["b", "a"]),
    ],
)
def test_parse_target_list(raw, expected):
    assert parse_target_list(raw) == expected
