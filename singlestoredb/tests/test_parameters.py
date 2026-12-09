"""Offline cursor parameter tests for signed TIME durations."""
import datetime
from typing import Any
from typing import List
from typing import Optional
from typing import Tuple

import pytest

from singlestoredb.converters import timedelta_fromisoformat
from singlestoredb.http.connection import convert_special_params
from singlestoredb.http.connection import encode_timedelta
from singlestoredb.mysql import connect

try:
    import numpy as np
except ImportError:
    np = None

try:
    import pandas as pd
except ImportError:
    pd = None


CASES = [
    (datetime.timedelta(microseconds=-1), '-00:00:00.000001'),
    (datetime.timedelta(seconds=-1), '-00:00:01'),
    (datetime.timedelta(minutes=-1), '-00:01:00'),
    (datetime.timedelta(hours=-1), '-01:00:00'),
    (datetime.timedelta(hours=-25, seconds=-17), '-25:00:17'),
    (datetime.timedelta(seconds=-1, microseconds=-123456), '-00:00:01.123456'),
    (datetime.timedelta(days=-2), '-48:00:00'),
    (datetime.timedelta(0), '00:00:00'),
    (datetime.timedelta(microseconds=1), '00:00:00.000001'),
    (datetime.timedelta(hours=25, seconds=17), '25:00:17'),
]


@pytest.mark.parametrize('duration, literal', CASES)
def test_mogrify_preserves_timedelta_sign_and_magnitude(
    duration: datetime.timedelta, literal: str,
) -> None:
    """Bind the correct TIME literal without opening a database connection."""
    connection = connect(defer_connect=True)
    cursor = connection.cursor()

    assert cursor.mogrify('SELECT %s', (duration,)) == f"SELECT '{literal}'"
    assert timedelta_fromisoformat(literal) == duration


@pytest.mark.parametrize('duration, literal', CASES)
def test_http_encode_timedelta_preserves_sign_and_magnitude(
    duration: datetime.timedelta, literal: str,
) -> None:
    """The HTTP API encoder writes the same TIME literal."""
    assert encode_timedelta(duration) == literal


def _ns_cases() -> List[Tuple[Any, Optional[str]]]:
    """numpy and pandas temporal values, and the literal each binds as."""
    if np is None or pd is None:
        return []
    time_max = (838 * 3600 + 59 * 60 + 59) * 10**9 + 999999999
    return [
        (
            np.datetime64('2026-01-02T03:04:05.123456789', 'ns'),
            '2026-01-02 03:04:05.123456789',
        ),
        (
            np.datetime64('2026-01-02T03:04:05.123456000', 'ns'),
            '2026-01-02 03:04:05.123456',
        ),
        (np.datetime64('2026-01-02T03:04:05', 'ns'), '2026-01-02 03:04:05'),
        (
            np.datetime64('1969-12-31T23:59:59.999999999', 'ns'),
            '1969-12-31 23:59:59.999999999',
        ),
        (np.datetime64('2026-01-02T03:04:05', 's'), '2026-01-02 03:04:05'),
        (np.datetime64('2026-01-02T03:04:05.000001', 'us'), '2026-01-02 03:04:05.000001'),
        (np.datetime64('9999-12-31T23:59:59.999999', 'us'), '9999-12-31 23:59:59.999999'),
        (np.datetime64('1000-01-01T00:00:00', 's'), '1000-01-01 00:00:00'),
        (np.datetime64('2026-01-02', 'D'), '2026-01-02 00:00:00'),
        (np.datetime64('NaT', 's'), None),
        (np.datetime64('NaT', 'ns'), None),
        (np.timedelta64(-1, 'ns'), '-00:00:00.000000001'),
        (np.timedelta64(1, 'us'), '00:00:00.000001'),
        (np.timedelta64(-3600, 's'), '-01:00:00'),
        (np.timedelta64(time_max, 'ns'), '838:59:59.999999999'),
        (np.timedelta64(-time_max, 'ns'), '-838:59:59.999999999'),
        (np.timedelta64(2, 'D'), '48:00:00'),
        (np.timedelta64(1500, 'ms'), '00:00:01.500000'),
        (np.timedelta64('NaT', 'ns'), None),
        (pd.Timestamp('2026-01-02 03:04:05.123456789'), '2026-01-02 03:04:05.123456789'),
        (pd.Timestamp('2026-01-02 03:04:05.123456'), '2026-01-02 03:04:05.123456'),
        (pd.Timestamp('2026-01-02 03:04:05'), '2026-01-02 03:04:05'),
        # tz-aware values bind their wall-clock time, as datetime does
        (
            pd.Timestamp('2026-01-02 03:04:05.000000001', tz='America/New_York'),
            '2026-01-02 03:04:05.000000001',
        ),
        (pd.NaT, None),
        (pd.Timedelta(-1, 'ns'), '-00:00:00.000000001'),
        (pd.Timedelta(hours=-25, seconds=-17, nanoseconds=-5), '-25:00:17.000000005'),
        (pd.Timedelta(microseconds=1), '00:00:00.000001'),
        (pd.Timedelta(0), '00:00:00'),
    ]


@pytest.mark.skipif(np is None or pd is None, reason='numpy and pandas are required')
@pytest.mark.parametrize('value, literal', _ns_cases())
def test_mogrify_numpy_and_pandas_temporal(value: Any, literal: Optional[str]) -> None:
    """numpy and pandas values keep their nanoseconds; NaT binds as NULL."""
    cursor = connect(defer_connect=True).cursor()
    expected = 'NULL' if literal is None else f"'{literal}'"
    assert cursor.mogrify('SELECT %s', (value,)) == f'SELECT {expected}'


@pytest.mark.skipif(np is None or pd is None, reason='numpy and pandas are required')
@pytest.mark.parametrize('value, literal', _ns_cases())
def test_http_encode_numpy_and_pandas_temporal(
    value: Any, literal: Optional[str],
) -> None:
    """The HTTP API sends the same literal, or null."""
    assert convert_special_params((value,)) == (literal,)
