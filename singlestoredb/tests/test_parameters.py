"""Offline cursor parameter tests for signed TIME durations and floats."""
import datetime
from typing import Any

import pytest

from singlestoredb.converters import timedelta_fromisoformat
from singlestoredb.http.connection import encode_timedelta
from singlestoredb.mysql import connect
from singlestoredb.mysql.err import ProgrammingError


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


FLOAT_TYPES = ['float', 'numpy.float16', 'numpy.float32', 'numpy.float64']


def make_float(type_name: str, value: Any) -> Any:
    """Build a Python or NumPy float."""
    if type_name == 'float':
        return float(value)
    np = pytest.importorskip('numpy')
    return getattr(np, type_name.split('.')[1])(value)


@pytest.mark.parametrize('type_name', FLOAT_TYPES)
def test_mogrify_float(type_name: str) -> None:
    """Bind a number, not the repr of a NumPy 2 scalar."""
    cursor = connect(defer_connect=True).cursor()

    for value, literal in [('1.5', '1.5e0'), ('-0.1', '-0.1e0'), ('1e-07', '1e-07')]:
        args = (make_float(type_name, value),)
        assert cursor.mogrify('SELECT %s', args) == f'SELECT {literal}'


@pytest.mark.parametrize('value', ['nan', 'inf', '-inf'])
@pytest.mark.parametrize('type_name', FLOAT_TYPES)
def test_mogrify_rejects_nan_and_inf(type_name: str, value: str) -> None:
    """Raise for values that have no SQL literal."""
    cursor = connect(defer_connect=True).cursor()

    with pytest.raises(ProgrammingError, match=f'{value} can not be used'):
        cursor.mogrify('SELECT %s', (make_float(type_name, value),))


@pytest.mark.parametrize(
    'value, option',
    [('nan', 'nan_as_null'), ('inf', 'inf_as_null'), ('-inf', 'inf_as_null')],
)
@pytest.mark.parametrize('type_name', FLOAT_TYPES)
def test_mogrify_nan_and_inf_as_null(type_name: str, value: str, option: str) -> None:
    """Apply nan_as_null and inf_as_null to every float type."""
    options: Any = {option: True}
    cursor = connect(defer_connect=True, **options).cursor()

    args = (make_float(type_name, value), make_float(type_name, 1.5))
    assert cursor.mogrify('SELECT %s, %s', args) == 'SELECT NULL, 1.5e0'
