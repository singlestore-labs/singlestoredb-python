#!/usr/bin/env python
# type: ignore
"""Offline tests for decoding DATETIME(9), TIMESTAMP(9) and TIME(9) values."""
import datetime
import io
import json
import os
import struct
import types
import warnings
from collections.abc import Sequence
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple

import pytest

import singlestoredb as s2
from singlestoredb import converters
from singlestoredb.mysql import connect
from singlestoredb.mysql import connection as mysql_connection
from singlestoredb.mysql.converters import conversions
from singlestoredb.utils.results import Description
from singlestoredb.utils.results import format_results
from singlestoredb.utils.results import get_schema
from singlestoredb.warnings import NanosecondTruncationWarning

try:
    import numpy as np
    has_numpy = True
except ImportError:
    has_numpy = False

try:
    import pandas  # noqa: F401
    has_pandas = True
except ImportError:
    has_pandas = False

try:
    import polars as pl
    has_polars = True
except ImportError:
    has_polars = False

try:
    import pyarrow as pa
    has_pyarrow = True
except ImportError:
    has_pyarrow = False


MODES = ['pure']
if mysql_connection._singlestoredb_accel is not None:
    MODES.append('accel')

DATAFRAME_TYPES = ['numpy', 'pandas', 'polars', 'arrow']

dt = datetime.datetime
td = datetime.timedelta
TIME_MAX = td(hours=838, minutes=59, seconds=59, microseconds=999999)

# (name, type code, scale)
COLUMNS = [
    ('dt9', 12, 9),
    ('ts9', 7, 9),
    ('t9', 11, 9),
    ('dt6', 12, 6),
    ('t0', 11, 0),
]

# Text protocol values, and what the scalar result types decode them to.
CORPUS: List[Tuple[Tuple[Optional[str], ...], Tuple[Any, ...]]] = [
    (
        (
            '2026-01-02 03:04:05.123456789', '2026-01-02 03:04:05.123456000',
            '-838:59:59.999999999', '2026-01-02 03:04:05.123456', '12:34:56',
        ),
        (
            dt(2026, 1, 2, 3, 4, 5, 123456), dt(2026, 1, 2, 3, 4, 5, 123456),
            -td(hours=838, minutes=59, seconds=59, microseconds=999999),
            dt(2026, 1, 2, 3, 4, 5, 123456), td(hours=12, minutes=34, seconds=56),
        ),
    ),
    (
        (
            '9999-12-31 23:59:59.999999999', '1970-01-01 00:00:01.000000000',
            '838:59:59.999999999', None, '-00:00:01',
        ),
        (
            dt(9999, 12, 31, 23, 59, 59, 999999), dt(1970, 1, 1, 0, 0, 1),
            td(hours=838, minutes=59, seconds=59, microseconds=999999),
            None, td(seconds=-1),
        ),
    ),
    (
        (
            '0000-00-00 00:00:00.000000000', None, '00:00:00.000000000',
            '0000-00-00 00:00:00.000000', None,
        ),
        (None, None, td(0), None, None),
    ),
    (
        (
            '2026-01-02 03:04:05.000000000', '2026-01-02 03:04:05.000000001',
            '-00:00:00.000000001', '2026-01-02 03:04:05.000000', '-838:59:59',
        ),
        (
            dt(2026, 1, 2, 3, 4, 5), dt(2026, 1, 2, 3, 4, 5), td(0),
            dt(2026, 1, 2, 3, 4, 5), -td(hours=838, minutes=59, seconds=59),
        ),
    ),
]

EXACT_ROWS = [
    (
        '2026-01-02 03:04:05.123456000', '2026-01-02 03:04:05.000000000',
        '-01:02:03.000001000', '2026-01-02 03:04:05.123456', '12:34:56',
    ),
    ('0000-00-00 00:00:00.000000000', None, None, None, None),
]

EOF_PACKET = b'\xfe\x00\x00\x02\x00'
# SERVER_STATUS_AUTOCOMMIT | SERVER_MORE_RESULTS_EXISTS
MORE_RESULTS_EOF_PACKET = b'\xfe\x00\x00\x0a\x00'


def _lcs(value: Optional[str]) -> bytes:
    """Encode a length-coded string."""
    if value is None:
        return b'\xfb'
    data = value.encode('ascii')
    assert len(data) < 251
    return bytes([len(data)]) + data


def _result_payloads(
    columns: Sequence[Tuple[str, int, int]],
    rows: Sequence[Sequence[Optional[str]]],
    more: bool = False,
) -> List[bytes]:
    """Build the packet payloads of a text protocol result set."""
    payloads = [bytes([len(columns)])]
    for name, type_code, scale in columns:
        payloads.append(
            b''.join(_lcs(x) for x in ('def', 'db', 't', 't', name, name)) +
            struct.pack('<BHIBHBxx', 12, 33, 64, type_code, 0, scale),
        )
    payloads.append(EOF_PACKET)
    payloads.extend(b''.join(_lcs(x) for x in row) for row in rows)
    payloads.append(MORE_RESULTS_EOF_PACKET if more else EOF_PACKET)
    return payloads


def _result_stream(
    columns: Sequence[Tuple[str, int, int]],
    rows: Sequence[Sequence[Optional[str]]],
    *more: Sequence[Sequence[Optional[str]]],
) -> bytes:
    """Build the packets of a text protocol result set, then one per ``more``."""
    sets = [rows, *more]
    payloads = []
    for i, x in enumerate(sets):
        payloads.extend(_result_payloads(columns, x, more=i < len(sets) - 1))
    return b''.join(
        struct.pack('<I', len(p))[:3] + bytes([(i + 1) % 256]) + p
        for i, p in enumerate(payloads)
    )


def _as_tuple(row: Any) -> Tuple[Any, ...]:
    if isinstance(row, dict):
        return tuple(row.values())
    return tuple(row)


def _fake_conn(mode: str, stream: bytes, **kwargs: Any) -> Any:
    """A connection that reads ``stream`` as the server's response."""
    conn = connect(defer_connect=True, pure_python=(mode == 'pure'), **kwargs)
    conn._rfile = io.BytesIO(stream)
    conn._sock = types.SimpleNamespace(
        settimeout=lambda timeout: None, sendall=lambda data: None,
    )
    conn._next_seq_id = 1
    return conn


def _read(
    mode: str,
    rows: Sequence[Sequence[Optional[str]]],
    columns: Sequence[Tuple[str, int, int]] = COLUMNS,
    unbuffered: bool = False,
    **kwargs: Any,
) -> Tuple[Any, List[Tuple[Any, ...]]]:
    """Decode a result set the way a cursor would, without a server."""
    conn = _fake_conn(mode, _result_stream(columns, rows), **kwargs)
    conn._read_query_result(unbuffered=unbuffered)
    result = conn._result
    if unbuffered:
        # The accelerated reader returns every remaining row without a count
        args = () if mode == 'pure' else (1,)
        out = []
        while True:
            row = result._read_rowdata_packet_unbuffered(*args)
            if row is None:
                break
            out.append(row)
    else:
        out = list(result.rows)
    return result, [_as_tuple(x) for x in out]


def _truncation_warnings(record: List[warnings.WarningMessage]) -> List[str]:
    return [
        str(x.message) for x in record
        if issubclass(x.category, NanosecondTruncationWarning)
    ]


@pytest.mark.parametrize(
    'value, expected, truncated', [
        ('2026-01-02 03:04:05.123456789', dt(2026, 1, 2, 3, 4, 5, 123456), True),
        ('2026-01-02T03:04:05.123456789', dt(2026, 1, 2, 3, 4, 5, 123456), True),
        ('2026-01-02 03:04:05.123456000', dt(2026, 1, 2, 3, 4, 5, 123456), False),
        ('2026-01-02 03:04:05.000000000', dt(2026, 1, 2, 3, 4, 5), False),
        ('9999-12-31 23:59:59.999999999', dt(9999, 12, 31, 23, 59, 59, 999999), True),
        ('2026-01-02 03:04:05.123456', dt(2026, 1, 2, 3, 4, 5, 123456), False),
        ('2026-01-02 03:04:05', dt(2026, 1, 2, 3, 4, 5), False),
        (b'2026-01-02 03:04:05.000000001', dt(2026, 1, 2, 3, 4, 5), True),
        ('0000-00-00 00:00:00.000000000', None, False),
        ('2026-02-31 03:04:05.123456789', '2026-02-31 03:04:05.123456789', False),
        (None, None, False),
    ],
)
def test_datetime_ns_or_none(value: Any, expected: Any, truncated: bool) -> None:
    assert converters.datetime_ns_or_none(value) == (expected, truncated)


@pytest.mark.parametrize(
    'value, expected, truncated', [
        ('838:59:59.999999999', TIME_MAX, True),
        ('-838:59:59.999999999', -TIME_MAX, True),
        ('-01:02:03.000001000', td(seconds=-3723, microseconds=-1), False),
        ('00:00:00.000000000', td(0), False),
        ('-00:00:00.000000001', td(0), True),
        ('12:34:56.123456', td(seconds=45296, microseconds=123456), False),
        ('12:34:56', td(hours=12, minutes=34, seconds=56), False),
        (b'1:02:03.000000500', td(hours=1, minutes=2, seconds=3), True),
        ('random crap', 'random crap', False),
        (None, None, False),
    ],
)
def test_timedelta_ns_or_none(value: Any, expected: Any, truncated: bool) -> None:
    assert converters.timedelta_ns_or_none(value) == (expected, truncated)


def test_zero_datetime_ns() -> None:
    assert converters.datetime_fromisoformat('0000-00-00 00:00:00.000000000') is None
    assert converters.datetime_fromisoformat('0000-00-00T00:00:00.000000000') is None


@pytest.mark.parametrize('mode', MODES)
@pytest.mark.parametrize('results_type', ['tuples', 'namedtuples', 'dicts'])
@pytest.mark.parametrize('unbuffered', [False, True])
def test_scalars_truncate_and_warn_once(
    mode: str, results_type: str, unbuffered: bool,
) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        _, rows = _read(
            mode, [x[0] for x in CORPUS],
            results_type=results_type, unbuffered=unbuffered,
        )

    assert rows == [x[1] for x in CORPUS]

    messages = _truncation_warnings(record)
    assert len(messages) == 1, messages
    assert "'dt9'" in messages[0], messages[0]
    assert 'CAST(`dt9` AS CHAR)' in messages[0], messages[0]


@pytest.mark.parametrize('mode', MODES)
@pytest.mark.parametrize('unbuffered', [False, True])
def test_no_warning_when_nothing_is_lost(mode: str, unbuffered: bool) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        _, rows = _read(mode, EXACT_ROWS, unbuffered=unbuffered)

    assert rows == [
        (
            dt(2026, 1, 2, 3, 4, 5, 123456), dt(2026, 1, 2, 3, 4, 5),
            -td(hours=1, minutes=2, seconds=3, microseconds=1),
            dt(2026, 1, 2, 3, 4, 5, 123456), td(hours=12, minutes=34, seconds=56),
        ),
        (None, None, None, None, None),
    ]
    assert _truncation_warnings(record) == []


@pytest.mark.parametrize('mode', MODES)
def test_warning_names_first_truncated_column(mode: str) -> None:
    rows = [(None, None, '00:00:00.000000001', None, None)] + \
        [x[0] for x in CORPUS]
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        _read(mode, rows)

    messages = _truncation_warnings(record)
    assert len(messages) == 1, messages
    assert "'t9'" in messages[0], messages[0]


@pytest.mark.parametrize('mode', MODES)
def test_warning_as_error_propagates(mode: str) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter('error', NanosecondTruncationWarning)
        with pytest.raises(NanosecondTruncationWarning):
            _read(mode, [x[0] for x in CORPUS])


@pytest.mark.parametrize('mode', MODES)
def test_warning_as_error_keeps_result_for_drain(mode: str) -> None:
    # The first of two result sets truncates; the second must still drain
    rows = [x[0] for x in CORPUS]
    conn = _fake_conn(mode, _result_stream(COLUMNS, rows, rows))
    with warnings.catch_warnings():
        warnings.simplefilter('error', NanosecondTruncationWarning)
        with pytest.raises(NanosecondTruncationWarning):
            conn._read_query_result()
        assert conn._result is not None
        assert conn._result.has_next
        assert len(conn._result.rows) == len(rows)
        # What _execute_command does before the next command, without warning
        conn.next_result(warn_ns=False)
    assert not conn._result.has_next
    assert conn._rfile.read() == b''


@pytest.mark.parametrize('mode', MODES)
def test_pure_and_accel_agree(mode: str) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', NanosecondTruncationWarning)
        _, expected = _read('pure', [x[0] for x in CORPUS])
        _, rows = _read(mode, [x[0] for x in CORPUS])
    assert rows == expected
    assert [[type(v) for v in x] for x in rows] == \
        [[type(v) for v in x] for x in expected]


@pytest.mark.parametrize('mode', MODES)
@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
def test_dataframes_keep_ns_strings(mode: str, results_type: str) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        _, rows = _read(mode, [x[0] for x in CORPUS], results_type=results_type)

    assert _truncation_warnings(record) == []

    for (raw, expected), row in zip(CORPUS, rows):
        # The scale-9 columns are left for the DataFrame builder to parse
        assert row[:3] == raw[:3]
        # Scale 0 and 6 decode as before (polars parses DATETIME itself)
        if results_type == 'polars':
            assert row[3] == raw[3]
        else:
            assert row[3] == expected[3]
        assert row[4] == expected[4]


@pytest.mark.parametrize('mode', MODES)
# polars replaces the 7, 10 and 12 converters, user ones included, on connect
@pytest.mark.parametrize('results_type', ['tuples', 'numpy', 'pandas', 'arrow'])
def test_user_converter_wins(mode: str, results_type: str) -> None:
    conv = dict(conversions)
    conv[12] = lambda x: ('custom', x)
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        _, rows = _read(
            mode, [CORPUS[0][0]], conv=conv, results_type=results_type,
        )

    assert rows[0][0] == ('custom', '2026-01-02 03:04:05.123456789')
    assert rows[0][3] == ('custom', '2026-01-02 03:04:05.123456')
    # Only the DATETIME converter was replaced; TIMESTAMP still truncates
    if results_type == 'tuples':
        assert rows[0][1] == dt(2026, 1, 2, 3, 4, 5, 123456)
        messages = _truncation_warnings(record)
        assert len(messages) == 1 and "'t9'" in messages[0], messages
    else:
        assert _truncation_warnings(record) == []


def test_scale_selects_decoder() -> None:
    result, _ = _read('pure', [], results_type='tuples')
    decoders = [x[1] for x in result.converters]
    assert decoders[3] is converters.datetime_or_none
    assert decoders[4] is converters.timedelta_or_none
    assert all(
        x not in (None, converters.datetime_or_none, converters.timedelta_or_none)
        for x in decoders[:3]
    ), decoders

    for results_type in DATAFRAME_TYPES:
        result, _ = _read('pure', [], results_type=results_type)
        decoders = [x[1] for x in result.converters]
        assert decoders[:3] == [None, None, None], (results_type, decoders)
        assert decoders[4] is converters.timedelta_or_none


@pytest.mark.parametrize('mode', MODES)
def test_invalid_values_are_returned_unchanged(mode: str) -> None:
    rows = [(
        '2026-02-31 03:04:05.123456789', '2026-13-01 03:04:05.123456789',
        '12:34:56.12345678x', None, None,
    )]
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        _, out = _read(mode, rows)
    assert out == [rows[0]]
    assert _truncation_warnings(record) == []


@pytest.mark.skipif('accel' not in MODES, reason='C extension is not available')
def test_accel_parses_ns_natively() -> None:
    # The default converter selects the extension's own parser; a Python
    # converter would be called per value instead.
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', NanosecondTruncationWarning)
        result, rows = _read('accel', [CORPUS[0][0]], results_type='tuples')
    assert [x[1] for x in result.converters][:3] == [
        converters.datetime_or_none,
        converters.datetime_or_none,
        converters.timedelta_or_none,
    ]
    assert rows == [CORPUS[0][1]]
    assert result._ns_truncated == ['dt9']


@pytest.mark.parametrize('mode', MODES)
def test_warns_once_per_result_set(mode: str) -> None:
    for _ in range(2):
        with warnings.catch_warnings(record=True) as record:
            warnings.simplefilter('always')
            _read(mode, [x[0] for x in CORPUS])
        assert len(_truncation_warnings(record)) == 1


#
# Data API
#

HTTP_COLUMNS = [
    {'name': 'dt9', 'dataType': 'DATETIME(9)', 'nullable': True},
    {'name': 'ts9', 'dataType': 'TIMESTAMP(9)', 'nullable': True},
    # The Data API reports TIME(n) as bare TIME, so the scale is inferred
    {'name': 't9', 'dataType': 'TIME', 'nullable': True},
    {'name': 'dt6', 'dataType': 'DATETIME(6)', 'nullable': True},
    {'name': 't6', 'dataType': 'TIME', 'nullable': True},
]

HTTP_ROWS = [
    [
        '2026-01-02 03:04:05.123456789', '2026-01-02 03:04:05.123456000',
        '-838:59:59.999999999', '2026-01-02 03:04:05.123456', '12:34:56.000001',
    ],
    [None, None, None, None, None],
]


def _http_execute(
    rows: List[List[Any]] = HTTP_ROWS,
    columns: List[Dict[str, Any]] = HTTP_COLUMNS,
    **kwargs: Any,
) -> Any:
    """Run a query against a canned Data API response."""
    conn = s2.connect('http://user:pw@localhost:9000/db', **kwargs)
    text = json.dumps({'results': [{'columns': columns, 'rows': rows}]})
    conn._sess.post = lambda *args, **kwargs: types.SimpleNamespace(
        status_code=200, text=text,
    )
    cur = conn.cursor()
    cur.execute('select * from t')
    return cur


def test_http_scalars_truncate_and_warn_once() -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        cur = _http_execute()

    assert [x.scale for x in cur.description] == [9, 9, 9, 6, 0]
    assert cur.fetchall() == (
        [
            (
                dt(2026, 1, 2, 3, 4, 5, 123456), dt(2026, 1, 2, 3, 4, 5, 123456),
                -td(hours=838, minutes=59, seconds=59, microseconds=999999),
                dt(2026, 1, 2, 3, 4, 5, 123456),
                td(hours=12, minutes=34, seconds=56, microseconds=1),
            ),
            (None, None, None, None, None),
        ]
    )
    messages = _truncation_warnings(record)
    assert len(messages) == 1, messages
    assert "'dt9'" in messages[0], messages[0]


def test_http_no_warning_when_nothing_is_lost() -> None:
    rows = [[
        '2026-01-02 03:04:05.123456000', None, '01:02:03.000000000',
        '2026-01-02 03:04:05.123456', '12:34:56',
    ]]
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        cur = _http_execute(rows)

    assert [x.scale for x in cur.description] == [9, 9, 9, 6, 0]
    assert cur.fetchall() == [(
        dt(2026, 1, 2, 3, 4, 5, 123456), None, td(hours=1, minutes=2, seconds=3),
        dt(2026, 1, 2, 3, 4, 5, 123456), td(hours=12, minutes=34, seconds=56),
    )]
    assert _truncation_warnings(record) == []


@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
def test_http_dataframes_keep_ns_strings(results_type: str) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        cur = _http_execute(results_type=results_type)

    assert _truncation_warnings(record) == []
    row = cur._results[0][0]
    assert list(row[:3]) == HTTP_ROWS[0][:3]
    assert row[4] == td(hours=12, minutes=34, seconds=56, microseconds=1)


def test_http_user_converter_wins() -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        cur = _http_execute(conv={12: lambda x: ('custom', x)})

    row = cur.fetchall()[0]
    assert row[0] == ('custom', '2026-01-02 03:04:05.123456789')
    assert row[3] == ('custom', '2026-01-02 03:04:05.123456')
    messages = _truncation_warnings(record)
    assert len(messages) == 1 and "'t9'" in messages[0], messages


@pytest.mark.parametrize('mode', MODES)
def test_warning_points_outside_the_package(mode: str) -> None:
    package_dir = os.path.dirname(os.path.abspath(s2.__file__))
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        _read(mode, [x[0] for x in CORPUS])
    [warning] = [
        x for x in record if issubclass(x.category, NanosecondTruncationWarning)
    ]
    # This module is in the package too, so the frame is pytest's
    assert not os.path.abspath(warning.filename).startswith(package_dir), \
        warning.filename


#
# DataFrame builders
#

FRAME_DESC = [
    Description('dt9', 12, None, None, None, 9, True, 0, 63),
    Description('ts9', 7, None, None, None, 9, True, 0, 63),
    Description('t9', 11, None, None, None, 9, True, 0, 63),
    Description('dt6', 12, None, None, None, 6, True, 0, 63),
    Description('id', 3, None, None, None, 0, False, 1, 63),
]

FRAME_ROWS = [
    (
        '2026-01-02 03:04:05.123456789', '1970-01-01 00:00:00.000000001',
        '-838:59:59.999999999', '2026-01-02 03:04:05.123456', 1,
    ),
    (None, '0000-00-00 00:00:00.000000000', None, None, 2),
    (
        '2262-04-11 23:47:16.854775807', '1677-09-21 00:12:43.145224193',
        '838:59:59.999999999', '2026-01-02 03:04:05.000000', 3,
    ),
    (
        '2026-01-02T03:04:05.000000000', '1969-12-31 23:59:59.999999999',
        '0:00:00.000000001', None, 4,
    ),
]

NS_MAX = 2**63 - 1


def _dt_ns(value: str) -> int:
    """Nanoseconds since the epoch of a 9-digit DATETIME string."""
    whole = datetime.datetime.strptime(value[:19], '%Y-%m-%d %H:%M:%S')
    return (whole - dt(1970, 1, 1)) // td(seconds=1) * 10**9 + int(value[20:])


TIME_MAX_NS = (838 * 3600 + 59 * 60 + 59) * 10**9 + 999999999

# Expected int64 nanoseconds, None for null
FRAME_EXPECTED = {
    'dt9': [_dt_ns(FRAME_ROWS[0][0]), None, NS_MAX, _dt_ns('2026-01-02 03:04:05.0')],
    'ts9': [1, None, -NS_MAX, -1],
    't9': [-TIME_MAX_NS, None, TIME_MAX_NS, 1],
    'id': [1, 2, 3, 4],
}
assert _dt_ns(FRAME_ROWS[2][0]) == NS_MAX
assert _dt_ns(FRAME_ROWS[2][1]) == -NS_MAX


def _format(
    results_type: str, desc: List[Description], rows: Any, single: bool = False,
) -> Any:
    """Build a result the way the cursors do, with a cached schema."""
    return format_results(
        results_type, desc, rows, single=single,
        schema=get_schema(results_type, desc),
    )


def _frame_rows(results_type: str) -> List[Tuple[Any, ...]]:
    """Rows as the decoders leave them for ``results_type``."""
    if results_type == 'polars':
        # polars parses DATETIME(6) itself
        return FRAME_ROWS
    return [
        x[:3] + (converters.datetime_or_none(x[3]),) + x[4:] for x in FRAME_ROWS
    ]


def _column(out: Any, results_type: str, name: str) -> Tuple[str, List[Any]]:
    """Return the dtype name and int64 values (None for null) of a column."""
    if results_type in ('numpy', 'pandas'):
        col = out[name] if results_type == 'numpy' else out[name].to_numpy()
        if col.dtype.kind in 'mM':
            return str(col.dtype), [
                None if np.isnat(x) else int(x.view(np.int64)) for x in col
            ]
        return str(col.dtype), [int(x) for x in col]
    if results_type == 'polars':
        col = out[name]
        return str(col.dtype), col.cast(pl.Int64).to_list()
    col = out.column(name)
    return str(col.type), col.cast(pa.int64()).to_pylist()


EXPECTED_DTYPES = {
    'numpy': ('datetime64[ns]', 'datetime64[ns]', 'timedelta64[ns]', 'datetime64[us]'),
    'pandas': ('datetime64[ns]', 'datetime64[ns]', 'timedelta64[ns]', 'datetime64[us]'),
    'polars': (
        "Datetime(time_unit='ns', time_zone=None)",
        "Datetime(time_unit='ns', time_zone=None)",
        "Duration(time_unit='ns')",
        "Datetime(time_unit='us', time_zone=None)",
    ),
    'arrow': ('timestamp[ns]', 'timestamp[ns]', 'duration[ns]', 'timestamp[us]'),
}


def _check_frame(out: Any, results_type: str) -> None:
    dtypes = tuple(
        _column(out, results_type, x)[0] for x in ('dt9', 'ts9', 't9', 'dt6')
    )
    if results_type == 'pandas' and dtypes[3] == 'datetime64[ns]':
        # pandas < 2 only has ns
        dtypes = dtypes[:3] + ('datetime64[us]',)
    assert dtypes == EXPECTED_DTYPES[results_type]
    for name, expected in FRAME_EXPECTED.items():
        assert _column(out, results_type, name)[1] == expected, name


requires_frames = pytest.mark.skipif(
    not (has_numpy and has_pandas and has_polars and has_pyarrow),
    reason='numpy, pandas, polars and pyarrow are required',
)


@requires_frames
@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
def test_frames_parse_ns(results_type: str) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        out = _format(results_type, FRAME_DESC, _frame_rows(results_type))
    _check_frame(out, results_type)
    assert _truncation_warnings(record) == []


@requires_frames
@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
def test_frames_parse_ns_single(results_type: str) -> None:
    out = _format(
        results_type, FRAME_DESC, _frame_rows(results_type)[0], single=True,
    )
    assert _column(out, results_type, 'dt9')[1] == [FRAME_EXPECTED['dt9'][0]]
    assert _column(out, results_type, 't9')[1] == [-TIME_MAX_NS]


@requires_frames
@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
@pytest.mark.parametrize(
    'name, value', [
        ('dt9', '9999-12-31 23:59:59.999999999'),
        ('dt9', '2262-04-11 23:47:16.854775808'),
        ('ts9', '1000-01-01 00:00:00.000000000'),
        # The smallest int64 is NaT
        ('ts9', '1677-09-21 00:12:43.145224192'),
    ],
)
def test_frames_reject_out_of_range(results_type: str, name: str, value: str) -> None:
    rows = _frame_rows(results_type)
    i = [x.name for x in FRAME_DESC].index(name)
    rows = rows[:1] + [rows[1][:i] + (value,) + rows[1][i + 1:]]
    with pytest.raises(s2.DataError) as exc:
        _format(results_type, FRAME_DESC, rows)
    assert f"'{name}'" in str(exc.value)
    assert f'CAST(`{name}` AS CHAR)' in str(exc.value)
    assert '1677-09-21' in str(exc.value)


@requires_frames
@pytest.mark.parametrize(
    'name, value', [
        ('dt9', '2026-02-31 03:04:05.123456789'),
        ('dt9', '2026-01-02 03:04:05.12345678x'),
        ('dt9', '2026-01-02 03:04:05.123456'),
        # Longer than the parser's fixed-width buffers
        ('dt9', '2026-01-02 03:04:05.1234567891'),
        ('dt9', '2026-01-02 03:04:05.123456789123'),
        ('dt9', '2026-01-02 03:04:05.12345678\xe9'),
        # Below '0', which wraps in the parser's uint8 digits
        ('dt9', '2026-01-02 03:04:05./23456789'),
        ('t9', '1:02:3.000000000'),
        ('t9', '1:02:03.123456'),
        ('t9', '838:59:59.9999999991'),
        ('t9', '-838:59:59.9999999991'),
        ('t9', '-838:59:59.99999999912'),
        ('t9', '1:02:03.12345678\xe9'),
        ('t9', '1:02:03./23456789'),
        ('t9', '1:0/:03.123456789'),
    ],
)
def test_frames_reject_malformed(name: str, value: str) -> None:
    i = [x.name for x in FRAME_DESC].index(name)
    rows = _frame_rows('numpy')
    rows = rows[:1] + [rows[1][:i] + (value,) + rows[1][i + 1:]]
    with pytest.raises(s2.DataError) as exc:
        _format('numpy', FRAME_DESC, rows)
    assert str(exc.value) == \
        f"column '{name}' has a value that can not be read as nanoseconds: {value!r}"


@requires_frames
@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
def test_frames_all_null_ns_columns(results_type: str) -> None:
    rows = [(None, None, None, None, 1)]
    out = _format(results_type, FRAME_DESC, rows)
    assert _column(out, results_type, 'dt9') == \
        (EXPECTED_DTYPES[results_type][0], [None])
    assert _column(out, results_type, 't9') == \
        (EXPECTED_DTYPES[results_type][2], [None])


@requires_frames
@pytest.mark.parametrize('results_type', ['numpy', 'pandas', 'arrow'])
def test_frames_take_user_converter_values(results_type: str) -> None:
    # A user converter for the type code can hand the builder objects
    rows = [(
        dt(2026, 1, 2, 3, 4, 5, 123456), None,
        td(hours=-1, microseconds=-1), None, 1,
    )]
    out = _format(results_type, FRAME_DESC, rows)
    assert _column(out, results_type, 'dt9')[1] == \
        [FRAME_EXPECTED['dt9'][0] - 789]
    assert _column(out, results_type, 't9')[1] == [-3600000001000]


NS_CONVERTER_VALUES = [
    # (column, value from a converter, int64 ns or None for null)
    ('dt9', 'pd.Timestamp("2026-01-02 03:04:05.123456789")', FRAME_EXPECTED['dt9'][0]),
    ('dt9', 'pd.Timestamp("1969-12-31 23:59:59.999999999")', -1),
    (
        'dt9', 'np.datetime64("2026-01-02T03:04:05.123456789", "ns")',
        FRAME_EXPECTED['dt9'][0],
    ),
    ('dt9', 'np.datetime64(-1, "ns")', -1),
    ('dt9', 'np.datetime64(NS_MAX, "ns")', NS_MAX),
    ('dt9', 'np.datetime64(-NS_MAX, "ns")', -NS_MAX),
    ('dt9', 'np.datetime64("2026-01-02T03:04:05", "s")', _dt_ns('2026-01-02 03:04:05.0')),
    ('dt9', 'np.datetime64("NaT")', None),
    ('dt9', 'pd.NaT', None),
    ('t9', 'pd.Timedelta(-1, "ns")', -1),
    ('t9', 'pd.Timedelta(TIME_MAX_NS, "ns")', TIME_MAX_NS),
    ('t9', 'np.timedelta64(-3600000000001, "ns")', -3600000000001),
    ('t9', 'np.timedelta64("NaT")', None),
]


@requires_frames
@pytest.mark.parametrize('results_type', ['numpy', 'pandas', 'arrow'])
@pytest.mark.parametrize('name, value, expected', NS_CONVERTER_VALUES)
def test_frames_keep_converter_ns(
    results_type: str, name: str, value: str, expected: Optional[int],
) -> None:
    # pandas and numpy values carry nanoseconds that datetime fields don't
    import pandas as pd  # noqa: F811
    desc = [x for x in FRAME_DESC if x.name == name]
    value = eval(value, dict(pd=pd, np=np, NS_MAX=NS_MAX, TIME_MAX_NS=TIME_MAX_NS))
    out = _format(results_type, desc, [(value,), (None,)])
    assert _column(out, results_type, name)[1] == [expected, None]


@requires_frames
@pytest.mark.parametrize(
    'value', [
        np.datetime64('9999-01-01') if has_numpy else None,
        np.datetime64(NS_MAX // 1000 + 1, 'us') if has_numpy else None,
        np.datetime64(-(NS_MAX // 1000) - 1, 'us') if has_numpy else None,
        dt(2262, 4, 11, 23, 47, 16, 854776),
    ],
)
def test_frames_reject_converter_out_of_range(value: Any) -> None:
    with pytest.raises(s2.DataError) as exc:
        _format('numpy', FRAME_DESC[:1], [(value,)])
    assert '1677-09-21' in str(exc.value)


@requires_frames
@pytest.mark.parametrize('mode', MODES)
@pytest.mark.parametrize('results_type', ['numpy', 'pandas', 'arrow'])
def test_frames_end_to_end_ns_converter(mode: str, results_type: str) -> None:
    import pandas as pd  # noqa: F811
    conv = dict(conversions)
    conv[12] = pd.Timestamp
    columns = [(x.name, x.type_code, x.scale) for x in FRAME_DESC[:1]]
    result, out = _read(
        mode, [x[:1] for x in FRAME_ROWS], columns=columns,
        conv=conv, results_type=results_type,
    )
    out = _format(results_type, list(result.description), out)
    assert _column(out, results_type, 'dt9')[1] == FRAME_EXPECTED['dt9']


@requires_frames
@pytest.mark.parametrize('mode', MODES)
@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
def test_frames_end_to_end(mode: str, results_type: str) -> None:
    columns = [(x.name, x.type_code, x.scale) for x in FRAME_DESC[:4]]
    rows = [x[:4] for x in FRAME_ROWS]
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        result, out = _read(mode, rows, columns=columns, results_type=results_type)
        out = _format(results_type, list(result.description), out)
    for name in ('dt9', 'ts9', 't9'):
        assert _column(out, results_type, name)[1] == FRAME_EXPECTED[name], name
    assert _truncation_warnings(record) == []


@requires_frames
@pytest.mark.parametrize('mode', MODES)
@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
@pytest.mark.parametrize('buffered', [True, False])
@pytest.mark.parametrize('only_id', [False, True])
def test_cursor_fetchall(
    mode: str, results_type: str, buffered: bool, only_id: bool,
) -> None:
    # Each row is formatted once, unbuffered too (SSCursor.fetchall)
    desc = FRAME_DESC[4:] if only_id else FRAME_DESC
    columns = [(x.name, x.type_code, x.scale) for x in desc]
    rows = [
        [None if v is None else str(v) for v in x[-len(desc):]] for x in FRAME_ROWS
    ]
    conn = _fake_conn(
        mode, _result_stream(columns, rows),
        results_type=results_type, buffered=buffered,
    )
    cur = conn.cursor()
    cur.execute('SELECT 1')
    out = cur.fetchall()
    for name in [x.name for x in desc if x.name != 'dt6']:
        assert _column(out, results_type, name)[1] == FRAME_EXPECTED[name], name


@requires_frames
@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
def test_http_frames_end_to_end(results_type: str) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter('always')
        cur = _http_execute(results_type=results_type)
        out = cur.fetchall()
    assert _column(out, results_type, 'dt9')[1] == [FRAME_EXPECTED['dt9'][0], None]
    assert _column(out, results_type, 'ts9')[1] == \
        [FRAME_EXPECTED['dt9'][0] - 789, None]
    assert _column(out, results_type, 't9')[1] == [-TIME_MAX_NS, None]
    # Scale 0 as far as the metadata says, and no value says otherwise
    assert _column(out, results_type, 't6')[1] == [45296000001, None]
    assert _truncation_warnings(record) == []


ONLY_NS_DESC = FRAME_DESC[:3]


@requires_frames
@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
@pytest.mark.parametrize('as_list', [False, True])
def test_frames_only_ns_columns(results_type: str, as_list: bool) -> None:
    # Data API rows are lists when no column has a converter
    rows = [x[:3] for x in FRAME_ROWS]
    if as_list:
        rows = [list(x) for x in rows]
    out = _format(results_type, ONLY_NS_DESC, rows)
    for name in ('dt9', 'ts9', 't9'):
        assert _column(out, results_type, name)[1] == FRAME_EXPECTED[name], name


@requires_frames
@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
def test_http_frames_only_ns_columns(results_type: str) -> None:
    cur = _http_execute(
        rows=[x[:1] for x in HTTP_ROWS], columns=HTTP_COLUMNS[:1],
        results_type=results_type,
    )
    out = cur.fetchall()
    assert _column(out, results_type, 'dt9')[1] == [FRAME_EXPECTED['dt9'][0], None]


@requires_frames
@pytest.mark.parametrize('as_list', [False, True])
def test_arrow_duplicate_names(as_list: bool) -> None:
    # SELECT a.dt9, b.dt9: each column keeps its own values
    desc = [FRAME_DESC[0], FRAME_DESC[0], FRAME_DESC[4]]
    rows = [(FRAME_ROWS[0][0], FRAME_ROWS[3][0], 1)]
    if as_list:
        rows = [list(x) for x in rows]
    out = _format('arrow', desc, rows)
    assert out.column_names == ['dt9', 'dt9', 'id']
    assert out.column(0).cast(pa.int64()).to_pylist() == [FRAME_EXPECTED['dt9'][0]]
    assert out.column(1).cast(pa.int64()).to_pylist() == [FRAME_EXPECTED['dt9'][3]]


@requires_frames
def test_frames_need_numpy(monkeypatch: Any) -> None:
    from singlestoredb.utils import results
    monkeypatch.setattr(results, 'get_numpy', lambda: None)
    with pytest.raises(ImportError) as exc:
        results.ns_array(['2026-01-02 03:04:05.123456789'], FRAME_DESC[0])
    assert 'numpy' in str(exc.value)
    assert "'dt9'" in str(exc.value)


@requires_frames
@pytest.mark.parametrize('mode', MODES)
@pytest.mark.parametrize('results_type', DATAFRAME_TYPES)
def test_frames_without_unicode(mode: str, results_type: str) -> None:
    columns = [(x.name, x.type_code, x.scale) for x in ONLY_NS_DESC]
    rows = [x[:3] for x in FRAME_ROWS]
    result, out = _read(
        mode, rows, columns=columns, results_type=results_type,
        use_unicode=False,
    )
    out = _format(results_type, list(result.description), out)
    for name in ('dt9', 'ts9', 't9'):
        assert _column(out, results_type, name)[1] == FRAME_EXPECTED[name], name


@requires_frames
def test_frames_reject_non_ascii_bytes() -> None:
    value = '2026-01-02 03:04:05.12345678\xe9'.encode()
    with pytest.raises(s2.DataError):
        _format('numpy', ONLY_NS_DESC[:1], [(value,)])


@pytest.mark.parametrize('mode', MODES)
def test_null_first_column(mode: str) -> None:
    # A row starting with NULL: the extension used to read past an unset
    # pointer here. Optimized builds often skip the read, so this only
    # crashes reliably in an unoptimized build (and in MSVC win32 wheels).
    columns = [('x', 5, 31), ('t0', 11, 0)]
    _, rows = _read(mode, [(None, '12:34:56'), (None, None)], columns=columns)
    assert rows == [(None, td(hours=12, minutes=34, seconds=56)), (None, None)]
