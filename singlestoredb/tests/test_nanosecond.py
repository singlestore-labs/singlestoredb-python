#!/usr/bin/env python
# type: ignore
"""
DATETIME(9), TIMESTAMP(9) and TIME(9) against a server.

Servers without these types can't create the table, so the whole class is
skipped. Once they ship, fold the columns into test.sql / alltypes.sql and
drop the skip.

"""
import datetime
import itertools
import os
import unittest
import warnings

import singlestoredb as s2
from singlestoredb.tests import utils
from singlestoredb.warnings import NanosecondTruncationWarning

try:
    import numpy as np
    import pandas as pd
    import polars as pl
    import pyarrow as pa
    has_frames = True
except ImportError:
    has_frames = False


dt = datetime.datetime
td = datetime.timedelta

# Errors a server without fsp 9 can raise for CREATE TABLE
UNSUPPORTED_ERRNOS = {
    1064,  # ER_PARSE_ERROR
    1235,  # ER_NOT_SUPPORTED_YET
    1426,  # ER_TOO_BIG_PRECISION
    1706,  # "Feature ... is not supported by SingleStore" (9.1)
}

TIME_MAX = td(hours=838, minutes=59, seconds=59, microseconds=999999)
TIME_MAX_NS = (838 * 3600 + 59 * 60 + 59) * 10**9 + 999999999

# id: (dt, ts, t) as inserted
ROWS = {
    1: (
        '2026-01-02 03:04:05.123456789', '2026-01-02 03:04:05.123456789',
        '-838:59:59.999999999',
    ),
    2: (None, None, None),
    3: (
        '2026-01-02 03:04:05.123456000', '1970-01-01 00:00:01.000000000',
        '838:59:59.999999999',
    ),
    4: ('0000-00-00 00:00:00.000000000', None, '00:00:00.000000001'),
    # Outside the DataFrame range
    5: ('1000-01-01 00:00:00.000000000', None, None),
    6: ('9999-12-31 23:59:59.999999999', None, None),
}

# What the scalar result types return
SCALARS = {
    1: (
        dt(2026, 1, 2, 3, 4, 5, 123456), dt(2026, 1, 2, 3, 4, 5, 123456),
        -TIME_MAX,
    ),
    2: (None, None, None),
    3: (dt(2026, 1, 2, 3, 4, 5, 123456), dt(1970, 1, 1, 0, 0, 1), TIME_MAX),
    4: (None, None, td(0)),
    5: (dt(1000, 1, 1), None, None),
    6: (dt(9999, 12, 31, 23, 59, 59, 999999), None, None),
}

# Rows the DataFrame result types can hold, as int64 nanoseconds
FRAME_IDS = (1, 2, 3, 4)


def _epoch_ns(value):
    if value is None or value.startswith('0000'):
        return None
    whole = dt.strptime(value[:19], '%Y-%m-%d %H:%M:%S')
    return (whole - dt(1970, 1, 1)) // td(seconds=1) * 10**9 + int(value[20:])


FRAMES = {
    'dt': [_epoch_ns(ROWS[i][0]) for i in FRAME_IDS],
    'ts': [_epoch_ns(ROWS[i][1]) for i in FRAME_IDS],
    't': [-TIME_MAX_NS, None, TIME_MAX_NS, 1],
}


def _truncation_warnings(record):
    return [
        str(x.message) for x in record
        if issubclass(x.category, NanosecondTruncationWarning)
    ]


def _frame_column(out, results_type, name):
    """Return a column as int64 nanoseconds, None for null."""
    if results_type in ('numpy', 'pandas'):
        col = out[name] if results_type == 'numpy' else out[name].to_numpy()
        return [None if np.isnat(x) else int(x.view(np.int64)) for x in col]
    if results_type == 'polars':
        return out[name].cast(pl.Int64).to_list()
    return out.column(name).cast(pa.int64()).to_pylist()


class TestNanosecond(unittest.TestCase):

    dbname: str = ''
    dbexisted: bool = False

    @classmethod
    def setUpClass(cls):
        sql_file = os.path.join(os.path.dirname(__file__), 'empty.sql')
        cls.dbname, cls.dbexisted = utils.load_sql(sql_file)
        try:
            with s2.connect(database=cls.dbname) as conn:
                with conn.cursor() as cur:
                    try:
                        cur.execute(
                            'CREATE TABLE ns (id INT, dt DATETIME(9), '
                            'ts TIMESTAMP(9) NULL, t TIME(9))',
                        )
                    except s2.Error as exc:
                        if exc.errno in UNSUPPORTED_ERRNOS:
                            raise unittest.SkipTest(
                                f'server does not support fsp 9: {exc}',
                            )
                        raise
                    for i, values in ROWS.items():
                        cur.execute(
                            'INSERT INTO ns VALUES (%s, %s, %s, %s)', (i, *values),
                        )
        except BaseException:
            cls.tearDownClass()
            raise

    @classmethod
    def tearDownClass(cls):
        if not cls.dbexisted:
            utils.drop_database(cls.dbname)

    def _connect(self, **kwargs):
        return s2.connect(database=type(self).dbname, **kwargs)

    def test_description(self):
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT dt, ts, t FROM ns')
                assert [x.scale for x in cur.description] == [9, 9, 9], \
                    cur.description

    def test_scalars_truncate_and_warn_once(self):
        for pure_python in (False, True):
            for results_type in ('tuples', 'namedtuples', 'dicts'):
                with self.subTest(pure_python=pure_python, results_type=results_type):
                    with self._connect(
                        pure_python=pure_python, results_type=results_type,
                    ) as conn:
                        with conn.cursor() as cur:
                            with warnings.catch_warnings(record=True) as record:
                                warnings.simplefilter('always')
                                cur.execute('SELECT id, dt, ts, t FROM ns ORDER BY id')
                                rows = cur.fetchall()
                    if results_type == 'dicts':
                        rows = [tuple(x.values()) for x in rows]
                    assert {x[0]: tuple(x[1:]) for x in rows} == SCALARS
                    messages = _truncation_warnings(record)
                    assert len(messages) == 1, messages

    def test_scalars_without_lost_digits_do_not_warn(self):
        with self._connect() as conn:
            with conn.cursor() as cur:
                with warnings.catch_warnings(record=True) as record:
                    warnings.simplefilter('always')
                    cur.execute('SELECT dt, ts FROM ns WHERE id IN (2, 3)')
                    cur.fetchall()
        assert _truncation_warnings(record) == []

    def test_cast_as_char_is_exact(self):
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    'SELECT CAST(dt AS CHAR), CAST(ts AS CHAR), CAST(t AS CHAR) '
                    'FROM ns WHERE id = 1',
                )
                assert cur.fetchall()[0] == ROWS[1]

    @unittest.skipUnless(has_frames, 'numpy, pandas, polars and pyarrow are required')
    def test_dataframes_are_exact(self):
        ids = ', '.join(str(x) for x in FRAME_IDS)
        for pure_python, buffered, results_type in itertools.product(
            (False, True), (True, False), ('numpy', 'pandas', 'polars', 'arrow'),
        ):
            with self.subTest(
                pure_python=pure_python, buffered=buffered, results_type=results_type,
            ):
                with self._connect(
                    pure_python=pure_python, buffered=buffered,
                    results_type=results_type,
                ) as conn:
                    with conn.cursor() as cur:
                        with warnings.catch_warnings(record=True) as record:
                            warnings.simplefilter('always')
                            cur.execute(
                                f'SELECT dt, ts, t FROM ns WHERE id IN ({ids}) '
                                'ORDER BY id',
                            )
                            out = cur.fetchall()
                for name, expected in FRAMES.items():
                    assert _frame_column(out, results_type, name) == expected, name
                assert _truncation_warnings(record) == []

    @unittest.skipUnless(has_frames, 'numpy, pandas, polars and pyarrow are required')
    def test_dataframes_reject_out_of_range(self):
        for results_type in ('numpy', 'pandas', 'polars', 'arrow'):
            with self.subTest(results_type=results_type):
                with self._connect(results_type=results_type) as conn:
                    with conn.cursor() as cur:
                        cur.execute('SELECT dt FROM ns WHERE id = 6')
                        with self.assertRaises(s2.DataError) as exc:
                            cur.fetchall()
                assert "'dt'" in str(exc.exception)

    @unittest.skipUnless(has_frames, 'numpy, pandas, polars and pyarrow are required')
    def test_insert_numpy_and_pandas_values(self):
        values = [
            (
                np.datetime64('2026-01-02T03:04:05.123456789', 'ns'),
                np.datetime64('2026-01-02T03:04:05.000000001', 'ns'),
                np.timedelta64(-TIME_MAX_NS, 'ns'),
            ),
            (
                pd.Timestamp('2026-01-02 03:04:05.123456789'),
                pd.Timestamp('2026-01-02 03:04:05.000000001'),
                pd.Timedelta(TIME_MAX_NS, 'ns'),
            ),
            (np.datetime64('NaT', 'ns'), pd.NaT, np.timedelta64('NaT', 'ns')),
        ]
        with self._connect(results_type='pandas') as conn:
            with conn.cursor() as cur:
                cur.execute('CREATE TABLE ns_params LIKE ns')
                try:
                    for i, row in enumerate(values):
                        cur.execute(
                            'INSERT INTO ns_params VALUES (%s, %s, %s, %s)',
                            (i, *row),
                        )
                    cur.execute('SELECT dt, ts, t FROM ns_params ORDER BY id')
                    out = cur.fetchall()
                finally:
                    cur.execute('DROP TABLE ns_params')

        expected = {
            'dt': [_epoch_ns('2026-01-02 03:04:05.123456789')] * 2 + [None],
            'ts': [_epoch_ns('2026-01-02 03:04:05.000000001')] * 2 + [None],
            't': [-TIME_MAX_NS, TIME_MAX_NS, None],
        }
        for name, col in expected.items():
            assert _frame_column(out, 'pandas', name) == col, name
