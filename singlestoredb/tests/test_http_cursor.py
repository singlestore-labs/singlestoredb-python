#!/usr/bin/env python
# type: ignore
"""Cursor position handling in the HTTP (Data API) driver."""
import itertools
import json
import unittest
from unittest import mock

import requests

import singlestoredb as s2

try:
    import numpy as np
    has_numpy = True
except ImportError:
    has_numpy = False


def _result(*ids):
    return {
        'columns': [{'name': 'id', 'dataType': 'BIGINT', 'nullable': False}],
        'rows': [[i] for i in ids],
    }


class TestHTTPCursorPosition(unittest.TestCase):

    def _respond(self, *results):
        self._post.return_value = mock.Mock(
            status_code=200,
            text=json.dumps({'results': list(results), 'rowsAffected': 1}),
        )

    def _cursor(self, *results):
        patcher = mock.patch.object(requests.Session, 'post')
        self._post = patcher.start()
        self.addCleanup(patcher.stop)
        self._respond(*results)
        conn = s2.connect('http://user:pw@localhost:9000', results_type='tuples')
        cur = conn.cursor()
        cur.execute('SELECT id FROM t')
        return cur

    def assert_exhausted(self, cur):
        assert cur.fetchone() is None
        assert list(cur.fetchmany(10)) == []
        assert list(cur.fetchall()) == []
        assert list(cur) == []

    def test_scroll_out_of_range_preserves_position(self):
        cur = self._cursor(_result(10, 20, 30))
        assert cur.fetchone() == (10,)
        for value, mode in [
            (-2, 'relative'), (2, 'relative'), (-1, 'absolute'), (3, 'absolute'),
        ]:
            with self.subTest(value=value, mode=mode):
                with self.assertRaises(IndexError):
                    cur.scroll(value, mode)
                assert cur.rownumber == 1
        assert cur.fetchone() == (20,)

    def test_scroll_after_exhaustion(self):
        cur = self._cursor(_result(10, 20), _result())
        assert cur.fetchall() == [(10,), (20,)]
        cur.scroll(-1)
        assert cur.fetchone() == (20,)
        cur.scroll(0, mode='absolute')
        assert cur.fetchone() == (10,)
        assert cur.nextset()
        with self.assertRaises(IndexError):
            cur.scroll(0, mode='absolute')

    def test_fetchall_after_fetchone(self):
        cur = self._cursor(_result(0, 1, 2, 3, 4))
        assert cur.fetchone() == (0,)
        assert cur.fetchall() == [(1,), (2,), (3,), (4,)]
        assert cur.rownumber == 5
        self.assert_exhausted(cur)

    def test_fetchall_after_fetchmany(self):
        cur = self._cursor(_result(0, 1, 2, 3, 4))
        assert cur.fetchmany(4) == [(0,), (1,), (2,), (3,)]
        assert cur.fetchall() == [(4,)]
        self.assert_exhausted(cur)

    def test_iteration_consumes_rows(self):
        cur = self._cursor(_result(0, 1, 2))
        assert list(cur) == [(0,), (1,), (2,)]
        assert cur.rownumber == 3
        self.assert_exhausted(cur)

    def test_iteration_shares_position_with_fetch(self):
        cur = self._cursor(_result(0, 1, 2, 3, 4))
        assert cur.fetchone() == (0,)
        for row in cur:
            assert row == (1,)
            break
        assert cur.fetchone() == (2,)
        assert list(cur) == [(3,), (4,)]
        self.assert_exhausted(cur)

    def test_loop_reads_the_result_of_a_statement_run_inside_it(self):
        # Like PyMySQL and the MySQL protocol cursor, a loop reads the
        # cursor's current result: a statement without rows ends it, and a
        # query switches it to the new rows.
        for case in ['update', 'select', 'fetchone then select']:
            with self.subTest(case=case):
                cur = self._cursor(_result(0, 1, 2, 3))
                self._respond(_result(10, 11, 12))
                seen = []
                # islice so that a loop which never ends fails instead of hanging
                for row in itertools.islice(cur, 10):
                    seen.append(row)
                    if row != (0,):
                        continue
                    if case == 'update':
                        cur.execute('UPDATE t SET seen = 1')
                    else:
                        if case == 'fetchone then select':
                            assert cur.fetchone() == (1,)
                        cur.execute('SELECT id FROM t')
                if case == 'update':
                    assert seen == [(0,)]
                else:
                    assert seen == [(0,), (10,), (11,), (12,)]

    def test_loop_moves_to_the_next_result_set(self):
        cur = self._cursor(_result(0, 1, 2), _result(7, 8))
        seen = []
        for row in itertools.islice(cur, 10):
            seen.append(row)
            if row == (0,):
                assert cur.nextset()
        assert seen == [(0,), (7,), (8,)]

    def test_next_result_set_starts_at_first_row(self):
        cur = self._cursor(_result(0, 1), _result(2, 3))
        assert list(cur) == [(0,), (1,)]
        assert cur.nextset()
        assert cur.fetchone() == (2,)
        assert cur.fetchall() == [(3,)]
        self.assert_exhausted(cur)


@unittest.skipUnless(has_numpy, 'requires numpy')
class TestHTTPNumpyParameters(unittest.TestCase):

    def _send(self, *params):
        """Return the arguments as the server reads them from the JSON body."""
        response = mock.Mock(
            status_code=200, text=json.dumps({'results': [_result()], 'rowsAffected': 1}),
        )
        with mock.patch.object(requests.Session, 'post', return_value=response) as post:
            with s2.connect('http://user:pw@localhost:9000') as conn:
                conn.cursor().execute('SELECT ' + ', '.join(['%s'] * len(params)), params)
        body = json.dumps(post.call_args.kwargs['json'], allow_nan=False)
        return json.loads(body)['args']

    def test_integers(self):
        for name in (
            'int8', 'int16', 'int32', 'int64', 'uint8', 'uint16', 'uint32', 'uint64',
        ):
            with self.subTest(dtype=name):
                info = np.iinfo(name)
                values = [getattr(np, name)(x) for x in (info.min, 5, info.max)]
                assert self._send(*values) == [int(info.min), 5, int(info.max)]

    def test_floats(self):
        for name in ('float16', 'float32', 'float64'):
            with self.subTest(dtype=name):
                dtype = getattr(np, name)
                # 0.1 is the shortest decimal for the value in each of the types
                assert self._send(dtype(1.5), dtype(0.1)) == [1.5, 0.1]

    def test_booleans(self):
        out = self._send(np.bool_(True), np.bool_(False))
        assert out[0] is True
        assert out[1] is False

    def test_durations_are_not_integers(self):
        from singlestoredb.http.connection import convert_numpy_number

        # np.timedelta64 is a subclass of np.integer
        duration = np.timedelta64(5, 's')
        assert convert_numpy_number(duration) is duration


if __name__ == '__main__':
    import nose2
    nose2.main()
