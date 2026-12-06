#!/usr/bin/env python
# type: ignore
"""Cursor position handling in the HTTP (Data API) driver."""
import json
import unittest
from unittest import mock

import requests

import singlestoredb as s2


def _result(*ids):
    return {
        'columns': [{'name': 'id', 'dataType': 'BIGINT', 'nullable': False}],
        'rows': [[i] for i in ids],
    }


class TestHTTPCursorPosition(unittest.TestCase):

    def _cursor(self, *results):
        response = mock.Mock(
            status_code=200,
            text=json.dumps({'results': list(results)}),
        )
        patcher = mock.patch.object(requests.Session, 'post', return_value=response)
        patcher.start()
        self.addCleanup(patcher.stop)
        conn = s2.connect('http://user:pw@localhost:9000', results_type='tuples')
        cur = conn.cursor()
        cur.execute('SELECT id FROM t')
        return cur

    def assert_exhausted(self, cur):
        assert cur.fetchone() is None
        assert list(cur.fetchmany(10)) == []
        assert list(cur.fetchall()) == []
        assert list(cur) == []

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

    def test_next_result_set_starts_at_first_row(self):
        cur = self._cursor(_result(0, 1), _result(2, 3))
        assert list(cur) == [(0,), (1,)]
        assert cur.nextset()
        assert cur.fetchone() == (2,)
        assert cur.fetchall() == [(3,)]
        self.assert_exhausted(cur)


if __name__ == '__main__':
    import nose2
    nose2.main()
