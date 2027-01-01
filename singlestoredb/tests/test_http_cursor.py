#!/usr/bin/env python
# type: ignore
"""Cursor position handling in the HTTP (Data API) driver."""
import itertools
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


class TestHTTPCursorEndpoint(unittest.TestCase):

    def _execute(self, query):
        """Run a query and return the cursor and the endpoint it was sent to."""
        with mock.patch.object(requests.Session, 'post') as post:
            post.return_value = mock.Mock(
                status_code=200,
                text=json.dumps({'results': [_result(1)], 'rowsAffected': 1}),
            )
            conn = s2.connect('http://user:pw@localhost:9000', results_type='tuples')
            cur = conn.cursor()
            cur.execute(query)
        assert post.call_args[1]['json']['sql'] == query
        return cur, post.call_args[0][0].split('/api/v2/')[-1]

    def test_statements_that_return_rows(self):
        for query in [
            'SELECT 1',
            '  select\n1',
            'SELECT*FROM t',
            'SELECT/* all */ 1',
            '-- note\nSELECT 1',
            '# note\n-- insert\n\nSELECT 1',
            '/* a * b\n ** note **/ SELECT 1',
            '/**//* note */SELECT 1',
            '(SELECT 1) UNION (SELECT 2)',
            '( /* note */ (SELECT 1))',
            '-- note\nWITH a AS (SELECT 1) SELECT * FROM a',
            '/* note */ SHOW TABLES',
        ]:
            with self.subTest(query=query):
                cur, endpoint = self._execute(query)
                assert endpoint == 'query/tuples'
                assert cur.fetchall() == [(1,)]

    def test_statements_that_do_not_return_rows(self):
        for query in [
            'INSERT INTO t VALUES (1)',
            'INSERT INTO t SELECT 1',
            '-- SELECT 1\nINSERT INTO t VALUES (1)',
            '/* SELECT 1 */ DELETE FROM t',
            '/* a */ UPDATE t SET a = 1 /* b */ -- SELECT 1',
            '-- SELECT 1',
        ]:
            with self.subTest(query=query):
                cur, endpoint = self._execute(query)
                assert endpoint == 'exec'
                with self.assertRaises(s2.ProgrammingError):
                    cur.fetchall()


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


if __name__ == '__main__':
    import nose2
    nose2.main()
