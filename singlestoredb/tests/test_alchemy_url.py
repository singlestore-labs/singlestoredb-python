#!/usr/bin/env python
# type: ignore
"""URLs built by singlestoredb.alchemy.create_engine."""
import unittest
from unittest import mock

from singlestoredb.config import option_context

try:
    from singlestoredb.alchemy import create_engine
    from singlestoredb.alchemy import has_sqlalchemy
    from sqlalchemy.engine import make_url
except ImportError:
    has_sqlalchemy = False

CREDENTIALS = ['plain', 'a/b', 'a@b', 'a:b', 'a+b', 'a b', 'a%b', 'a%2Fb', '/@:+ %']


@unittest.skipUnless(has_sqlalchemy, 'sqlalchemy_singlestoredb is not installed')
class TestAlchemyURL(unittest.TestCase):

    def engine_url(self, **kwargs):
        params = dict(host='example.com', port=3306, database='db')
        params.update(kwargs)
        # A real engine runs the dialect's create_connect_args, which mis-parses
        # '/' until sqlalchemy-singlestoredb#25 is released, so test the URL only.
        with mock.patch('singlestoredb.alchemy.sqlalchemy.create_engine') as engine:
            create_engine(**params)
        return make_url(engine.call_args.args[0])

    def test_password_round_trips(self):
        for password in CREDENTIALS:
            with self.subTest(password=password):
                url = self.engine_url(user='admin', password=password)
                assert url.username == 'admin'
                assert url.password == password
                assert url.host == 'example.com'
                assert url.port == 3306
                assert url.database == 'db'

    def test_user_round_trips(self):
        for user in CREDENTIALS:
            with self.subTest(user=user):
                url = self.engine_url(user=user, password='pw')
                assert url.username == user
                assert url.password == 'pw'
                assert url.host == 'example.com'

    def test_password_without_user(self):
        # Pin the user option so an exported SINGLESTOREDB_USER can't fill it in.
        with option_context('user', None):
            url = self.engine_url(password='a/b')
        assert url.username == ''
        assert url.password == 'a/b'
        assert url.host == 'example.com'


if __name__ == '__main__':
    import nose2
    nose2.main()
