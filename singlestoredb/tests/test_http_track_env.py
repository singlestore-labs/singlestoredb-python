#!/usr/bin/env python
# type: ignore
"""Environment tracking in the HTTP driver."""
import os
import unittest
from unittest import mock

import requests
from requests.auth import _basic_auth_str

import singlestoredb as s2


class TestHTTPTrackEnv(unittest.TestCase):

    def setUp(self):
        env = mock.patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop('SINGLESTOREDB_PASSWORD', None)

        response = mock.Mock(status_code=200, text='{"rowsAffected": 1}')
        send = mock.patch.object(requests.Session, 'send', return_value=response)
        self.send = send.start()
        self.addCleanup(send.stop)

    def check_auth(self, conn, credentials, password):
        os.environ['SINGLESTOREDB_URL'] = f'http://{credentials}@localhost:9000/db'
        conn.cursor().execute('UPDATE t SET id = 1')
        request = self.send.call_args[0][0]
        expected = _basic_auth_str('user', password)
        assert request.headers['Authorization'] == expected

    def test_password_rotation(self):
        url = 'http://user:old@localhost:9000/db'
        with s2.connect(url, track_env=True) as conn:
            for credentials, password in [
                ('user:old', 'old'), ('user:new', 'new'), ('user:', ''),
            ]:
                with self.subTest(credentials=credentials):
                    self.check_auth(conn, credentials, password)

    def test_url_without_password(self):
        """A password set outside the URL is kept if the URL has none."""
        url = 'http://user@localhost:9000/db'

        with self.subTest(source='SINGLESTOREDB_PASSWORD'):
            os.environ['SINGLESTOREDB_PASSWORD'] = 'secret'
            with s2.connect(url, track_env=True) as conn:
                self.check_auth(conn, 'user', 'secret')
            del os.environ['SINGLESTOREDB_PASSWORD']

        with self.subTest(source='password='):
            with s2.connect(url, password='secret', track_env=True) as conn:
                self.check_auth(conn, 'user', 'secret')
