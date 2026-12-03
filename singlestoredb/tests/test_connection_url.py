#!/usr/bin/env python
# type: ignore
"""Parsing of connection URLs."""
import unittest
from urllib.parse import quote

from singlestoredb.connection import _parse_url
from singlestoredb.connection import build_params


class TestConnectionURL(unittest.TestCase):

    def test_plus_sign_is_literal(self):
        out = _parse_url('user+1:p+ss@host:3306/db+1')
        assert out['user'] == 'user+1'
        assert out['password'] == 'p+ss'
        assert out['database'] == 'db+1'

    def test_percent_escapes_are_decoded(self):
        out = _parse_url('us%40er:p%40ss%20w%2Bord%3A%2F@host/my%20db')
        assert out['user'] == 'us@er'
        assert out['password'] == 'p@ss w+ord:/'
        assert out['database'] == 'my db'

    def test_build_params_keeps_plus_sign(self):
        out = build_params(host='singlestoredb://admin:a+b@example.com:3306/db')
        assert out['user'] == 'admin'
        assert out['password'] == 'a+b'
        assert out['host'] == 'example.com'

    def test_quoted_password_round_trips(self):
        for password in ['plain', 'a+b', 'a b', 'p@ss:w/rd%', '+ +']:
            with self.subTest(password=password):
                url = f'user:{quote(password, safe="")}@host'
                assert _parse_url(url)['password'] == password

    def test_docker_connection_urls_round_trip(self):
        try:
            from singlestoredb.server.docker import SingleStoreDB
        except RuntimeError:
            self.skipTest('docker package is not installed')
        server = SingleStoreDB.__new__(SingleStoreDB)
        server.user = 'root'
        server.password = 'a+b c'
        server._database = None
        server.server_port = 3306
        server.data_api_port = 9000
        for url in (server.connection_url, server.http_connection_url):
            with self.subTest(url=url):
                assert _parse_url(url)['password'] == 'a+b c'


if __name__ == '__main__':
    import nose2
    nose2.main()
