#!/usr/bin/env python
# type: ignore
"""TLS verification defaults for HTTP connections."""
import unittest

import singlestoredb as s2
from singlestoredb import http
from singlestoredb.connection import build_params


class TestHTTPSSLVerify(unittest.TestCase):

    def _connect(self, **kwargs):
        return http.connect(
            host='127.0.0.1', port=9000, driver='https', **kwargs,
        )

    def test_http_connect_verifies_by_default(self):
        assert self._connect()._sess.verify is True

    def test_http_connect_verifies_when_none(self):
        assert self._connect(ssl_verify_cert=None)._sess.verify is True

    def test_http_connect_can_disable_verification(self):
        assert self._connect(ssl_verify_cert=False)._sess.verify is False

    def test_http_connect_can_enable_verification(self):
        assert self._connect(ssl_verify_cert=True)._sess.verify is True

    def test_http_connect_uses_ssl_ca(self):
        assert self._connect(ssl_ca='ca.pem')._sess.verify == 'ca.pem'

    def test_http_connect_ssl_ca_with_explicit_disable(self):
        conn = self._connect(ssl_ca='ca.pem', ssl_verify_cert=False)
        assert conn._sess.verify is False

    def test_connect_verifies_by_default(self):
        assert s2.connect('https://127.0.0.1:9000/db')._sess.verify is True

    def test_connect_uses_ssl_ca(self):
        conn = s2.connect('https://127.0.0.1:9000/db', ssl_ca='ca.pem')
        assert conn._sess.verify == 'ca.pem'

    def test_connect_ssl_ca_enables_verification_by_default(self):
        params = build_params(
            host='https://127.0.0.1:9000/db', ssl_ca='ca.pem',
        )
        assert params['ssl_verify_cert'] is True

    def test_connect_ssl_ca_respects_explicit_disable(self):
        params = build_params(
            host='https://127.0.0.1:9000/db',
            ssl_ca='ca.pem',
            ssl_verify_cert=False,
        )
        assert params['ssl_verify_cert'] is False

        conn = s2.connect(
            'https://127.0.0.1:9000/db',
            ssl_ca='ca.pem',
            ssl_verify_cert=False,
        )
        assert conn._sess.verify is False


if __name__ == '__main__':
    import nose2
    nose2.main()
