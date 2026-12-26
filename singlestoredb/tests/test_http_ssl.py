#!/usr/bin/env python
# type: ignore
"""SSL settings on the HTTP (Data API) driver's requests session."""
import unittest

import singlestoredb as s2
from singlestoredb.utils.config import option_context


URL = 'https://user:pw@localhost:9000'


def _session(url=URL, **kwargs):
    conn = s2.connect(url, **kwargs)
    return conn._sess


class TestHTTPClientCertificate(unittest.TestCase):

    def test_cert_and_key_from_kwargs(self):
        sess = _session(ssl_cert='client.crt', ssl_key='client.key')
        assert sess.cert == ('client.crt', 'client.key')

    def test_cert_and_key_from_url(self):
        sess = _session(f'{URL}?ssl_cert=client.crt&ssl_key=client.key')
        assert sess.cert == ('client.crt', 'client.key')

    def test_cert_and_key_from_options(self):
        with option_context('ssl_cert', 'client.crt', 'ssl_key', 'client.key'):
            sess = _session()
        assert sess.cert == ('client.crt', 'client.key')

    def test_cert_only(self):
        sess = _session(ssl_cert='client.pem')
        assert sess.cert == 'client.pem'

    def test_no_cert(self):
        sess = _session()
        assert sess.cert is None

    def test_key_only_is_ignored(self):
        sess = _session(ssl_key='client.key')
        assert sess.cert is None


class TestHTTPServerVerification(unittest.TestCase):

    def test_default_verify(self):
        assert _session().verify is True

    def test_ssl_ca(self):
        assert _session(ssl_ca='ca.pem').verify == 'ca.pem'

    def test_ssl_verify_cert_false(self):
        assert _session(ssl_verify_cert=False).verify is False

    def test_ssl_disabled(self):
        sess = _session(
            ssl_disabled=True, ssl_cert='client.crt', ssl_key='client.key',
        )
        assert sess.verify is False
        assert sess.cert is None


if __name__ == '__main__':
    unittest.main()
