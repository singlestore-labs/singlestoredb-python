#!/usr/bin/env python
# type: ignore
"""Tests for MySQL TLS handshake validation."""
import unittest
from unittest import mock

from singlestoredb.mysql.connection import Connection
from singlestoredb.mysql.constants import CR
from singlestoredb.mysql.err import OperationalError


class TestMySqlTlsDowngrade(unittest.TestCase):

    def test_rejects_server_that_does_not_support_ssl(self):
        conn = Connection(defer_connect=True, user='alice', ssl_cipher='HIGH')
        conn.server_version = '8.0.0'
        conn.server_capabilities = 0

        with mock.patch.object(conn, 'write_packet') as write_packet:
            with self.assertRaises(OperationalError) as ctx:
                conn._request_authentication()

        self.assertEqual(ctx.exception.args[0], CR.CR_SSL_CONNECTION_ERROR)
        write_packet.assert_not_called()
        self.assertFalse(conn._secure)
