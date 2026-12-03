#!/usr/bin/env python
# type: ignore
"""Vector converters when numpy is not installed."""
import struct
import unittest
from unittest import mock

from singlestoredb import converters


@mock.patch('singlestoredb.converters.get_numpy', return_value=None)
class TestVectorConvertersWithoutNumpy(unittest.TestCase):

    def test_json_vectors_are_lists(self, _):
        cases = [
            (converters.float32_vector_json_or_none, '[1.5, -2.25]', [1.5, -2.25]),
            (converters.float16_vector_json_or_none, '[1.5, -2.25]', [1.5, -2.25]),
            (converters.float64_vector_json_or_none, '[1.5, -2.25]', [1.5, -2.25]),
            (converters.int8_vector_json_or_none, '[1, -2]', [1, -2]),
            (converters.int16_vector_json_or_none, '[1, -2]', [1, -2]),
            (converters.int32_vector_json_or_none, '[1, -2]', [1, -2]),
            (converters.int64_vector_json_or_none, '[1, -2]', [1, -2]),
        ]
        for func, value, expected in cases:
            with self.subTest(func=func.__name__):
                out = func(value)
                assert type(out) is list
                # A one-shot iterator would come back empty the second time.
                assert list(out) == expected
                assert list(out) == expected
                assert len(out) == 2

    def test_binary_int64_vector(self, _):
        values = (1, -2, 2**40, -2**63)
        out = converters.int64_vector_or_none(struct.pack('<4q', *values))
        assert out == values

    def test_binary_vectors(self, _):
        cases = [
            (converters.float32_vector_or_none, '<2f', (1.5, -2.25)),
            (converters.float16_vector_or_none, '<2e', (1.5, -2.25)),
            (converters.float64_vector_or_none, '<2d', (1.5, -2.25)),
            (converters.int8_vector_or_none, '<2b', (1, -2)),
            (converters.int16_vector_or_none, '<2h', (1, -2)),
            (converters.int32_vector_or_none, '<2i', (1, -2)),
            (converters.int64_vector_or_none, '<2q', (1, -2)),
        ]
        for func, fmt, values in cases:
            with self.subTest(func=func.__name__):
                assert func(struct.pack(fmt, *values)) == values

    def test_none(self, _):
        for func in (
            converters.float32_vector_json_or_none,
            converters.int64_vector_json_or_none,
            converters.int64_vector_or_none,
        ):
            with self.subTest(func=func.__name__):
                assert func(None) is None


if __name__ == '__main__':
    import nose2
    nose2.main()
