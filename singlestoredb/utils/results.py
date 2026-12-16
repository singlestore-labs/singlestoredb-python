#!/usr/bin/env python
"""SingleStoreDB package utilities."""
import collections
import datetime
import warnings
from collections.abc import Sequence
from functools import lru_cache
from typing import Any
from typing import Callable
from typing import Dict
from typing import List
from typing import NamedTuple
from typing import Optional
from typing import Tuple
from typing import TYPE_CHECKING
from typing import Union

if TYPE_CHECKING:
    import numpy
    import pandas
    import polars
    import pyarrow

from ..converters import cast_as_char
from ..converters import ZERO_DATETIMES
from ..exceptions import DataError
from ._lazy_import import get_numpy
from ._lazy_import import get_pandas
from ._lazy_import import get_polars
from ._lazy_import import get_pyarrow
from .dtypes import get_numpy_ns_type_map
from .dtypes import get_numpy_type_map
from .dtypes import get_polars_ns_type_map
from .dtypes import get_polars_type_map
from .dtypes import get_pyarrow_ns_type_map
from .dtypes import get_pyarrow_type_map

UNSIGNED_FLAG = 32
BINARY_FLAG = 128

DBAPIResult = Union[List[Tuple[Any, ...]], Tuple[Any, ...]]
OneResult = Union[
    Tuple[Any, ...], Dict[str, Any],
    'numpy.ndarray', 'pandas.DataFrame', 'polars.DataFrame', 'pyarrow.Table',
]
ManyResult = Union[
    List[Tuple[Any, ...]], List[Dict[str, Any]],
    'numpy.ndarray', 'pandas.DataFrame', 'polars.DataFrame', 'pyarrow.Table',
]
Result = Union[OneResult, ManyResult]


class Description(NamedTuple):
    """Column definition."""
    name: str
    type_code: int
    display_size: Optional[int]
    internal_size: Optional[int]
    precision: Optional[int]
    scale: Optional[int]
    null_ok: Optional[bool]
    flags: Optional[int]
    charset: Optional[int]


@lru_cache(maxsize=None)
def _get_numpy_type_map_cast_float() -> Dict[int, Any]:
    """Return numpy type map with int types cast to float for nullable columns."""
    np = get_numpy()
    if np is None:
        return {}
    type_map = get_numpy_type_map().copy()
    type_map.update({
        1: np.float32,  # Tiny
        -1: np.float32,  # Unsigned Tiny
        2: np.float32,  # Short
        -2: np.float32,  # Unsigned Short
        3: np.float64,  # Long
        -3: np.float64,  # Unsigned Long
        8: np.float64,  # LongLong
        -8: np.float64,  # Unsigned LongLong
        9: np.float64,  # Int24
        -9: np.float64,  # Unsigned Int24
        13: np.float64,  # Year
    })
    return type_map


@lru_cache(maxsize=None)
def _get_polars_type_map_with_dates() -> Dict[int, Any]:
    """Return polars type map with date/times remapped to strings."""
    pl = get_polars()
    if pl is None:
        return {}
    type_map = get_polars_type_map().copy()
    # Remap date/times to strings; let polars do the parsing
    type_map.update({
        7: pl.Utf8,
        10: pl.Utf8,
        12: pl.Utf8,
    })
    return type_map


# Result types built as arrays or DataFrames from the decoded rows
DATAFRAME_RESULTS_TYPES = frozenset(['numpy', 'pandas', 'polars', 'arrow', 'pyarrow'])

INT_TYPES = set([1, 2, 3, 8, 9])
CHAR_TYPES = set([15, 249, 250, 251, 252, 253, 254])
DECIMAL_TYPES = set([0, 246])


def is_ns(desc: Description) -> bool:
    """Is this a TIMESTAMP, TIME or DATETIME column with a scale above 6?"""
    return desc.type_code in (7, 11, 12) and (desc.scale or 0) > 6


# What int64 nanoseconds since the epoch can hold; the smallest value is NaT
NS_RANGE = '1677-09-21 00:12:43.145224193 to 2262-04-11 23:47:16.854775807'
_MAX_NS = 2**63 - 1


def _ns_range_error(desc: Description) -> DataError:
    return DataError(
        msg=f"column '{desc.name}' has a value outside the range of "
        f'nanosecond timestamps ({NS_RANGE}); use a tuple, dict or '
        f'namedtuple results type, or {cast_as_char(desc.name)}, to read it',
    )


def _ns_format_error(desc: Description, value: Any) -> DataError:
    return DataError(
        msg=f"column '{desc.name}' has a value that can not be read as "
        f'nanoseconds: {value!r}',
    )


def _digits_to_int(np: Any, digits: 'numpy.ndarray') -> 'numpy.ndarray':
    """Read each row of a uint8 matrix of digits as one int64."""
    # Column by column, so no int64 copy of the matrix is made
    out = np.zeros(len(digits), dtype=np.int64)
    for i in range(digits.shape[1]):
        out *= 10
        out += digits[:, i]
    return out


def _datetime_strs_to_ns(
    np: Any, values: List[str], desc: Description,
) -> 'numpy.ndarray':
    """Parse 'YYYY-MM-DD HH:MM:SS.fffffffff' strings to int64 nanoseconds."""
    # One wider than a valid value, so longer ones fail the length check
    strs = np.array(values, dtype='U30')
    raw = np.frombuffer(strs.astype('S29').tobytes(), dtype=np.uint8)
    raw = raw.reshape(-1, 29)
    # uint8, so a byte below '0' wraps above 9
    frac = raw[:, 20:] - np.uint8(ord('0'))
    bad = (np.char.str_len(strs) != 29) | (raw[:, 19] != ord('.')) | \
        (frac > 9).any(axis=1)
    if bad.any():
        raise _ns_format_error(desc, values[int(bad.argmax())])
    try:
        secs = strs.astype('U19').astype('datetime64[s]').astype(np.int64)
    except ValueError:
        for x in values:
            try:
                np.datetime64(x[:19], 's')
            except ValueError:
                raise _ns_format_error(desc, x) from None
        raise
    frac = _digits_to_int(np, frac)
    # secs * 10**9 + frac must fit in an int64 without being NaT
    lo, hi = divmod(-_MAX_NS, 10**9)
    top, top_frac = divmod(_MAX_NS, 10**9)
    if ((secs < lo) | ((secs == lo) & (frac < hi)) |
            (secs > top) | ((secs == top) & (frac > top_frac))).any():
        raise _ns_range_error(desc)
    return secs * 10**9 + frac


# Columns of HHH:MM:SS.fffffffff that hold digits
_TIME_DIGITS = [i for i in range(19) if i not in (3, 6, 9)]


def _time_strs_to_ns(
    np: Any, values: List[str], desc: Description,
) -> 'numpy.ndarray':
    """Parse '[-]H[HH]:MM:SS.fffffffff' strings to int64 nanoseconds."""
    # One wider than a valid value, so longer ones fail the length check
    strs = np.array(values, dtype='U21')
    neg = np.char.startswith(strs, '-')
    strs = np.char.lstrip(strs, '-')
    lens = np.char.str_len(strs)
    # Pad the hours to 3 digits: HHH:MM:SS.fffffffff
    raw = np.frombuffer(np.char.zfill(strs, 19).astype('S19').tobytes(), dtype=np.uint8)
    raw = raw.reshape(-1, 19)
    # uint8, so a byte below '0' wraps above 9
    digits = raw - np.uint8(ord('0'))
    bad = (lens < 17) | (lens > 19) | (raw[:, 3] != ord(':')) | \
        (raw[:, 6] != ord(':')) | (raw[:, 9] != ord('.')) | \
        (digits[:, _TIME_DIGITS] > 9).any(axis=1)
    if bad.any():
        raise _ns_format_error(desc, values[int(bad.argmax())])
    secs = _digits_to_int(np, digits[:, 0:3]) * 3600 + \
        _digits_to_int(np, digits[:, 4:6]) * 60 + _digits_to_int(np, digits[:, 7:9])
    out = secs * 10**9 + _digits_to_int(np, digits[:, 10:])
    return np.where(neg, -out, out)


# numpy time units finer than a microsecond, and how many make one
_PER_US = {'ns': 10**3, 'ps': 10**6, 'fs': 10**9, 'as': 10**12}


def _sub_us_ns(np: Any, x: Any) -> int:
    """Return the nanoseconds below the microsecond of ``x``, 0 to 999."""
    if isinstance(x, (np.datetime64, np.timedelta64)):
        # From the integer in x's own unit: numpy arithmetic in [ns] can wrap
        unit, count = np.datetime_data(x.dtype)
        per_us = _PER_US.get(unit)
        if per_us is None:
            return 0
        return int(x.astype(np.int64)) * count % per_us * 1000 // per_us
    # pandas Timestamp and Timedelta; numpy reads only the datetime fields
    if isinstance(x, datetime.datetime):
        return getattr(x, 'nanosecond', 0)
    if isinstance(x, datetime.timedelta):
        return getattr(x, 'nanoseconds', 0)
    return 0


def _objects_to_ns(
    np: Any, values: List[Any], desc: Description,
) -> 'numpy.ndarray':
    """Convert datetimes or timedeltas (from a user converter) to nanoseconds."""
    unit = 'timedelta64[us]' if desc.type_code == 11 else 'datetime64[us]'
    try:
        us = np.array(values, dtype=unit).astype(np.int64)
    except (TypeError, ValueError):
        for x in values:
            try:
                np.array([x], dtype=unit)
            except (TypeError, ValueError):
                raise _ns_format_error(desc, x) from None
        raise
    # Nulls (None) came out as NaT; leave them for the caller
    nat = us == np.iinfo(np.int64).min
    sub = np.fromiter(
        (0 if null else _sub_us_ns(np, x) for x, null in zip(values, nat)),
        dtype=np.int64, count=len(values),
    )
    # us * 1000 + sub must fit in an int64 without being NaT
    lo, lo_sub = divmod(-_MAX_NS, 1000)
    hi, hi_sub = divmod(_MAX_NS, 1000)
    out_of_range = (us < lo) | ((us == lo) & (sub < lo_sub)) | \
        (us > hi) | ((us == hi) & (sub > hi_sub))
    if (out_of_range & ~nat).any():
        raise _ns_range_error(desc)
    return np.where(nat, us, us * 1000 + sub)


def _ascii_or_bytes(x: Any) -> Any:
    """Decode bytes (``use_unicode=False``); leave non-ASCII ones to be rejected."""
    if isinstance(x, (bytes, bytearray)):
        try:
            return x.decode('ascii')
        except UnicodeDecodeError:
            return x
    return x


def ns_array(values: Sequence[Any], desc: Description) -> 'numpy.ndarray':
    """
    Convert the values of a column with a scale above 6 to nanoseconds.

    DATETIME(9), TIMESTAMP(9) and TIME(9) values are passed through the
    decoders as strings (see ``is_ns``), so every DataFrame results type
    parses them here, the same way. NULLs and zero datetimes become NaT.

    Parameters
    ----------
    values : Sequence[Any]
        The column values: strings, bytes (with ``use_unicode=False``) or
        None, or the datetimes / timedeltas (pandas and numpy ones too) that
        a user converter returns
    desc : Description
        The column metadata

    Raises
    ------
    DataError
        If a DATETIME or TIMESTAMP value is outside the int64 range
        (1677-09-21 to 2262-04-11), or a value can not be parsed
    ImportError
        If numpy is not installed

    Returns
    -------
    numpy.ndarray
        datetime64[ns] or timedelta64[ns]

    """
    np: Any = get_numpy()
    if np is None:
        raise ImportError(
            f'numpy is required to read column {desc.name!r} with nanosecond '
            'precision into a DataFrame; install numpy',
        )
    values = [_ascii_or_bytes(x) for x in values]
    if desc.type_code == 11:
        placeholder, zeros = '0:00:00.000000000', set()
    else:
        placeholder, zeros = '1970-01-01 00:00:00.000000000', ZERO_DATETIMES
    nulls = np.fromiter(
        (x is None or x in zeros for x in values), dtype=bool, count=len(values),
    )
    values = [placeholder if null else x for x, null in zip(values, nulls)]
    if not values:
        out = np.zeros(0, dtype=np.int64)
    elif all(type(x) is str for x in values):
        for x in values:
            if not x.isascii():
                raise _ns_format_error(desc, x)
        if desc.type_code == 11:
            out = _time_strs_to_ns(np, values, desc)
        else:
            out = _datetime_strs_to_ns(np, values, desc)
    elif all(
        isinstance(
            x, (
                str, datetime.datetime, datetime.timedelta,
                np.datetime64, np.timedelta64,
            ),
        ) for x in values
    ):
        # NaT, from numpy or pandas, is the only value not equal to itself
        values = [
            None if null or x != x else x for x, null in zip(values, nulls)
        ]
        out = _objects_to_ns(np, values, desc)
    else:
        raise _ns_format_error(
            desc, next(x for x in values if not isinstance(x, str)),
        )
    out[nulls] = np.iinfo(np.int64).min
    return out.view(get_numpy_ns_type_map()[desc.type_code])


def signed(desc: Description) -> int:
    if ((desc.flags or 0) & UNSIGNED_FLAG and desc.type_code in INT_TYPES) or \
            (desc.charset == 63 and desc.type_code in CHAR_TYPES):
        return -desc.type_code
    return desc.type_code


def _description_to_numpy_schema(desc: List[Description]) -> Dict[str, Any]:
    """Convert description to numpy array schema info."""
    if get_numpy() is not None:
        numpy_type_map = get_numpy_type_map()
        numpy_type_map_cast_float = _get_numpy_type_map_cast_float()
        numpy_ns_type_map = get_numpy_ns_type_map()
        return dict(
            dtype=[
                (
                    x.name,
                    numpy_ns_type_map[x.type_code] if is_ns(x)
                    else numpy_type_map_cast_float[signed(x)]
                    if x.null_ok else numpy_type_map[signed(x)],
                )
                for x in desc
            ],
        )
    return {}


def _description_to_pandas_schema(desc: List[Description]) -> Dict[str, Any]:
    """Convert description to pandas DataFrame schema info."""
    if get_pandas() is not None:
        return dict(columns=[x.name for x in desc])
    return {}


def _decimalize_polars(desc: Description) -> Any:
    pl = get_polars()
    return pl.Decimal(desc.precision or 10, desc.scale or 0)  # type: ignore[union-attr]


def _description_to_polars_schema(desc: List[Description]) -> Dict[str, Any]:
    """Convert description to polars DataFrame schema info."""
    pl = get_polars()
    if pl is not None:
        polars_type_map = _get_polars_type_map_with_dates()
        polars_ns_type_map = get_polars_ns_type_map()
        with_columns = {}
        for x in desc:
            if is_ns(x):
                # Parsed by results_to_polars
                pass
            elif x.type_code in [7, 12]:
                if x.scale == 6:
                    with_columns[x.name] = pl.col(x.name).str.to_datetime(
                        '%Y-%m-%d %H:%M:%S.%6f', time_unit='us',
                    )
                else:
                    with_columns[x.name] = pl.col(x.name).str.to_datetime(
                        '%Y-%m-%d %H:%M:%S', time_unit='us',
                    )
            elif x.type_code == 10:
                with_columns[x.name] = pl.col(x.name).str.to_date('%Y-%m-%d')

        return dict(
            schema=dict(
                schema=[
                    (
                        x.name, _decimalize_polars(x)
                        if x.type_code in DECIMAL_TYPES
                        else polars_ns_type_map[x.type_code] if is_ns(x)
                        else polars_type_map[signed(x)],
                    )
                    for x in desc
                ],
            ),
            with_columns=with_columns,
        )
    return {}


def _decimalize_arrow(desc: Description) -> Any:
    pa = get_pyarrow()
    return pa.decimal128(  # type: ignore[union-attr]
        desc.precision or 10, desc.scale or 0,
    )


def _description_to_arrow_schema(desc: List[Description]) -> Dict[str, Any]:
    """Convert description to Arrow Table schema info."""
    pa = get_pyarrow()
    if pa is not None:
        pyarrow_type_map = get_pyarrow_type_map()
        pyarrow_ns_type_map = get_pyarrow_ns_type_map()
        return dict(
            schema=pa.schema([
                (
                    x.name, _decimalize_arrow(x)
                    if x.type_code in DECIMAL_TYPES
                    else pyarrow_ns_type_map[x.type_code] if is_ns(x)
                    else pyarrow_type_map[signed(x)],
                )
                for x in desc
            ]),
        )
    return {}


def results_to_numpy(
    desc: List[Description],
    res: Optional[DBAPIResult],
    single: Optional[bool] = False,
    schema: Optional[Dict[str, Any]] = None,
) -> Optional[Result]:
    """
    Convert results to numpy.

    Parameters
    ----------
    desc : list of Descriptions
        The column metadata
    res : tuple or list of tuples
        The query results
    single : bool, optional
        Is this a single result (i.e., from `fetchone`)?
    schema : Dict[str, Any], optional
        Cached schema for current output format

    Returns
    -------
    numpy.array
        If `numpy` is available
    tuple or list of tuples
        If `numpy` is not available

    """
    if not res:
        return res
    np = get_numpy()
    if np is not None:
        schema = _description_to_numpy_schema(desc) if schema is None else schema
        if any(is_ns(x) for x in desc):
            return _results_to_numpy_ns(
                desc, [res] if single else list(res), schema,
            )
        if single:
            return np.array([res], **schema)
        return np.array(list(res), **schema)
    warnings.warn(
        'numpy is not available; unable to convert to array',
        RuntimeWarning,
    )
    return res


def _results_to_numpy_ns(
    desc: List[Description],
    rows: List[Any],
    schema: Dict[str, Any],
) -> 'numpy.ndarray':
    """Build a numpy array with columns that need ``ns_array``."""
    np: Any = get_numpy()
    dtype = np.dtype(schema['dtype'])
    # Load the scale-9 columns as objects, then parse them into place.
    # Data API rows can be lists, which numpy reads as a dimension.
    staged = np.array(
        [tuple(x) for x in rows], dtype=[
            (name, object if is_ns(x) else dtype[i])
            for i, (name, x) in enumerate(zip(dtype.names, desc))
        ],
    )
    out = np.empty(len(staged), dtype=dtype)
    for name, x in zip(dtype.names, desc):
        out[name] = ns_array(staged[name], x) if is_ns(x) else staged[name]
    return out


def results_to_pandas(
    desc: List[Description],
    res: Optional[DBAPIResult],
    single: Optional[bool] = False,
    schema: Optional[Dict[str, Any]] = None,
) -> Optional[Result]:
    """
    Convert results to pandas.

    Parameters
    ----------
    desc : list of Descriptions
        The column metadata
    res : tuple or list of tuples
        The query results
    single : bool, optional
        Is this a single result (i.e., from `fetchone`)?
    schema : Dict[str, Any], optional
        Cached schema for current output format

    Returns
    -------
    DataFrame
        If `pandas` is available
    tuple or list of tuples
        If `pandas` is not available

    """
    if not res:
        return res
    pd = get_pandas()
    if pd is not None:
        schema = _description_to_pandas_schema(desc) if schema is None else schema
        return pd.DataFrame(results_to_numpy(desc, res, single=single, schema=schema))
    warnings.warn(
        'pandas is not available; unable to convert to DataFrame',
        RuntimeWarning,
    )
    return res


def results_to_polars(
    desc: List[Description],
    res: Optional[DBAPIResult],
    single: Optional[bool] = False,
    schema: Optional[Dict[str, Any]] = None,
) -> Optional[Result]:
    """
    Convert results to polars.

    Parameters
    ----------
    desc : list of Descriptions
        The column metadata
    res : tuple or list of tuples
        The query results
    single : bool, optional
        Is this a single result (i.e., from `fetchone`)?
    schema : Dict[str, Any], optional
        Cached schema for current output format

    Returns
    -------
    DataFrame
        If `polars` is available
    tuple or list of tuples
        If `polars` is not available

    """
    if not res:
        return res
    pl = get_polars()
    if pl is not None:
        schema = _description_to_polars_schema(desc) if schema is None else schema
        ns = [x for x in desc if is_ns(x)]
        pl_schema = schema.get('schema', {})
        if ns:
            # Load the scale-9 columns as objects, then parse them into place
            pl_schema = dict(
                schema=[
                    (name, pl.Object if is_ns(x) else dtype)
                    for (name, dtype), x in zip(pl_schema['schema'], desc)
                ],
            )
        if single:
            out = pl.DataFrame([res], orient='row', **pl_schema)
        else:
            out = pl.DataFrame(res, orient='row', **pl_schema)
        if ns:
            out = out.with_columns([
                pl.Series(x.name, ns_array(out[x.name].to_list(), x)) for x in ns
            ])
        with_columns = schema.get('with_columns')
        if with_columns:
            return out.with_columns(**with_columns)
        return out
    warnings.warn(
        'polars is not available; unable to convert to DataFrame',
        RuntimeWarning,
    )
    return res


def results_to_arrow(
    desc: List[Description],
    res: Optional[DBAPIResult],
    single: Optional[bool] = False,
    schema: Optional[Dict[str, Any]] = None,
) -> Optional[Result]:
    """
    Convert results to Arrow.

    Parameters
    ----------
    desc : list of Descriptions
        The column metadata
    res : tuple or list of tuples
        The query results
    single : bool, optional
        Is this a single result (i.e., from `fetchone`)?
    schema : Dict[str, Any], optional
        Cached schema for current output format

    Returns
    -------
    Table
        If `pyarrow` is available
    tuple or list of tuples
        If `pyarrow` is not available

    """
    if not res:
        return res
    pa = get_pyarrow()
    if pa is not None:
        names = [x[0] for x in desc]
        schema = _description_to_arrow_schema(desc) if schema is None else schema
        if any(is_ns(x) for x in desc):
            return _results_to_arrow_ns(
                desc, [res] if single else res, schema,
            )
        if single:
            if isinstance(res, dict):
                return pa.Table.from_pylist([res], **schema)
            else:
                return pa.Table.from_pylist([dict(zip(names, res))], **schema)
        if isinstance(res[0], dict):
            return pa.Table.from_pylist(res, **schema)
        else:
            return pa.Table.from_pylist([dict(zip(names, x)) for x in res], **schema)
    warnings.warn(
        'pyarrow is not available; unable to convert to Table',
        RuntimeWarning,
    )
    return res


def _results_to_arrow_ns(
    desc: List[Description],
    rows: Sequence[Any],
    schema: Dict[str, Any],
) -> 'pyarrow.Table':
    """Build an Arrow Table with columns that need ``ns_array``."""
    pa: Any = get_pyarrow()
    if isinstance(rows[0], dict):
        rows = [tuple(row[x.name] for x in desc) for row in rows]
    # Build every column, so a result of only scale-9 columns keeps its rows.
    # Index by position: a name can appear twice (SELECT a.t, b.t).
    arrays = []
    for i, (field, x) in enumerate(zip(schema['schema'], desc)):
        values = [row[i] for row in rows]
        if is_ns(x):
            arrays.append(
                pa.array(ns_array(values, x), type=field.type, from_pandas=True),
            )
        else:
            arrays.append(pa.array(values, type=field.type))
    return pa.Table.from_arrays(arrays, schema=schema['schema'])


def results_to_namedtuple(
    desc: List[Description],
    res: Optional[DBAPIResult],
    single: Optional[bool] = False,
    schema: Optional[Dict[str, Any]] = None,
) -> Optional[Result]:
    """
    Convert results to namedtuples.

    Parameters
    ----------
    desc : list of Descriptions
        The column metadata
    res : tuple or list of tuples
        The query results
    single : bool, optional
        Is this a single result (i.e., from `fetchone`)?
    schema : Dict[str, Any], optional
        Cached schema for current output format

    Returns
    -------
    namedtuple
        If single is True
    list of namedtuples
        If single is False

    """
    if not res:
        return res
    tup = collections.namedtuple(  # type: ignore
        'Row', list(
            [x[0] for x in desc],
        ), rename=True,
    )
    if single:
        return tup(*res)
    return [tup(*x) for x in res]


def results_to_dict(
    desc: List[Description],
    res: Optional[DBAPIResult],
    single: Optional[bool] = False,
    schema: Optional[Dict[str, Any]] = None,
) -> Optional[Result]:
    """
    Convert results to dicts.

    Parameters
    ----------
    desc : list of Descriptions
        The column metadata
    res : tuple or list of tuples
        The query results
    single : bool, optional
        Is this a single result (i.e., from `fetchone`)?
    schema : Dict[str, Any], optional
        Cached schema for current output format

    Returns
    -------
    dict
        If single is True
    list of dicts
        If single is False

    """
    if not res:
        return res
    names = [x[0] for x in desc]
    if single:
        return dict(zip(names, res))
    return [dict(zip(names, x)) for x in res]


def results_to_tuple(
    desc: List[Description],
    res: Optional[DBAPIResult],
    single: Optional[bool] = False,
    schema: Optional[Dict[str, Any]] = None,
) -> Optional[Result]:
    """
    Convert results to tuples.

    Parameters
    ----------
    desc : list of Descriptions
        The column metadata
    res : tuple or list of tuples
        The query results
    single : bool, optional
        Is this a single result (i.e., from `fetchone`)?
    schema : Dict[str, Any], optional
        Cached schema for current output format

    Returns
    -------
    tuple
        If single is True
    list of tuples
        If single is False

    """
    if not res:
        return res
    if single:
        if type(res) is tuple:
            return res
        return tuple(res)
    if type(res[0]) is tuple:
        return list(res)
    return [tuple(x) for x in res]


def _no_schema(desc: List[Description]) -> Optional[Dict[str, Any]]:
    return {}


_converters: Dict[
    str, Callable[
        [
            List[Description], Optional[DBAPIResult],
            Optional[bool], Optional[Dict[str, Any]],
        ],
        Optional[Result],
    ],
] = {
    'tuple': results_to_tuple,
    'tuples': results_to_tuple,
    'namedtuple': results_to_namedtuple,
    'namedtuples': results_to_namedtuple,
    'dict': results_to_dict,
    'dicts': results_to_dict,
    'numpy': results_to_numpy,
    'pandas': results_to_pandas,
    'polars': results_to_polars,
    'arrow': results_to_arrow,
    'pyarrow': results_to_arrow,
}

_schema_converters: Dict[
    str, Callable[
        [List[Description]], Optional[Dict[str, Any]],
    ],
] = {
    'tuple': _no_schema,
    'tuples': _no_schema,
    'namedtuple': _no_schema,
    'namedtuples': _no_schema,
    'dict': _no_schema,
    'dicts': _no_schema,
    'structsequence': _no_schema,
    'structsequences': _no_schema,
    'numpy': _description_to_numpy_schema,
    'pandas': _description_to_numpy_schema,
    'polars': _description_to_polars_schema,
    'arrow': _description_to_arrow_schema,
    'pyarrow': _description_to_arrow_schema,
}


def format_results(
    format: str,
    desc: List[Description],
    res: Optional[DBAPIResult],
    single: bool = False,
    schema: Optional[Dict[str, Any]] = None,
) -> Optional[Result]:
    """
    Convert results to format specified in the package options.

    Parameters
    ----------
    format : str
        Name of the format type
    desc : list of Descriptions
        The column metadata
    res : tuple or list of tuples
        The query results
    single : bool, optional
        Is this a single result (i.e., from `fetchone`)?
    schema : Dict[str, Any], optional
        Cached schema for current output format

    Returns
    -------
    list of (named)tuples, list of dicts or DataFrame
        If single is False
    (named)tuple, dict, or DataFrame
        If single is True

    """
    return _converters[format](desc, res, single, schema)


def get_schema(
    format: str,
    desc: List[Description],
) -> Dict[str, Any]:
    """
    Convert a DB-API description to a format schema.

    Parameters
    ----------
    format : str
        Name of the format type
    desc : list of Descriptions
        The column metadata

    Returns
    -------
    Dict[str, Any]
        A dictionary of function parameters containing schema information
        for the given format type

    """
    if format in _schema_converters:
        return _schema_converters[format](desc) or {}
    return {}
