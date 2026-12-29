"""Turn a source plus a schema into a sample, and write it out."""
import base64
import datetime as dt
import hashlib
import hmac
import io
import json
import math

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from . import config
from .reader import SampleError
from .synth import Generator

TYPES = {"string": pa.string(), "int64": pa.int64(), "float64": pa.float64(), "boolean": pa.bool_(),
         "date": pa.date32(), "timestamp": pa.timestamp("us")}


def plain(v):
    """Make any value safe for JSON."""
    if isinstance(v, bytes):
        return base64.b64encode(v).decode()
    if isinstance(v, (dt.datetime, dt.date, dt.time)):
        return v.isoformat()
    if isinstance(v, float) and not math.isfinite(v):
        return None
    if isinstance(v, dict):
        return {k: plain(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [plain(x) for x in v]
    return v if isinstance(v, (str, int, float, bool, type(None))) else str(v)


def to_text(v):
    v = plain(v)
    return v if v is None or isinstance(v, str) else json.dumps(v, ensure_ascii=False)


def cast(col: pa.Array, target: pa.DataType) -> tuple[pa.Array, int]:
    """Convert col, blanking what can't convert. Returns the number blanked."""
    if col.type == target:
        return col, 0
    if pa.types.is_string(target) and (pa.types.is_nested(col.type) or pa.types.is_binary(col.type)
                                       or pa.types.is_large_binary(col.type)):
        return pa.array([to_text(v) for v in col.to_pylist()], target), 0
    try:
        return pc.cast(col, target), 0
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
        pass

    def one(v):
        try:
            if v is None:
                return None
            if pa.types.is_integer(target):
                i = int(v) if isinstance(v, (int, bool)) else round(float(v))
                return i if -2 ** 63 <= i < 2 ** 63 else None
            if pa.types.is_floating(target):
                return float(v)
            if pa.types.is_boolean(target):
                return {"true": True, "1": True, "yes": True, "y": True, "t": True,
                        "false": False, "0": False, "no": False, "n": False, "f": False}.get(str(v).strip().lower())
            if pa.types.is_date(target) or pa.types.is_timestamp(target):
                if not isinstance(v, dt.date):
                    v = dt.datetime.fromisoformat(str(v).strip())
                if pa.types.is_date(target):
                    return v.date() if isinstance(v, dt.datetime) else v
                if not isinstance(v, dt.datetime):
                    v = dt.datetime.combine(v, dt.time())
                return v.astimezone(dt.timezone.utc).replace(tzinfo=None) if v.tzinfo else v
            return str(v)
        except (ValueError, TypeError, OverflowError):
            return None
    out = pa.array([one(v) for v in col.to_pylist()], target)
    return out, out.null_count - col.null_count


def build(pool: pa.Table, columns: list[dict], n: int, seed: int) -> tuple[pa.Table, list[str]]:
    gen = Generator(seed)
    notes, arrays, names = [], [], []
    uses_real = any(c["rule"] in ("keep", "hash") and c["source"] for c in columns)
    if uses_real:
        if pool.num_rows < n:
            notes.append(f"Only {pool.num_rows:,} source rows were available, and kept or hashed columns "
                         f"can't go beyond them, so the sample has {pool.num_rows:,} rows.")
            n = pool.num_rows
        picked = pool.take(pa.array(gen.np.choice(pool.num_rows, n, replace=False)))
    for c in columns:
        name, src, rule, typ = c["name"], c["source"], c["rule"], c["type"]
        if src and src not in pool.column_names:
            raise SampleError(f"The source has no column called {src}.")
        if rule == "null":
            t = TYPES.get(typ) or (pool.schema.field(src).type if src else pa.string())
            arr = pa.nulls(n, t)
        elif c["values"].strip() and rule == "generate":
            try:
                arr = gen.from_rule(c["values"], typ, n)
            except ValueError as e:
                raise SampleError(f"Values for {name}: {e}.")
        elif not src:
            if rule != "generate":
                raise SampleError(f"{name} is a new column, so it can only be generated or left empty.")
            arr = gen.new(name, typ, n)
        elif rule == "generate":
            col = pool.column(src).combine_chunks()
            arr = gen.like(col, src, n)
            if col.null_count == len(col):
                notes.append(f"{name} is empty in the rows that were read, so it's empty here too.")
        else:
            arr = picked.column(src).combine_chunks()
            if rule == "hash":
                arr = pa.array([None if v is None else hmac.new(
                    config.HASH_KEY.encode(), to_text(v).encode(), hashlib.sha256).hexdigest()[:24]
                    for v in arr.to_pylist()], pa.string())
        if typ in TYPES:
            arr, lost = cast(arr, TYPES[typ])
            if lost:
                notes.append(f"{lost:,} values in {name} couldn't become {typ} and were left empty.")
        arrays.append(arr)
        names.append(name)
    return pa.table(arrays, names=names), notes


def write(t: pa.Table, fmt: str) -> bytes:
    out = io.BytesIO()
    if fmt == "parquet":
        pq.write_table(t, out)
    elif fmt == "jsonl":
        for b in t.to_batches(max_chunksize=5000):
            for row in b.to_pylist():
                out.write(json.dumps(plain(row), ensure_ascii=False).encode() + b"\n")
    else:
        for i, f in enumerate(t.schema):
            if pa.types.is_nested(f.type) or pa.types.is_binary(f.type) or pa.types.is_large_binary(f.type):
                t = t.set_column(i, f.name, cast(t.column(i).combine_chunks(), pa.string())[0])
        pacsv.write_csv(t, out)
    return out.getvalue()
