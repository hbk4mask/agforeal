"""Find files or tables on GCP and read a bounded number of rows from them."""
import bz2
import csv
import gzip
import io
import json
import re
from collections import defaultdict
from dataclasses import dataclass, field
from functools import lru_cache
from urllib.parse import unquote

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.orc as orc
import pyarrow.parquet as pq

from . import config

MB = 1024 * 1024
MAX_LISTED = 5000        # objects listed under a folder
MAX_FILES = 20           # files mixed together for a random sample
MAX_TEXT_BYTES = 64 * MB  # most text read from one file


class SampleError(Exception):
    """A problem the user can act on. The message is shown as is."""


@dataclass
class Options:
    how: str = "random"       # random | first
    header: str = "auto"      # auto | yes | no   (CSV)
    delimiter: str = "auto"   # auto or one character (CSV)


@dataclass
class Source:
    kind: str                 # gcs | bq
    path: str
    format: str = ""
    files: list = field(default_factory=list)
    notes: list = field(default_factory=list)
    rows: int | None = None


@lru_cache
def storage_client():
    from google.cloud import storage
    return storage.Client()


@lru_cache
def bq_client():
    from google.cloud import bigquery
    return bigquery.Client()


# ---------- paths ----------

BQ_PATH = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]\.\w+\.[\w$-]+$")


def parse_path(raw: str) -> tuple[str, str]:
    """Return ("gcs", "bucket/key") or ("bq", "project.dataset.table")."""
    p = raw.strip().strip("`\"'")
    for host in ("https://console.cloud.google.com/storage/browser/",
                 "https://storage.cloud.google.com/", "https://storage.googleapis.com/"):
        if p.startswith(host):
            p = p[len(host):].removeprefix("_details/")
            p = "gs://" + unquote(re.split(r"[;?#]", p)[0])
    if p.startswith("gs://"):
        p = p[5:]
        bucket = p.split("/")[0]
        if not re.fullmatch(r"[a-z0-9][a-z0-9._-]+", bucket):
            raise SampleError("The bucket name in that path isn't valid. Wildcards work after the bucket name only.")
        return "gcs", p if "/" in p else p + "/"
    p = p.removeprefix("bq://")
    p = re.sub(r"^([a-z][a-z0-9-]+):", r"\1.", p)
    if BQ_PATH.match(p):
        return "bq", p
    raise SampleError("Enter a Cloud Storage path (gs://bucket/folder/file.parquet) "
                      "or a BigQuery table (project.dataset.table).")


def _wildcard_at(key: str) -> int:
    m = re.search(r"[*?]", key)
    return m.start() if m else -1


def is_allowed(kind: str, path: str, allowed=None) -> bool:
    for rule in config.ALLOWED_PATHS if allowed is None else allowed:
        if rule == "*":
            return True
        sep, scheme = ("/", "gs://") if kind == "gcs" else (".", "bq://")
        if not rule.startswith(scheme):
            continue
        base = rule[5:].rstrip(sep)
        # Compare whole path segments: gs://data must not open gs://data-private.
        if path == base or path.startswith(base + sep):
            return True
    return False


def check_allowed(kind: str, path: str) -> None:
    literal = path
    if kind == "gcs" and (i := _wildcard_at(path)) >= 0:
        literal = path[:path.rfind("/", 0, i) + 1]
    if not config.ALLOWED_PATHS:
        raise SampleError("No paths are open yet. Whoever runs this app needs to set ALLOWED_PATHS.")
    if not is_allowed(kind, literal):
        raise SampleError("This app isn't set up to read that path. "
                          "Ask whoever runs it to add the path to ALLOWED_PATHS.")


# ---------- finding files ----------

EXT = {".parquet": "parquet", ".pq": "parquet", ".orc": "orc", ".avro": "avro", ".csv": "csv",
       ".tsv": "csv", ".psv": "csv", ".txt": "csv", ".json": "json", ".jsonl": "json", ".ndjson": "json"}
CODECS = (".gz", ".bz2", ".zst")


def _format_from_name(name: str) -> str:
    low = name.lower()
    for c in CODECS:
        low = low.removesuffix(c)
    m = re.search(r"\.[a-z]+$", low)
    return EXT.get(m.group(), "") if m else ""


def _sniff(blob) -> str:
    with blob.open("rb", chunk_size=MB) as f:
        head = f.read(4)
        f.seek(0)
        if head[:4] == b"PAR1":
            return "parquet"
        if head[:3] == b"ORC":
            return "orc"
        if head == b"Obj\x01":
            return "avro"
        text = _open_text(f, blob.name).read(4096).lstrip(b"\xef\xbb\xbf \t\r\n")
    if b"\x00" in text:
        raise SampleError("That file isn't in a format this app reads "
                          "(Parquet, ORC, Avro, CSV or JSON).")
    return "json" if text[:1] in (b"{", b"[") else "csv"


def _glob_regex(pattern: str) -> re.Pattern:
    out = ""
    for part in re.split(r"(\*\*|\*|\?)", pattern):
        out += {"**": ".*", "*": "[^/]*", "?": "[^/]"}.get(part, re.escape(part))
    return re.compile(out + r"(/.*)?$")


def locate(raw: str) -> Source:
    kind, path = parse_path(raw)
    check_allowed(kind, path)
    if kind == "bq":
        return Source("bq", path, "BigQuery table")

    bucket_name, key = path.split("/", 1)
    bucket = storage_client().bucket(bucket_name)
    src = Source("gcs", path)
    wild = _wildcard_at(key)
    if key and not key.endswith("/") and wild < 0:
        blob = bucket.get_blob(key)
        if blob is not None and blob.size:
            src.files = [blob]
    if not src.files:
        if wild >= 0:
            prefix, match = key[:wild], _glob_regex(key).match
        else:
            prefix, match = (key.rstrip("/") + "/" if key else ""), lambda _: True
        listed = list(bucket.list_blobs(prefix=prefix, max_results=MAX_LISTED))
        if len(listed) == MAX_LISTED:
            src.notes.append(f"This folder is large, so only its first {MAX_LISTED:,} files were considered.")
        if any("/_delta_log/" in "/" + b.name for b in listed):
            src.notes.append("This looks like a Delta table. Files are read directly, "
                             "so the sample may include rows that were since deleted.")
        root = prefix.rfind("/") + 1
        src.files = [b for b in listed if b.size and match(b.name) and not b.name.endswith("/")
                     and not any(s[:1] in ("_", ".") and "=" not in s for s in b.name[root:].split("/"))]
        src.files = [b for b in src.files if is_allowed("gcs", f"{bucket_name}/{b.name}")]
    if not src.files:
        raise SampleError("Nothing to read at that path. Check the spelling, and that the files aren't empty.")

    sizes = defaultdict(int)
    for b in src.files:
        sizes[_format_from_name(b.name)] += b.size
    if set(sizes) == {""}:
        src.format = _sniff(src.files[0])
    else:
        sizes.pop("", None)
        src.format = max(sizes, key=sizes.get)
        same = [b for b in src.files if _format_from_name(b.name) == src.format]
        if len(same) < len(src.files):
            src.notes.append(f"Read the {len(same)} {src.format} files and skipped "
                             f"{len(src.files) - len(same)} others.")
        src.files = same
    return src


# ---------- reading ----------

def read(src: Source, want: int, opts: Options, rng) -> pa.Table:
    if src.kind == "bq":
        return _read_bq(src, want, opts, rng)
    one = {"parquet": _read_parquet, "orc": _read_orc, "avro": _read_avro,
           "csv": _read_csv, "json": _read_json}[src.format]
    files = list(src.files)
    if opts.how == "random":
        files = [files[i] for i in rng.permutation(len(files))]
        spread = min(len(files), MAX_FILES)
        quota = -(-want // spread)
    else:
        spread, quota = 1, want

    got: dict = {}
    total = 0
    for i, blob in enumerate(files):
        if (total >= want and i >= spread) or i >= max(MAX_FILES, 50):
            break
        need = quota if opts.how == "random" else want - total
        if need <= 0:
            break
        got[blob.name] = (blob, _with_partitions(one(blob, need, opts, rng), blob.name))
        total += got[blob.name][1].num_rows
    if total < want and opts.how == "random":  # uneven files: take more from the big ones
        for name, (blob, t) in list(got.items()):
            if total >= want:
                break
            if t.num_rows >= quota:
                more = _with_partitions(one(blob, want - total + t.num_rows, opts, rng), name)
                total += more.num_rows - t.num_rows
                got[name] = (blob, more)

    table = _concat([t for _, t in got.values()])
    if src.format == "csv":
        table = _infer_types(table)
    # Columns with no type at all (always null) are treated as text.
    for i, f in enumerate(table.schema):
        if pa.types.is_null(f.type):
            table = table.set_column(i, f.name, pa.nulls(table.num_rows, pa.string()))
        elif pa.types.is_dictionary(f.type):
            table = table.set_column(i, f.name, table.column(i).cast(f.type.value_type))
    if not table.num_columns or not table.num_rows:
        raise SampleError("The files at that path have no rows.")
    return table


def _with_partitions(t: pa.Table, name: str) -> pa.Table:
    """Add key=value folder names as columns, the way Spark and Hive do."""
    for seg in name.split("/")[:-1]:
        k, eq, v = seg.partition("=")
        if eq and k and k not in t.column_names:
            v = None if v == "__HIVE_DEFAULT_PARTITION__" else unquote(v)
            t = t.append_column(k, pa.array([v] * t.num_rows, pa.string()))
    return t


def _concat(tables: list[pa.Table]) -> pa.Table:
    try:
        return pa.concat_tables(tables, promote_options="permissive")
    except (pa.ArrowInvalid, pa.ArrowTypeError):
        # Same column, different types in different files: fall back to text for it.
        types = defaultdict(set)
        for t in tables:
            for f in t.schema:
                types[f.name].add(f.type)
        fixed = []
        for t in tables:
            for i, f in enumerate(t.schema):
                if len(types[f.name]) > 1:
                    t = t.set_column(i, f.name, pa.array(
                        [None if v is None else str(v) for v in t.column(i).to_pylist()], pa.string()))
            fixed.append(t)
        return pa.concat_tables(fixed, promote_options="permissive")


def _take(batches, want) -> list:
    out, n = [], 0
    for b in batches:
        out.append(b.slice(0, want - n))
        n += out[-1].num_rows
        if n >= want:
            break
    return out


def _dedupe(names) -> list[str]:
    seen, out = set(), []
    for i, n in enumerate(names):
        base = n = str(n).strip() or f"column_{i + 1}"
        k = 2
        while n in seen:
            n, k = f"{base}_{k}", k + 1
        seen.add(n)
        out.append(n)
    return out


def _read_parquet(blob, want, opts, rng):
    with blob.open("rb", chunk_size=4 * MB) as f:
        pf = pq.ParquetFile(f)
        groups = list(range(pf.num_row_groups))
        if opts.how == "random":
            groups = [int(g) for g in rng.permutation(groups)]
        batches = (b for g in groups for b in pf.iter_batches(min(want, 10_000), row_groups=[g]))
        t = pa.Table.from_batches(_take(batches, want), pf.schema_arrow)
    return t.rename_columns(_dedupe(t.column_names))


def _read_orc(blob, want, opts, rng):
    with blob.open("rb", chunk_size=4 * MB) as f:
        of = orc.ORCFile(f)
        stripes = list(range(of.nstripes))
        if opts.how == "random":
            stripes = [int(s) for s in rng.permutation(stripes)]
        return pa.Table.from_batches(_take((of.read_stripe(s) for s in stripes), want), of.schema)


def _read_avro(blob, want, opts, rng):
    import fastavro
    rows = []
    with blob.open("rb", chunk_size=4 * MB) as f:
        for r in fastavro.reader(f):
            rows.append(r)
            if len(rows) >= want:
                break
    return _rows_to_table(rows)


def _open_text(f, name):
    magic = f.read(4)
    f.seek(0)
    if magic[:2] == b"\x1f\x8b":
        return gzip.GzipFile(fileobj=f)
    if magic[:3] == b"BZh":
        return bz2.BZ2File(f)
    if magic == b"\x28\xb5\x2f\xfd":
        return pa.CompressedInputStream(pa.PythonFile(f, "r"), "zstd")
    return f


def _read_text(blob, want, opts, rng) -> tuple[bytes, list[bytes]]:
    """Return the first line, and chunks made of whole lines."""
    window = int(min(MAX_TEXT_BYTES, max(MB, want * 4096)))
    with blob.open("rb", chunk_size=MB) as raw:
        f = _open_text(raw, blob.name)
        seekable = f is raw
        if opts.how == "random" and seekable and blob.size > window * 2:
            first = f.read(MB).split(b"\n", 1)[0]
            chunks, part = [], window // 4
            span = blob.size // 4
            for k in range(4):  # one random spot in each quarter of the file
                f.seek(k * span + int(rng.integers(0, max(1, span - part))))
                piece = f.read(part)
                a, b = piece.find(b"\n"), piece.rfind(b"\n")
                if b > a >= 0:
                    chunks.append(piece[a + 1:b + 1])
            return first, chunks
        data = f.read(window)
        if len(data) == window and f.read(1):
            data = data[:data.rfind(b"\n") + 1] or data
    data = data.removeprefix(b"\xef\xbb\xbf")
    return data.split(b"\n", 1)[0], [data]


def _utf8(b: bytes) -> bytes:
    try:
        b.decode("utf-8")
        return b
    except UnicodeDecodeError:
        return b.decode("latin-1").encode("utf-8")


def _looks_numeric(s: str) -> bool:
    return bool(re.fullmatch(r"\s*[+-]?[\d.,:/ -]*\d[\d.,:/ -]*\s*", s))


def _read_csv(blob, want, opts, rng):
    first, chunks = _read_text(blob, want, opts, rng)
    first = _utf8(first.removeprefix(b"\xef\xbb\xbf")).decode().rstrip("\r")
    delim = opts.delimiter
    if delim == "auto":
        delim = max(",\t|;", key=lambda d: len(next(csv.reader([first], delimiter=d), [])))
    cells = next(csv.reader([first], delimiter=delim), [])
    header = opts.header == "yes" or (
        opts.header == "auto" and len(set(cells)) == len(cells)
        and all(c.strip() and not _looks_numeric(c) for c in cells))
    names = _dedupe(cells) if header else [f"column_{i + 1}" for i in range(len(cells))]
    tables = []
    for chunk in chunks:
        if header and chunk.startswith(first.encode()[:200]):
            chunk = chunk.split(b"\n", 1)[1] if b"\n" in chunk else b""
        if not chunk.strip():
            continue
        chunk = _utf8(chunk)
        tables.append(pacsv.read_csv(
            io.BytesIO(chunk),
            read_options=pacsv.ReadOptions(column_names=names, block_size=len(chunk) + 1),
            parse_options=pacsv.ParseOptions(delimiter=delim, newlines_in_values=True,
                                             invalid_row_handler=lambda _: "skip"),
            convert_options=pacsv.ConvertOptions(
                column_types={n: pa.string() for n in names}, strings_can_be_null=True,
                null_values=["", "NULL", "null", "\\N"])))
    if not tables:
        return pa.table({n: pa.array([], pa.string()) for n in names})
    return _pick(pa.concat_tables(tables), want, opts, rng)


def _pick(t, want, opts, rng):
    if t.num_rows <= want:
        return t
    if opts.how == "first":
        return t.slice(0, want)
    return t.take(pa.array(np.sort(rng.choice(t.num_rows, want, replace=False))))


def _infer_types(t: pa.Table) -> pa.Table:
    for i, name in enumerate(t.column_names):
        col = t.column(i).combine_chunks()
        vals = col.drop_null()
        if not len(vals) or pc.any(pc.match_substring_regex(vals, r"^[+-]?0\d")).as_py():
            continue  # leading zeros mean an identifier (postcode, account), so keep as text
        for typ in (pa.int64(), pa.float64(), pa.date32(), pa.timestamp("us"), pa.timestamp("us", "UTC")):
            try:
                t = t.set_column(i, name, pc.cast(col, typ))
                break
            except pa.ArrowInvalid:
                pass
        else:
            low = pc.utf8_lower(vals)
            if pc.all(pc.is_in(low, pa.array(["true", "false"]))).as_py():
                t = t.set_column(i, name, pc.equal(pc.utf8_lower(col), "true"))
    return t


def _read_json(blob, want, opts, rng):
    _, chunks = _read_text(blob, want, opts, rng)
    rows = []
    for chunk in chunks:
        if chunk.lstrip()[:1] == b"[":
            rows = _whole_json(blob)
            break
        for line in chunk.splitlines():
            if line.strip():
                try:
                    rows.append(json.loads(line))
                except ValueError:
                    pass
    if not any(isinstance(r, dict) for r in rows):
        rows = _whole_json(blob) if not rows else rows
    return _pick(_rows_to_table(rows), want, opts, rng)


def _whole_json(blob):
    with blob.open("rb") as raw:
        data = _open_text(raw, blob.name).read(MAX_TEXT_BYTES + 1)
    if len(data) > MAX_TEXT_BYTES:
        raise SampleError("That JSON file is one large array. Convert it to one object per line and try again.")
    try:
        doc = json.loads(data)
    except ValueError:
        raise SampleError("That JSON file couldn't be read. It needs one object per line, or a single array.")
    return doc if isinstance(doc, list) else [doc]


def _rows_to_table(rows) -> pa.Table:
    rows = [r if isinstance(r, dict) else {"value": r} for r in rows]
    names = list(dict.fromkeys(k for r in rows for k in r))
    cols = {}
    for n in names:
        vals = [r.get(n) for r in rows]
        try:
            cols[n] = pa.array(vals)
        except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError):
            kinds = {type(v) for v in vals if v is not None}
            if kinds <= {int, float}:
                cols[n] = pa.array([None if v is None else float(v) for v in vals])
            else:
                cols[n] = pa.array([v if v is None or isinstance(v, str) else json.dumps(v, default=str)
                                    for v in vals], pa.string())
    return pa.table(cols)


def _read_bq(src, want, opts, rng):
    client = bq_client()
    table = client.get_table(src.path)
    if table.table_type not in ("TABLE", "SNAPSHOT", "CLONE"):
        raise SampleError(f"That's a {table.table_type.lower().replace('_', ' ')}, and only stored tables can be "
                          "sampled without running a query. Point to one of the tables behind it.")
    src.rows = table.num_rows
    if not table.num_rows:
        raise SampleError("That table has no rows.")
    # list_rows reads storage directly, so no query is billed.
    parts = 5 if opts.how == "random" and table.num_rows > want * 2 else 1
    span, each, tables = table.num_rows // parts, -(-want // parts), []
    for k in range(parts):
        start = k * span + (int(rng.integers(0, max(1, span - each))) if parts > 1 else 0)
        rows = client.list_rows(table, max_results=each, start_index=start)
        tables.append(rows.to_arrow(create_bqstorage_client=False))
    return pa.concat_tables(tables).slice(0, want)
