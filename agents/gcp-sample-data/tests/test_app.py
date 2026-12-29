"""Runs the whole app against a local Cloud Storage emulator. No GCP account needed.

    pip install pytest httpx gcp-storage-emulator && pytest
"""
import csv
import datetime as dt
import decimal
import gzip
import io
import json
import os
import re

import numpy as np
import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as pq
import pytest

os.environ.update(STORAGE_EMULATOR_HOST="http://localhost:9023", ALLOWED_PATHS="gs://data", GOOGLE_CLOUD_PROJECT="t")

from fastapi.testclient import TestClient  # noqa: E402
from gcp_storage_emulator.server import create_server  # noqa: E402
from google.auth.credentials import AnonymousCredentials  # noqa: E402
from google.cloud import storage  # noqa: E402

from app import config, reader  # noqa: E402
from app.main import app  # noqa: E402

N = 3000


def table(n=N, start=0):
    r = np.random.default_rng(start)
    return pa.table({
        "customer_id": pa.array(range(start + 10_000, start + 10_000 + n)),
        "ref": [f"CUST-{start + i:06d}" for i in range(n)],
        "full_name": [f"Realname{i} Person{i}" for i in range(n)],
        "email": [f"real{i}@corp.io" for i in range(n)],
        "status": pa.array(r.choice(["active", "closed"], n, p=[.9, .1])),
        "balance": pa.array([decimal.Decimal(int(x)) / 100 for x in r.integers(0, 10**6, n)], pa.decimal128(10, 2)),
        "score": pa.array([None if i % 4 == 0 else float(i % 700) / 10 for i in range(n)]),
        "opened": pa.array([dt.date(2024, 1, 1) + dt.timedelta(days=i % 300) for i in range(n)]),
        "seen_at": pa.array([dt.datetime(2025, 1, 1) + dt.timedelta(minutes=i) for i in range(n)], pa.timestamp("us", "UTC")),
        "device": pa.array([{"ip": "81.2.69.%d" % (i % 250), "os": ["ios", "android"][i % 2]} for i in range(n)]),
        "tags": pa.array([["a", "b"][: i % 3] for i in range(n)], pa.list_(pa.string())),
        "never": pa.nulls(n, pa.string()),
    })


@pytest.fixture(scope="session")
def client():
    server = create_server("localhost", 9023, in_memory=True, default_bucket="data")
    server.start()
    gcs = storage.Client(credentials=AnonymousCredentials(), project="t")
    reader.storage_client.cache_clear()
    reader.storage_client = lambda: gcs
    gcs.create_bucket("data-private")
    put = lambda k, b, bucket="data": gcs.bucket(bucket).blob(k).upload_from_string(b)
    for d in (1, 2):
        out = io.BytesIO()
        pq.write_table(table(start=d * 100_000), out, row_group_size=1000)
        put(f"events/dt=2026-01-0{d}/part-0.parquet", out.getvalue())
    put("events/_SUCCESS", b"")
    out = io.BytesIO()
    orc.write_table(table().drop_columns(["device", "tags", "never"]), out)
    put("one.orc", out.getvalue())
    import fastavro
    out = io.BytesIO()
    fastavro.writer(out, {"type": "record", "name": "r", "fields": [{"name": "id", "type": "long"}, {"name": "city", "type": ["null", "string"]}]},
                    [{"id": i, "city": "Pune"} for i in range(500)])
    put("one.avro", out.getvalue())
    text = "id,zip,amount,ok,day,note\n" + "".join(f'{i},0{i % 9000 + 1000},{i / 4},{"true" if i % 2 else "false"},2025-03-{i % 28 + 1:02},"a, ""b"" {i}"\n' for i in range(N))
    put("people.csv", text.encode())
    put("people.csv.gz", gzip.compress(text.encode()))
    put("raw/part-00000", "".join(f"{i}|x{i}\n" for i in range(400)).encode())
    big = "id,v\n" + "".join(f"{i},{'z' * 40}{i}\n" for i in range(1_200_000))
    put("big.csv", big.encode())
    put("log.jsonl", "".join(json.dumps({"id": i, "mixed": i if i % 2 else "s", "at": f"2025-05-0{i % 9 + 1}T10:00:00Z", **({"late": 1} if i > 5 else {})}) + "\n" for i in range(300)).encode())
    put("arr.json", json.dumps([{"a": 1, "b": {"c": "x"}}] * 30, indent=1).encode())
    put("junk.bin", b"\x00\x01\x02" * 100)
    put("x.csv", b"a,b\n1,2\n", "data-private")
    yield TestClient(app)
    server.stop()


def sample(client, path, rows=200, fmt="parquet", **kw):
    r = client.post("/api/sample", json={"path": path, "rows": rows, "format": fmt, **kw})
    assert r.status_code == 200, r.text
    return r


def read(r):
    return pq.read_table(io.BytesIO(r.content))


def col(name, **kw):
    return {"name": name, "source": name, **kw}


def test_schema(client):
    j = client.post("/api/schema", json={"path": "gs://data/events"}).json()
    assert j["files"] == 2 and j["format"] == "parquet"
    names = [c["name"] for c in j["columns"]]
    assert names[-1] == "dt" and "balance" in names
    assert next(c for c in j["columns"] if c["name"] == "email")["sensitive"]


def test_generated_looks_like_source_but_is_not(client):
    src, t = table(), read(sample(client, "gs://data/events/", 2500))
    assert t.num_rows == 2500
    assert [t.schema.field(n).type for n in src.column_names] == [f.type for f in src.schema]
    both = pa.concat_tables([table(start=100_000), table(start=200_000)])
    for c in ("full_name", "email"):
        assert not set(t[c].to_pylist()) & set(both[c].to_pylist())
    assert not {d["ip"] for d in t["device"].to_pylist()} & {d["ip"] for d in both["device"].to_pylist()}
    assert len(set(t["customer_id"].to_pylist())) == 2500
    assert all(re.fullmatch(r"CUST-\d{6}", v) for v in t["ref"].to_pylist())
    s = t["status"].to_pylist()
    assert set(s) == {"active", "closed"} and 0.85 < s.count("active") / len(s) < 0.95
    assert 0.2 < t["score"].null_count / 2500 < 0.3
    assert min(t["opened"].to_pylist()) >= dt.date(2024, 1, 1)
    assert max(len(x) for x in t["tags"].to_pylist()) == 2
    assert t["never"].null_count == 2500


def test_seed_repeats(client):
    a, b = (sample(client, "gs://data/events/", 50, "csv", seed=7).content for _ in range(2))
    assert a == b
    assert a != sample(client, "gs://data/events/", 50, "csv", seed=8).content


def test_custom_schema(client):
    t = read(sample(client, "gs://data/events/", 100, columns=[
        {"name": "id", "source": "customer_id", "type": "string", "rule": "hash"},
        col("score", type="int64"), col("status", values="new, old"),
        {"name": "age", "type": "int64", "values": "18..65"},
        {"name": "joined", "type": "date", "values": "2026-01-01..2026-01-31"},
        {"name": "email", "type": "string"}, col("tags", rule="null"), col("device", type="string")]))
    assert t.column_names == ["id", "score", "status", "age", "joined", "email", "tags", "device"]
    assert re.fullmatch("[0-9a-f]{24}", t["id"][0].as_py())
    assert t.schema.field("score").type == pa.int64()
    assert set(t["status"].to_pylist()) == {"new", "old"}
    assert 18 <= min(t["age"].to_pylist()) and max(t["age"].to_pylist()) <= 65
    assert t["tags"].null_count == 100
    assert "ip" in json.loads(t["device"][0].as_py())


def test_keep_real_is_gated_and_keeps_rows_together(client, monkeypatch):
    body = {"path": "gs://data/events/", "rows": 100, "format": "parquet",
            "columns": [col("customer_id", rule="keep"), col("ref", rule="keep")]}
    assert client.post("/api/sample", json=body).status_code == 400
    monkeypatch.setattr(config, "ALLOW_REAL_VALUES", True)
    t = read(client.post("/api/sample", json=body))
    assert all(r["ref"] == f"CUST-{r['customer_id'] - 10_000:06d}" for r in t.to_pylist())
    body["rows"] = 50_000
    r = client.post("/api/sample", json=body)
    assert r.headers["x-rows"] == "6000" and "Only" in r.headers["x-notes"]


@pytest.mark.parametrize("path", ["people.csv", "people.csv.gz"])
def test_csv(client, path):
    types = {c["name"]: c["type"] for c in client.post("/api/schema", json={"path": f"gs://data/{path}"}).json()["columns"]}
    assert types == {"id": "int64", "zip": "string", "amount": "double", "ok": "bool", "day": "date32[day]", "note": "string"}
    rows = list(csv.DictReader(io.StringIO(sample(client, f"gs://data/{path}", 120, "csv").text)))
    assert len(rows) == 120 and all(len(r["zip"]) == 5 for r in rows)


def test_large_csv_reads_part_of_the_file(client):
    assert read(sample(client, "gs://data/big.csv", 100)).num_rows == 100


@pytest.mark.parametrize("path,cols", [("one.orc", 9), ("one.avro", 2), ("raw/", 2), ("log.jsonl", 4),
                                       ("arr.json", 2), ("ev*/dt=*/*.parquet", 13)])
@pytest.mark.parametrize("fmt", ["csv", "jsonl", "parquet"])
def test_formats(client, path, cols, fmt):
    r = sample(client, f"gs://data/{path}", 40, fmt)
    assert r.headers["x-rows"] == "40"
    if path != "raw/" and fmt == "jsonl":
        assert len(json.loads(r.text.splitlines()[0])) == cols


@pytest.mark.parametrize("path", ["gs://data-private/x.csv", "gs://data-private", "gs://dat*/x.csv", "p-roject.d.t", "/etc/passwd",
                                  "gs://data/nope", "gs://data/junk.bin", ""])
def test_refused(client, path):
    r = client.post("/api/schema", json={"path": path})
    assert r.status_code == 400 and r.json()["error"]


def test_allow_rules():
    ok = lambda k, p, rule: reader.is_allowed(k, p, [rule])
    assert ok("gcs", "b/x/y", "gs://b/x") and not ok("gcs", "b/xy", "gs://b/x")
    assert ok("bq", "proj-a.d.t", "bq://proj-a.d") and not ok("bq", "proj-a.d2.t", "bq://proj-a.d")


def test_row_limit(client):
    assert client.post("/api/sample", json={"path": "gs://data/events", "rows": 10**7}).status_code == 400


def test_bigquery(client, monkeypatch):
    """A stand-in for the BigQuery client, so this checks our side only."""
    full = table()

    class Fake:
        def get_table(self, p):
            return type("T", (), {"table_type": "VIEW" if p.endswith("v") else "TABLE", "num_rows": N})

        def list_rows(self, t, max_results, start_index):
            return type("R", (), {"to_arrow": lambda s, **k: full.slice(start_index, max_results)})()
    monkeypatch.setattr(config, "ALLOWED_PATHS", ["bq://my-proj.ds"])
    monkeypatch.setattr(reader, "bq_client", Fake)
    assert read(sample(client, "my-proj.ds.t", 70)).num_rows == 70
    assert client.post("/api/schema", json={"path": "my-proj:ds.t"}).json()["rows"] == N
    assert "view" in client.post("/api/schema", json={"path": "my-proj.ds.v"}).json()["error"]


def test_preview_shows_plain_values(client):
    j = client.post("/api/preview", json={"path": "gs://data/events", "rows": 500}).json()
    row = dict(zip(j["columns"], j["rows"][0]))
    assert len(j["rows"]) == 20
    assert re.fullmatch(r"[\d.]+", row["balance"]) and re.fullmatch(r"[\d-]{10}", row["opened"])
