import json
import logging
import random
import re
from pathlib import Path
from typing import Literal
from urllib.parse import quote

import numpy as np
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from google.api_core import exceptions as gexc
from google.auth import exceptions as aexc
from pydantic import BaseModel, Field

from . import config, pipeline, reader, synth
from .reader import SampleError

log = logging.getLogger("sample-data")
app = FastAPI(title="GCP sample data")
STATIC = Path(__file__).parent / "static"


class Source(BaseModel):
    path: str = Field(max_length=2000)
    how: Literal["random", "first"] = "random"
    header: Literal["auto", "yes", "no"] = "auto"
    delimiter: Literal["auto", ",", "\t", "|", ";"] = "auto"


class Column(BaseModel):
    name: str = Field(min_length=1, max_length=300)
    source: str | None = None
    type: Literal["original", "string", "int64", "float64", "boolean", "date", "timestamp"] = "original"
    rule: Literal["generate", "keep", "hash", "null"] = "generate"
    values: str = Field(default="", max_length=5000)


class SampleRequest(Source):
    rows: int = Field(default=1000, ge=1)
    # Leave out to generate every source column with its original type.
    columns: list[Column] | None = Field(default=None, max_length=2000)
    format: Literal["csv", "jsonl", "parquet"] = "csv"
    seed: int | None = Field(default=None, ge=0, lt=2 ** 63)


@app.exception_handler(SampleError)
def on_sample_error(_: Request, e: SampleError):
    return JSONResponse({"error": str(e)}, 400)


@app.exception_handler(Exception)
def on_error(_: Request, e: Exception):
    if isinstance(e, (gexc.Forbidden, gexc.Unauthorized)):
        return JSONResponse({"error": "The app's service account doesn't have read access to that path. Grant it "
                                      "Storage Object Viewer on the bucket, or BigQuery Data Viewer on the dataset."}, 403)
    if isinstance(e, gexc.NotFound):
        return JSONResponse({"error": "That bucket or table doesn't exist, or the app can't see it."}, 404)
    if isinstance(e, aexc.GoogleAuthError):
        return JSONResponse({"error": "The app has no Google credentials. On your own machine, run: "
                                      "gcloud auth application-default login"}, 500)
    log.exception("request failed", exc_info=e)
    return JSONResponse({"error": "That path couldn't be read. The app's logs have the details."}, 500)


# FastAPI re-raises errors caught by a bare Exception handler, so register the known ones too.
for _cls in (gexc.GoogleAPICallError, aexc.GoogleAuthError):
    app.add_exception_handler(_cls, on_error)


@app.get("/")
def home():
    return FileResponse(STATIC / "index.html")


@app.get("/api/config")
def settings():
    return {"max_rows": config.MAX_ROWS, "real_values": config.ALLOW_REAL_VALUES,
            "paths": config.ALLOWED_PATHS}


def _options(req: Source) -> reader.Options:
    return reader.Options(req.how, req.header, req.delimiter)


@app.post("/api/schema")
def schema(req: Source):
    src = reader.locate(req.path)
    t = reader.read(src, 1000, _options(req), np.random.default_rng())
    return {
        "format": src.format, "files": len(src.files), "bytes": sum(b.size for b in src.files),
        "rows": src.rows, "notes": src.notes,
        "columns": [{"name": f.name, "type": str(f.type), "sensitive": synth.is_sensitive(f.name),
                     "empty": round(t.column(i).null_count / t.num_rows, 3)}
                    for i, f in enumerate(t.schema)],
    }


def _sample(req: SampleRequest, n: int):
    if req.rows > config.MAX_ROWS:
        raise SampleError(f"The most rows you can ask for is {config.MAX_ROWS:,}.")
    cols = [c.model_dump() for c in req.columns] if req.columns is not None else None
    if cols is not None:
        if not cols:
            raise SampleError("Include at least one column.")
        names = [c["name"] for c in cols]
        if dupes := {x for x in names if names.count(x) > 1}:
            raise SampleError(f"Two columns are both called {sorted(dupes)[0]}. Rename one.")
        if not config.ALLOW_REAL_VALUES and any(c["rule"] == "keep" for c in cols):
            raise SampleError("Keeping real values is turned off in this app. Choose Generate or Hash.")
    seed = req.seed if req.seed is not None else random.getrandbits(48)
    src = reader.locate(req.path)
    real = any(c["rule"] in ("keep", "hash") for c in cols or [])
    want = max(n, config.PROFILE_ROWS) if real else config.PROFILE_ROWS
    pool = reader.read(src, want, _options(req), np.random.default_rng(seed))
    if cols is None:
        cols = [{"name": c, "source": c, "type": "original", "rule": "generate", "values": ""}
                for c in pool.column_names]
    table, notes = pipeline.build(pool, cols, n, seed)
    return src, table, src.notes + notes


@app.post("/api/preview")
def preview(req: SampleRequest):
    _, t, notes = _sample(req, min(req.rows, 20))
    return {"columns": t.column_names, "rows": [[pipeline.to_text(v) for v in r.values()] for r in t.to_pylist()],
            "notes": notes}


@app.post("/api/sample")
def sample(req: SampleRequest):
    src, t, notes = _sample(req, req.rows)
    data = pipeline.write(t, req.format)
    stem = re.sub(r"\W+", "_", src.path.rstrip("/").split("/")[-1].split(".")[-1 if src.kind == "bq" else 0]).strip("_")
    media = {"csv": "text/csv", "jsonl": "application/x-ndjson", "parquet": "application/octet-stream"}[req.format]
    # Sent in pieces because Cloud Run caps responses that aren't streamed at 32 MB.
    chunks = (data[i:i + 1024 * 1024] for i in range(0, len(data), 1024 * 1024))
    return StreamingResponse(chunks, media_type=media, headers={
        "Content-Disposition": f'attachment; filename="{stem or "sample"}_sample.{req.format}"',
        "X-Rows": str(t.num_rows), "X-Notes": quote(json.dumps(notes))})
