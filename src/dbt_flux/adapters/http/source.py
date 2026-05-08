"""HTTP source adapter — fetches JSON / JSONL from an HTTP(S) endpoint.

Configuration (``profiles.yml``)::

    users_api:
      type: http
      options:
        url: https://api.example.com/v1/users
        method: GET                # default GET
        format: json               # 'json' (array), 'jsonl', or 'auto' (default)
        record_path: data.items    # optional dotted key into nested array
        headers:
          Authorization: Bearer ${API_TOKEN}
          Accept: application/json
        params:                    # optional query parameters
          limit: 1000
        timeout: 30                # seconds, default 30
        verify_ssl: true           # default true

Per-call overrides may be supplied via ``ReadOptions.extra``.
"""
from __future__ import annotations

import json as _json
import os
import ssl
from typing import Any
from urllib import request as urlrequest
from urllib.parse import urlencode

import pyarrow as pa

from dbt_flux.core.base import ReadOptions, SourceAdapter


_ENV_PATTERN_PREFIX = "${"
_ENV_PATTERN_SUFFIX = "}"


def _expand_env(value: Any) -> Any:
    """Expand ``${VAR}`` placeholders in strings against ``os.environ``."""
    if not isinstance(value, str):
        return value
    out = value
    while _ENV_PATTERN_PREFIX in out and _ENV_PATTERN_SUFFIX in out:
        start = out.index(_ENV_PATTERN_PREFIX)
        end = out.index(_ENV_PATTERN_SUFFIX, start)
        var = out[start + 2 : end]
        out = out[:start] + os.environ.get(var, "") + out[end + 1 :]
    return out


def _drill(obj: Any, path: str) -> Any:
    cur = obj
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            raise ValueError(f"record_path '{path}' not found in HTTP response")
        cur = cur[part]
    return cur


def _flatten_record(record: dict[str, Any]) -> dict[str, Any]:
    """Serialize nested dict/list values to JSON strings.

    Keeps top-level shape table-friendly: nested objects become single
    NVARCHAR columns the user can extract via ``JSON_VALUE`` / ``OPENJSON``.
    """
    out: dict[str, Any] = {}
    for key, value in record.items():
        if isinstance(value, (dict, list)):
            out[key] = _json.dumps(value, ensure_ascii=False)
        else:
            out[key] = value
    return out


class HttpSource(SourceAdapter):
    type_name = "http"

    def read_arrow(self, options: ReadOptions) -> pa.RecordBatchReader:
        opts: dict[str, Any] = {**self.config.options, **options.extra}
        url = opts.get("url")
        if not url:
            raise ValueError(f"HTTP instance '{self.config.name}' needs 'url'")

        method = (opts.get("method") or "GET").upper()
        timeout = float(opts.get("timeout", 30))
        verify_ssl = bool(opts.get("verify_ssl", True))
        fmt = (opts.get("format") or "auto").lower()
        record_path = opts.get("record_path")

        params = opts.get("params") or {}
        if params:
            url = f"{url}{'&' if '?' in url else '?'}{urlencode(params)}"

        headers = {k: _expand_env(v) for k, v in (opts.get("headers") or {}).items()}
        headers.setdefault("Accept", "application/json")

        body_bytes: bytes | None = None
        if opts.get("body") is not None:
            body = opts["body"]
            if isinstance(body, (dict, list)):
                body_bytes = _json.dumps(body).encode("utf-8")
                headers.setdefault("Content-Type", "application/json")
            else:
                body_bytes = str(body).encode("utf-8")

        req = urlrequest.Request(url, method=method, headers=headers, data=body_bytes)

        ctx: ssl.SSLContext | None = None
        if not verify_ssl:
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE

        with urlrequest.urlopen(req, timeout=timeout, context=ctx) as resp:
            payload = resp.read()
            content_type = resp.headers.get("Content-Type", "")

        text = payload.decode(opts.get("encoding", "utf-8"))

        if fmt == "auto":
            fmt = "jsonl" if "ndjson" in content_type or "x-ndjson" in content_type else "json"

        if fmt == "jsonl":
            records = [_json.loads(line) for line in text.splitlines() if line.strip()]
        else:
            doc = _json.loads(text)
            if record_path:
                doc = _drill(doc, record_path)
            if isinstance(doc, dict):
                # Single-record response → wrap.
                doc = [doc]
            if not isinstance(doc, list):
                raise ValueError(
                    "HTTP source expected a JSON array (or single object). "
                    "Use record_path to point at the array if it is nested."
                )
            records = doc

        if not records:
            return pa.RecordBatchReader.from_batches(pa.schema([]), iter([]))

        flatten_nested = bool(opts.get("flatten_nested", True))
        if flatten_nested:
            records = [_flatten_record(r) if isinstance(r, dict) else r for r in records]

        table = pa.Table.from_pylist(records)
        return table.to_reader(max_chunksize=options.batch_size)
