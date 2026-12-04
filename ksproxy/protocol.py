"""Small asyncio HTTP/1.1 toolkit: requests, responses, keep-alive server,
one-shot calls and a reusable upstream connection pool.

Only Content-Length bodies are supported.  That is sufficient here and keeps
the migration semantics (identity, claim, replay) independent of framing.
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field
from http import HTTPStatus
from urllib.parse import parse_qs, urlsplit


class HttpError(Exception):
    status = 400

    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.message = message
        self.status = status


@dataclass
class Request:
    method: str
    path: str                 # path only, without query
    query: dict[str, list[str]]
    headers: dict[str, str]   # lower-cased keys
    body: bytes
    version: str = "HTTP/1.1"

    def header(self, name: str, default: str | None = None) -> str | None:
        return self.headers.get(name.lower(), default)

    def q(self, name: str, default: str | None = None) -> str | None:
        vals = self.query.get(name)
        return vals[0] if vals else default

    def json(self) -> dict:
        if not self.body:
            return {}
        try:
            return json.loads(self.body)
        except json.JSONDecodeError as exc:
            raise HttpError(f"invalid json: {exc}") from exc

    @property
    def wants_close(self) -> bool:
        conn = (self.header("connection") or "").lower()
        return self.version == "HTTP/1.0" or "close" in conn


@dataclass
class Response:
    status: int = 200
    headers: dict[str, str] = field(default_factory=dict)
    body: bytes = b""

    def with_(self, **kwargs) -> "Response":
        h = dict(self.headers)
        h.update({k.replace("_", "-").lower(): str(v) for k, v in kwargs.items()})
        return Response(self.status, h, self.body)

    def text(self) -> str:
        return self.body.decode("utf-8", "replace")

    def to_bytes(self, close: bool = False) -> bytes:
        status = self.status
        try:
            reason = HTTPStatus(status).phrase
        except ValueError:
            reason = "Unknown"
        lines = [f"HTTP/1.1 {status} {reason}"]
        headers = {k.lower(): str(v) for k, v in self.headers.items()}
        headers.setdefault("content-length", str(len(self.body)))
        if close:
            headers["connection"] = "close"
        else:
            headers.setdefault("connection", "keep-alive")
        for k, v in headers.items():
            lines.append(f"{k}: {v}")
        return ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1") + self.body


def json_response(obj: dict, status: int = 200) -> Response:
    return Response(status, {"content-type": "application/json"},
                    json.dumps(obj, sort_keys=True, separators=(",", ":")).encode())


def error_response(status: int, code: str, message: str = "", **extra) -> Response:
    return json_response({"error": code, "message": message, **extra}, status)


def _parse_request_line(line: bytes) -> tuple[str, str, dict, str]:
    text = line.decode("latin-1").rstrip("\r\n")
    parts = text.split(" ")
    if len(parts) != 3:
        raise HttpError(f"bad request line: {text!r}")
    method, target, version = parts
    split = urlsplit(target)
    return method.upper(), split.path, parse_qs(split.query, keep_blank_values=True), version


async def read_request(reader: asyncio.StreamReader, max_body: int = 1 << 20) -> Request | None:
    try:
        line = await reader.readuntil(b"\r\n")
    except (asyncio.IncompleteReadError, ConnectionError):
        return None
    if line in (b"\r\n", b"\n"):
        return None
    method, path, query, version = _parse_request_line(line)
    headers: dict[str, str] = {}
    while True:
        raw = await reader.readuntil(b"\r\n")
        if raw in (b"\r\n", b"\n"):
            break
        k, sep, v = raw.decode("latin-1").partition(":")
        if not sep:
            raise HttpError("malformed header")
        headers[k.strip().lower()] = v.strip()
    if "transfer-encoding" in headers:
        raise HttpError("chunked bodies are not supported", 411)
    length = int(headers.get("content-length", "0") or 0)
    if length > max_body:
        raise HttpError(f"body exceeds {max_body} bytes", 413)
    body = await reader.readexactly(length) if length else b""
    return Request(method, path, query, headers, body, version)


async def read_response(reader: asyncio.StreamReader, max_body: int = 1 << 20) -> Response:
    line = await reader.readuntil(b"\r\n")
    parts = line.decode("latin-1").rstrip("\r\n").split(" ", 2)
    if len(parts) < 2:
        raise HttpError("bad status line")
    status = int(parts[1])
    headers: dict[str, str] = {}
    while True:
        raw = await reader.readuntil(b"\r\n")
        if raw in (b"\r\n", b"\n"):
            break
        k, sep, v = raw.decode("latin-1").partition(":")
        if not sep:
            raise HttpError("malformed response header")
        headers[k.strip().lower()] = v.strip()
    length = int(headers.get("content-length", "0") or 0)
    if length > max_body:
        raise HttpError("response body too large")
    body = await reader.readexactly(length) if length else b""
    return Response(status, headers, body)


class Conn:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, key):
        self.reader = reader
        self.writer = writer
        self.key = key
        self.last_used = time.monotonic()
        self.requests = 0
        self.closed = False
        self.server_closed = False

    async def request(self, method: str, path: str, headers: dict[str, str] | None,
                      body: bytes, timeout: float) -> Response:
        head = [f"{method} {path} HTTP/1.1"]
        hdrs = {k.lower(): v for k, v in (headers or {}).items()}
        hdrs.pop("host", None)
        hdrs.pop("connection", None)
        hdrs.pop("content-length", None)
        for k, v in hdrs.items():
            head.append(f"{k}: {v}")
        head.append("host: origin")
        head.append(f"content-length: {len(body)}")
        head.append("connection: keep-alive")
        self.writer.write(("\r\n".join(head) + "\r\n\r\n").encode("latin-1") + body)
        await self.writer.drain()
        self.requests += 1
        self.last_used = time.monotonic()
        resp = await asyncio.wait_for(read_response(self.reader), timeout)
        if (resp.headers.get("connection") or "").lower() == "close":
            # The server will close; do not reuse this socket for another
            # request. Marking it here turns a transparent retry into a
            # reconnect instead of a desynced read on a half-closed socket.
            self.server_closed = True
            self.closed = True
            try:
                self.writer.close()
            except Exception:
                pass
        return resp

    def close(self):
        if not self.closed:
            self.closed = True
            self.writer.close()


class Pool:
    """Keep-alive pool for one origin. Tracks dials and reuse for cost metrics."""

    def __init__(self, host: str, port: int, max_idle: int = 4,
                 idle_timeout: float = 15.0, call_timeout: float = 5.0):
        self.host = host
        self.port = port
        self.max_idle = max_idle
        self.idle_timeout = idle_timeout
        self.call_timeout = call_timeout
        self._idle: list[Conn] = []
        self._all: set[Conn] = set()
        self._lock = asyncio.Lock()
        self.opened = 0
        self.reused = 0
        self.failures = 0

    async def _take(self) -> Conn:
        now = time.monotonic()
        async with self._lock:
            while self._idle:
                conn = self._idle.pop()
                if conn.closed or now - conn.last_used > self.idle_timeout:
                    conn.close()
                    self._all.discard(conn)
                    continue
                self.reused += 1
                return conn
        reader, writer = await asyncio.open_connection(self.host, self.port)
        conn = Conn(reader, writer, (self.host, self.port))
        async with self._lock:
            self.opened += 1
            self._all.add(conn)
        return conn

    async def _put(self, conn: Conn, broken: bool):
        async with self._lock:
            if broken or conn.closed or len(self._idle) >= self.max_idle:
                conn.close()
                self._all.discard(conn)
            else:
                self._idle.append(conn)

    async def request(self, method: str, path: str,
                      headers: dict[str, str] | None = None, body: bytes = b"",
                      timeout: float | None = None) -> Response:
        conn = await self._take()
        try:
            resp = await conn.request(method, path, headers, body,
                                      timeout or self.call_timeout)
        except (asyncio.TimeoutError, ConnectionError, asyncio.IncompleteReadError,
                HttpError, OSError) as exc:
            self.failures += 1
            await self._put(conn, broken=True)
            if isinstance(exc, asyncio.TimeoutError):
                raise TimeoutError(f"{method} {path} timed out after {timeout or self.call_timeout}s") from exc
            raise OriginUnavailable(str(exc)) from exc
        close = (resp.headers.get("connection") or "").lower() == "close"
        await self._put(conn, broken=close)
        return resp

    async def close(self):
        async with self._lock:
            for conn in self._all:
                conn.close()
            self._all.clear()
            self._idle.clear()

    def stats(self) -> dict:
        return {"opened": self.opened, "reused": self.reused,
                "failures": self.failures, "idle": len(self._idle)}


class OriginUnavailable(Exception):
    pass


class TimeoutError(Exception):
    pass


async def one_shot(host: str, port: int, method: str, path: str,
                   headers: dict[str, str] | None = None, body: bytes = b"",
                   timeout: float = 3.0) -> Response:
    reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout)
    conn = Conn(reader, writer, (host, port))
    try:
        return await conn.request(method, path, headers, body, timeout)
    finally:
        conn.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def call_json(host: str, port: int, method: str, path: str,
                    obj: dict | None = None, timeout: float = 3.0) -> tuple[int, dict]:
    body = json.dumps(obj).encode() if obj is not None else b""
    resp = await one_shot(host, port, method, path,
                          {"content-type": "application/json"}, body, timeout)
    try:
        payload = json.loads(resp.body or b"{}")
    except json.JSONDecodeError:
        payload = {"raw": resp.body.decode("utf-8", "replace")}
    return resp.status, payload


Handler = "Callable[[Request, ConnectionContext], Awaitable[tuple[Response, bool]]]"


class ConnectionContext:
    """Per-client-connection state visible to the route handler."""

    def __init__(self, peer):
        self.peer = peer
        self.id = f"{peer[0]}:{peer[1]}"
        self.created = time.monotonic()
        self.requests = 0
        self.snapshot: dict | None = None        # conn strategy: epoch + owners
        self.stale = False
        self.close_after_response = False
        self.busy = False
        self.closed = False
        self.writers: set = set()
        self.forced_close = False


async def serve_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                       handler, *, idle_timeout: float = 30.0, max_body: int = 1 << 20,
                       on_open=None, on_close=None, conns: set | None = None):
    ctx = ConnectionContext(writer.get_extra_info("peername") or ("?", 0))
    ctx.writer = writer
    if conns is not None:
        conns.add(ctx)
    if on_open:
        on_open(ctx)
    try:
        while True:
            try:
                req = await asyncio.wait_for(read_request(reader, max_body), idle_timeout)
            except asyncio.TimeoutError:
                break
            except (HttpError, asyncio.IncompleteReadError, ConnectionError):
                break
            if req is None:
                break
            ctx.requests += 1
            ctx.busy = True
            close = req.wants_close
            try:
                resp, handler_close = await handler(req, ctx)
            except HttpError as exc:
                resp, handler_close = error_response(exc.status, "http-error", exc.message), False
            except Exception as exc:  # keep server alive; surface as 500
                resp, handler_close = error_response(500, "internal", repr(exc)), True
            close = close or handler_close or ctx.close_after_response
            ctx.busy = False
            try:
                writer.write(resp.to_bytes(close=close))
                await writer.drain()
            except (ConnectionError, BrokenPipeError):
                break
            if close:
                break
    finally:
        ctx.closed = True
        if conns is not None:
            conns.discard(ctx)
        if on_close:
            on_close(ctx)
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def serve_control(reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                        handler, *, max_body: int = 4 << 20):
    """Control handlers get Request -> Response (no keep-alive state)."""
    while True:
        try:
            req = await asyncio.wait_for(read_request(reader, max_body), 30.0)
        except (asyncio.TimeoutError, HttpError, asyncio.IncompleteReadError, ConnectionError):
            break
        if req is None:
            break
        try:
            resp = await handler(req)
        except HttpError as exc:
            resp = error_response(exc.status, "bad-request", exc.message)
        except Exception as exc:
            resp = error_response(500, "internal", repr(exc))
        close = req.wants_close
        writer.write(resp.to_bytes(close=close))
        await writer.drain()
        if close:
            break
    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass


async def start_server(host: str, port: int, client_handler=None, control_handler=None,
                       **kw):
    """Start data and/or control listeners; returns (data_server, ctl_server)."""
    servers = []
    if client_handler:
        async def _data(r, w):
            await serve_client(r, w, client_handler, **kw)
        servers.append(await asyncio.start_server(_data, host, port))
    if control_handler:
        async def _ctl(r, w):
            await serve_control(r, w, control_handler)
        servers.append(await asyncio.start_server(_ctl, host, port + (2 if client_handler else 0)))
    return servers
