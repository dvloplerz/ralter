import asyncio
import os
import time
from collections import deque
from aiohttp import web
import aiohttp

# uvloop is a drop-in replacement for the default asyncio event loop, written
# in Cython/C. On Linux/macOS it typically makes I/O-heavy asyncio servers
# 10-20% faster (lower latency, higher throughput). On platforms where it is
# not installed we fall back silently to the pure-Python loop.
try:
    import uvloop

    _loop_factory = uvloop.new_event_loop
except ImportError:  # pragma: no cover - depends on platform / install
    _loop_factory = None


class RateLimiter:
    """Rolling-window rate limiter (one deque per process).

    Safe for concurrent asyncio handlers: ``wait_time`` and ``record`` are
    serialized with an ``asyncio.Lock`` so the deque can never be observed
    mid-mutation.
    """

    def __init__(self, rpm_limit: int) -> None:
        self.window: deque[float] = deque()
        self.rpm_limit = rpm_limit
        self._lock = asyncio.Lock()

    def _purge(self) -> None:
        cutoff = time.time() - 60
        while self.window and self.window[0] < cutoff:
            self.window.popleft()

    async def wait_time(self) -> float | None:
        async with self._lock:
            self._purge()
            if len(self.window) < self.rpm_limit:
                return None
            oldest = self.window[0]
            until = oldest + 60 + 0.05  # 50 ms buffer
            now = time.time()
            return until - now if until > now else None

    async def record(self) -> int:
        async with self._lock:
            self._purge()
            self.window.append(time.time())
            return len(self.window)


async def create_app() -> web.Application:
    app = web.Application()

    rpm_limit = int(os.getenv("RPM_LIMIT", "35"))
    limiter = RateLimiter(rpm_limit)
    upstream_base = os.getenv(
        "UPSTREAM_BASE_URL", "https://integrate.api.nvidia.com"
    )
    api_key = os.getenv("UPSTREAM_API_KEY")
    if not api_key:
        raise RuntimeError("UPSTREAM_API_KEY must be set")

    # One shared session for the whole process — connection pool, TLS resumption,
    # keep-alive. Created on app startup, closed on app cleanup.
    session: aiohttp.ClientSession

    async def _make_session(_app: web.Application) -> None:
        nonlocal session
        session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=300)
        )

    async def _close_session(_app: web.Application) -> None:
        await session.close()

    app.on_startup.append(_make_session)
    app.on_cleanup.append(_close_session)

    @web.middleware
    async def log_requests(request, handler):
        method = request.method
        path = request.path
        print(f"{method} {path} → incoming request")
        resp = await handler(request)
        print(f"{method} {path} ← {resp.status}")
        return resp

    app.middlewares.append(log_requests)

    SKIP_REQ = {
        "host",
        "authorization",
        "content-length",
        "transfer-encoding",
        "connection",
    }
    SKIP_RESP = {"transfer-encoding", "connection"}

    async def proxy(request: web.Request) -> web.StreamResponse:
        # 1) Throttle
        while True:
            wait = await limiter.wait_time()
            if wait is None:
                break
            print(f"RPM limit reached — sleeping {wait * 1000:.0f}ms")
            await asyncio.sleep(wait)

        # 2) Capture request metadata
        path = request.path
        qstring = request.query_string
        pq = f"{path}?{qstring}" if qstring else path
        if pq.startswith("/v1/messages"):
            pq = pq.replace("/v1/messages", "/v1/chat/completions", 1)
        method = request.method
        body = await request.read()

        # 3) Record + log
        count = await limiter.record()
        print(f"RPM={count} {pq} → forwarding")

        # 4) Build upstream request
        upstream_url = upstream_base + pq
        req_headers = {
            k: v for k, v in request.headers.items() if k.lower() not in SKIP_REQ
        }
        req_headers["authorization"] = f"Bearer {api_key}"

        # 5) Forward, stream response back
        try:
            resp = await session.request(
                method, upstream_url, headers=req_headers, data=body
            )
        except aiohttp.ClientError as e:
            return web.Response(text=f"upstream error: {e}", status=502)

        if resp.status == 429:
            print("Upstream 429 despite throttle")
        print(f"← {resp.status}")

        out_headers = {
            k: v
            for k, v in resp.headers.items()
            if k.lower() not in SKIP_RESP
        }

        # Build streaming response. aiohttp will read resp.content in chunks
        # and yield them to the client without buffering the whole body —
        # SSE / chunked responses pass through live.
        stream = web.StreamResponse(status=resp.status, headers=out_headers)
        # Only force chunked transfer if the upstream didn't already pin a
        # Content-Length — otherwise aiohttp refuses the switch.
        if resp.content_length is None and "content-length" not in {
            k.lower() for k in out_headers
        }:
            stream.enable_chunked_encoding()
        await stream.prepare(request)

        try:
            async for chunk in resp.content.iter_any():
                await stream.write(chunk)
        except (ConnectionResetError, asyncio.CancelledError):
            # Client disconnected mid-stream — that's fine.
            pass
        finally:
            resp.release()
            await stream.write_eof()

        return stream

    app.router.add_get("/health", lambda r: web.Response(text="OK"))
    app.router.add_get("/loop", _loop_info_handler)
    app.router.add_route("*", "/{tail:.*}", proxy)
    return app


def _parse_listen(addr: str) -> tuple[str, int]:
    if ":" in addr:
        host, port_str = addr.rsplit(":", 1)
        return host, int(port_str)
    return addr, 8080


async def _loop_info_handler(request: web.Request) -> web.Response:
    """Return the name of the running event loop implementation."""
    loop = asyncio.get_event_loop()
    return web.json_response({"loop": type(loop).__name__})


async def _serve() -> None:
    listen_addr = os.getenv("LISTEN_ADDR", "127.0.0.1:8080")
    host, port = _parse_listen(listen_addr)

    app = await create_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host=host, port=port)
    await site.start()
    print(f"======== Running on http://{host}:{port} ========")
    print("(Press CTRL+C to quit)")

    try:
        # Run forever until cancelled.
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    # ``asyncio.run`` accepts ``loop_factory`` since Python 3.10. This is the
    # canonical, non-deprecated way to install uvloop (or any alternative
    # loop) without calling the deprecated ``set_event_loop_policy``.
    asyncio.run(_serve(), loop_factory=_loop_factory)
