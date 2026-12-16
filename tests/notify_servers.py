"""Local servers for notification transport tests.

Every server binds ``127.0.0.1`` on an ephemeral port, serves from daemon
threads, records what it receives, and times idle connections out after five
seconds. Nothing here reaches another host.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import TracebackType

SERVER_TIMEOUT_SECONDS = 5


@dataclass(frozen=True)
class RecordedRequest:
    """One request exactly as the server received it."""

    method: str
    path: str
    headers: tuple[tuple[str, str], ...]
    body: bytes

    @property
    def header_names(self) -> list[str]:
        return [name for name, _ in self.headers]

    def header_values(self, name: str) -> list[str]:
        """Return every value sent under ``name``, compared without case."""
        wanted = name.lower()
        return [value for key, value in self.headers if key.lower() == wanted]


@dataclass(frozen=True)
class CannedResponse:
    """What the server answers for a path."""

    status: int = 200
    headers: tuple[tuple[str, str], ...] = ()
    body: bytes = b""


class HttpRecorder:
    """HTTP server that records every request and answers from a table.

    ``responses`` maps a request path (without query) to its answer; any other
    path gets ``default``. Use as a context manager so the thread stops.
    """

    def __init__(
        self,
        responses: dict[str, CannedResponse] | None = None,
        *,
        default: CannedResponse | None = None,
    ) -> None:
        self._responses = dict(responses or {})
        self._default = default if default is not None else CannedResponse()
        self._lock = threading.Lock()
        self._requests: list[RecordedRequest] = []
        recorder = self

        class Handler(BaseHTTPRequestHandler):
            timeout = SERVER_TIMEOUT_SECONDS

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                recorder._record(RecordedRequest(
                    method=self.command,
                    path=self.path,
                    headers=tuple(self.headers.items()),
                    body=body,
                ))
                answer = recorder._answer_for(self.path)
                self.send_response(answer.status)
                for name, value in answer.headers:
                    self.send_header(name, value)
                bodyless = answer.status in {204, 304} or answer.status < 200
                if not bodyless:
                    self.send_header("Content-Length", str(len(answer.body)))
                self.end_headers()
                if not bodyless:
                    self.wfile.write(answer.body)

            do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = _handle

            def log_message(self, format: str, *args: object) -> None:
                return

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.02},
            name="http-recorder",
            daemon=True,
        )

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    def url(self, path: str = "/") -> str:
        return f"http://127.0.0.1:{self.port}{path}"

    @property
    def requests(self) -> list[RecordedRequest]:
        with self._lock:
            return list(self._requests)

    def start(self) -> HttpRecorder:
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=SERVER_TIMEOUT_SECONDS)

    def __enter__(self) -> HttpRecorder:
        return self.start()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.stop()

    def _record(self, request: RecordedRequest) -> None:
        with self._lock:
            self._requests.append(request)

    def _answer_for(self, path: str) -> CannedResponse:
        return self._responses.get(path.split("?", 1)[0], self._default)
