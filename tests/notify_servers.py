"""Local servers for notification transport tests.

Every server binds ``127.0.0.1`` on an ephemeral port, serves from daemon
threads, records what it receives, and times idle connections out after five
seconds. Nothing here reaches another host.
"""

from __future__ import annotations

import socket
import ssl
import sys
import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import TracebackType
from typing import Any

SERVER_TIMEOUT_SECONDS = 5

# Test-only certificates; see tests/fixtures/notify-tls/README.md. The server
# certificate names only IP:127.0.0.1, so "localhost" is the wrong-name case.
TLS_FIXTURE_DIR = Path(__file__).parent / "fixtures" / "notify-tls"
TLS_CA_FILE = TLS_FIXTURE_DIR / "ca.pem"
TLS_CERT_FILE = TLS_FIXTURE_DIR / "server.pem"
TLS_KEY_FILE = TLS_FIXTURE_DIR / "server.key"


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


class _RecorderServer(ThreadingHTTPServer):
    """Threading server that stays quiet when a client abandons a connection.

    A client that refuses the certificate resets or closes the connection
    during or right after the handshake. That is the expected outcome of the
    refusal tests, so it is not printed; anything else still is.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.handler_threads: list[threading.Thread] = []

    def process_request(self, request: Any, client_address: Any) -> None:
        # Daemon threads that stop() can still wait for, so a test reads what the
        # server received only after every connection has been handled.
        thread = threading.Thread(
            target=self.process_request_thread,
            args=(request, client_address),
            name="http-recorder-connection",
            daemon=True,
        )
        self.handler_threads.append(thread)
        thread.start()

    def handle_error(self, request: Any, client_address: Any) -> None:
        error = sys.exc_info()[1]
        if isinstance(error, (ssl.SSLError, ConnectionError, TimeoutError)):
            return
        super().handle_error(request, client_address)


class HttpRecorder:
    """HTTP server that records every request and answers from a table.

    ``responses`` maps a request path (without query) to its answer; any other
    path gets ``default``. With ``tls=True`` the server speaks TLS with the test
    certificate and ``url`` builds ``https`` URLs. Use as a context manager so
    the thread stops.

    ``request_lines`` holds every request line the server read, including those
    whose body never arrived, and ``connections`` counts every connection, so a
    test can prove nothing was sent and how many attempts were made. Read them
    after ``stop`` (the end of the ``with`` block): it waits for every connection
    to finish.
    """

    def __init__(
        self,
        responses: dict[str, CannedResponse] | None = None,
        *,
        default: CannedResponse | None = None,
        tls: bool = False,
    ) -> None:
        self._responses = dict(responses or {})
        self._default = default if default is not None else CannedResponse()
        self._lock = threading.Lock()
        self._requests: list[RecordedRequest] = []
        self._request_lines: list[str] = []
        self._connections = 0
        self._scheme = "https" if tls else "http"
        tls_context: ssl.SSLContext | None = None
        if tls:
            tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls_context.load_cert_chain(TLS_CERT_FILE, TLS_KEY_FILE)
        recorder = self

        class Handler(BaseHTTPRequestHandler):
            timeout = SERVER_TIMEOUT_SECONDS

            def setup(self) -> None:
                recorder._count_connection()
                if tls_context is not None:
                    # The handshake runs in this connection's thread, so a
                    # refused certificate cannot stall the accept loop.
                    connection: socket.socket = self.request
                    connection.settimeout(SERVER_TIMEOUT_SECONDS)
                    self.request = tls_context.wrap_socket(
                        connection, server_side=True,
                    )
                super().setup()

            def parse_request(self) -> bool:
                recorder._record_line(str(self.raw_requestline, "iso-8859-1").strip())
                return super().parse_request()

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

        self._server = _RecorderServer(("127.0.0.1", 0), Handler)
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

    def url(self, path: str = "/", *, host: str = "127.0.0.1") -> str:
        return f"{self._scheme}://{host}:{self.port}{path}"

    @property
    def requests(self) -> list[RecordedRequest]:
        with self._lock:
            return list(self._requests)

    @property
    def connections(self) -> int:
        """How many connections the server accepted, handshake failures included."""
        with self._lock:
            return self._connections

    @property
    def request_lines(self) -> list[str]:
        with self._lock:
            return list(self._request_lines)

    def start(self) -> HttpRecorder:
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=SERVER_TIMEOUT_SECONDS)
        for handler in self._server.handler_threads:
            handler.join(timeout=SERVER_TIMEOUT_SECONDS)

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

    def _count_connection(self) -> None:
        with self._lock:
            self._connections += 1

    def _record_line(self, line: str) -> None:
        with self._lock:
            self._request_lines.append(line)

    def _answer_for(self, path: str) -> CannedResponse:
        return self._responses.get(path.split("?", 1)[0], self._default)
