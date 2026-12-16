"""Local servers for notification transport tests.

Every server (HTTP or SMTP) binds ``127.0.0.1`` on an ephemeral port, serves
from daemon threads, records what it receives, and times idle connections out
after five seconds. Nothing here reaches another host.
"""

from __future__ import annotations

import base64
import socket
import socketserver
import ssl
import sys
import threading
from dataclasses import dataclass, field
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
    """What the server answers for a path.

    ``reason`` replaces the standard reason phrase of the status line. ``raw``
    is written to the socket as is, with no status line added, and the
    connection is closed: it is how a test sends a malformed status line.
    """

    status: int = 200
    headers: tuple[tuple[str, str], ...] = ()
    body: bytes = b""
    reason: str | None = None
    raw: bytes | None = None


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
                if answer.raw is not None:
                    self.wfile.write(answer.raw)
                    self.close_connection = True
                    return
                self.send_response(answer.status, answer.reason)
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


# ---------------------------------------------------------------------------
# SMTP recorder
# ---------------------------------------------------------------------------


@dataclass
class SmtpSession:
    """One SMTP connection as the server saw it.

    ``commands`` holds every command line the client sent, in order, excluding the
    message text and the lines that answer an ``AUTH`` challenge. ``auth_payloads``
    holds the base64 text of every AUTH payload: the inline initial response (which
    also stays in ``commands`` as part of its ``AUTH`` line) and each challenge answer
    (the LOGIN user name and password), so a payload can never be mistaken for a verb.
    ``first_bytes`` is what the client sent before the server wrote anything; it
    is filled only for an implicit-TLS server, where the client must speak first.
    """

    commands: list[str] = field(default_factory=list)
    auth_payloads: list[str] = field(default_factory=list)
    first_bytes: bytes = b""
    message: bytes = b""
    tls: bool = False

    @property
    def verbs(self) -> list[str]:
        """The upper-case command words, in order; AUTH payloads are not included."""
        return [line.split(" ", 1)[0].upper() for line in self.commands if line]

    def decoded_auth(self) -> list[str]:
        """The AUTH payloads, base64-decoded: PLAIN gives ``\\0user\\0password``."""
        return [base64.b64decode(part).decode("utf-8") for part in self.auth_payloads]


class _LineReader:
    """CRLF line reader over a socket that may later be replaced by a TLS one."""

    def __init__(self, connection: socket.socket) -> None:
        self._connection = connection
        self._buffer = b""

    def readline(self) -> bytes | None:
        while b"\r\n" not in self._buffer:
            chunk = self._connection.recv(4096)
            if not chunk:
                return None
            self._buffer += chunk
        line, self._buffer = self._buffer.split(b"\r\n", 1)
        return line


class _SmtpServer(socketserver.ThreadingTCPServer):
    """Threading server that waits for its connection threads and stays quiet."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, handler: Any) -> None:
        super().__init__(("127.0.0.1", 0), handler)
        self.handler_threads: list[threading.Thread] = []

    def process_request(self, request: Any, client_address: Any) -> None:
        thread = threading.Thread(
            target=self.process_request_thread,
            args=(request, client_address),
            name="smtp-recorder-connection",
            daemon=True,
        )
        self.handler_threads.append(thread)
        thread.start()

    def handle_error(self, request: Any, client_address: Any) -> None:
        error = sys.exc_info()[1]
        if isinstance(error, OSError):
            return
        super().handle_error(request, client_address)


class SmtpRecorder:
    """Small SMTP server that records every command of every session.

    ``offer_starttls`` advertises STARTTLS before the upgrade (a server that
    withholds it answers 502 to the command). ``implicit_tls`` runs TLS from the
    first byte. ``offer_auth`` advertises ``AUTH`` with ``auth_mechanisms`` in
    every EHLO answer, before TLS too, so a client that logs in without TLS has a
    chance to do it. ``require_auth`` answers ``MAIL`` with 530 until a login
    succeeded; any login is accepted. ``replies`` maps a command word to the
    reply line sent instead of the usual answer; ``{line}`` in it stands for the
    command line received, and for ``AUTH``, which answers after the credentials
    arrived, ``{payload}`` stands for the last base64 payload received (the PLAIN
    blob or the LOGIN password) and the login does not succeed. TLS uses the test certificate, which names
    only ``IP:127.0.0.1``. Use as a context manager so the thread stops, and read
    ``sessions`` and ``connections`` after the block: ``stop`` waits for every
    connection to finish.
    """

    host = "127.0.0.1"

    def __init__(
        self,
        *,
        offer_starttls: bool = True,
        implicit_tls: bool = False,
        offer_auth: bool = True,
        auth_mechanisms: tuple[str, ...] = ("PLAIN", "LOGIN"),
        require_auth: bool = False,
        replies: dict[str, str] | None = None,
    ) -> None:
        self._offer_starttls = offer_starttls
        self._implicit_tls = implicit_tls
        self._offer_auth = offer_auth
        self._auth_mechanisms = auth_mechanisms
        self._require_auth = require_auth
        self._replies = {verb.upper(): reply for verb, reply in (replies or {}).items()}
        self._lock = threading.Lock()
        self._sessions: list[SmtpSession] = []
        self._tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self._tls_context.load_cert_chain(TLS_CERT_FILE, TLS_KEY_FILE)
        recorder = self

        class Handler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                connection: socket.socket = self.request
                connection.settimeout(SERVER_TIMEOUT_SECONDS)
                recorder._serve(connection, recorder._open_session())

        self._server = _SmtpServer(Handler)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.02},
            name="smtp-recorder",
            daemon=True,
        )

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    @property
    def sessions(self) -> list[SmtpSession]:
        with self._lock:
            return list(self._sessions)

    @property
    def connections(self) -> int:
        """How many connections the server accepted, handshake failures included."""
        with self._lock:
            return len(self._sessions)

    def start(self) -> SmtpRecorder:
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=SERVER_TIMEOUT_SECONDS)
        for handler in self._server.handler_threads:
            handler.join(timeout=SERVER_TIMEOUT_SECONDS)

    def __enter__(self) -> SmtpRecorder:
        return self.start()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.stop()

    def _open_session(self) -> SmtpSession:
        session = SmtpSession()
        with self._lock:
            self._sessions.append(session)
        return session

    def _ehlo_answer(self, session: SmtpSession) -> bytes:
        lines = ["rpacore-test-smtp"]
        if self._offer_starttls and not session.tls:
            lines.append("STARTTLS")
        if self._offer_auth:
            lines.append("AUTH " + " ".join(self._auth_mechanisms))
        lines.append("OK")
        text = "".join(f"250-{line}\r\n" for line in lines[:-1]) + f"250 {lines[-1]}\r\n"
        return text.encode("ascii")

    def _serve(self, connection: socket.socket, session: SmtpSession) -> None:
        try:
            self._converse(connection, session)
        except OSError:
            # A client that refuses the certificate resets or closes the connection
            # during or right after the handshake; that is the expected outcome.
            return

    def _converse(self, connection: socket.socket, session: SmtpSession) -> None:
        if self._implicit_tls:
            session.first_bytes = connection.recv(3, socket.MSG_PEEK)
            connection = self._tls_context.wrap_socket(connection, server_side=True)
            session.tls = True
        reader = _LineReader(connection)
        authenticated = False
        connection.sendall(b"220 rpacore-test-smtp ESMTP\r\n")

        def read_command(*, answer: bool = False) -> str | None:
            raw = reader.readline()
            if raw is None:
                return None
            line = raw.decode("iso-8859-1")
            (session.auth_payloads if answer else session.commands).append(line)
            return line

        while (line := read_command()) is not None:
            parts = line.split(" ")
            verb = parts[0].upper()
            if verb == "AUTH":
                session.auth_payloads.extend(parts[2:])
            if verb in self._replies and verb != "AUTH":
                connection.sendall(self._replies[verb].replace("{line}", line).encode("latin-1") + b"\r\n")
            elif verb in {"EHLO", "HELO"}:
                connection.sendall(self._ehlo_answer(session))
            elif verb == "STARTTLS":
                if self._offer_starttls and not session.tls:
                    connection.sendall(b"220 Ready to start TLS\r\n")
                    connection = self._tls_context.wrap_socket(
                        connection, server_side=True,
                    )
                    reader = _LineReader(connection)
                    session.tls = True
                else:
                    connection.sendall(b"502 5.5.1 STARTTLS not available\r\n")
            elif verb == "AUTH" and self._offer_auth:
                mechanism = parts[1].upper() if len(parts) > 1 else ""
                inline = len(parts) > 2
                if mechanism == "PLAIN":
                    if not inline:
                        connection.sendall(b"334 \r\n")
                        read_command(answer=True)
                elif mechanism == "LOGIN":
                    if not inline:
                        connection.sendall(
                            b"334 " + base64.b64encode(b"Username:") + b"\r\n"
                        )
                        read_command(answer=True)
                    connection.sendall(
                        b"334 " + base64.b64encode(b"Password:") + b"\r\n"
                    )
                    read_command(answer=True)
                else:
                    connection.sendall(b"504 5.5.4 Unrecognized mechanism\r\n")
                    continue
                if "AUTH" in self._replies:
                    reply = self._replies["AUTH"].replace("{payload}", session.auth_payloads[-1])
                    connection.sendall(reply.encode("latin-1") + b"\r\n")
                    continue
                authenticated = True
                connection.sendall(b"235 2.7.0 Authentication successful\r\n")
            elif verb == "MAIL" and self._require_auth and not authenticated:
                connection.sendall(b"530 5.7.0 Authentication required\r\n")
            elif verb == "DATA":
                connection.sendall(b"354 End data with <CR><LF>.<CR><LF>\r\n")
                chunks: list[bytes] = []
                while (text := reader.readline()) is not None and text != b".":
                    chunks.append(text)
                session.message = b"\r\n".join(chunks)
                connection.sendall(b"250 2.0.0 Queued\r\n")
            elif verb == "QUIT":
                connection.sendall(b"221 2.0.0 Bye\r\n")
                return
            elif verb in {"MAIL", "RCPT", "RSET", "NOOP"}:
                connection.sendall(b"250 2.0.0 OK\r\n")
            else:
                connection.sendall(b"500 5.5.2 Command not recognized\r\n")
