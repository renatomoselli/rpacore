"""Private transport rules for notification requests."""

from __future__ import annotations

import urllib.request
from email.message import Message
from typing import IO


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Decline every redirect so urllib raises ``HTTPError`` with the status.

    Returning ``None`` from these methods sends urllib to its default error
    handler. The ``Location`` header is never parsed, so a malformed or
    secret-bearing value cannot reach an error message.
    """

    def http_error_301(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: Message,
    ) -> None:
        return None

    http_error_302 = http_error_303 = http_error_307 = http_error_308 = http_error_301


def open_without_redirects(
    request: urllib.request.Request,
    *,
    timeout: int,
    bypass_proxy: bool,
) -> IO[bytes]:
    """Open ``request`` once, raising ``HTTPError`` for any 3xx answer.

    The opener is built for this call because, from Python 3.12, it fixes its
    proxy and TLS trust settings when built. Nothing process-wide changes, and
    an opener installed with ``install_opener`` does not apply. With
    ``bypass_proxy`` the request ignores proxy settings from the environment.
    """
    handlers: list[urllib.request.BaseHandler] = [_NoRedirectHandler()]
    if bypass_proxy:
        handlers.append(urllib.request.ProxyHandler({}))
    opener = urllib.request.build_opener(*handlers)
    response: IO[bytes] = opener.open(request, timeout=timeout)
    return response
