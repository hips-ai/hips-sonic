"""One request to the job server, with a long poll that can be cut off."""

import http.client
import selectors
import socket
import threading
from urllib.parse import urlsplit

# What a request can fail with once it has been connected.
FAILURES = (OSError, http.client.HTTPException)
_CONNECT_S = 10.0


class NotConnected(OSError):
    """No connection was made, so the server received nothing."""


class Call:
    """One request on a connection of its own."""

    def __init__(self, url: str, timeout: float) -> None:
        parts = urlsplit(url)
        secure = parts.scheme == "https"
        kind = http.client.HTTPSConnection if secure else http.client.HTTPConnection
        self._connection = kind(parts.netloc, timeout=min(timeout, _CONNECT_S))
        self._timeout = timeout
        self._path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        self._lock = threading.Lock()
        self._cut = False
        self._answered = False

    def send(
        self, method: str, headers: dict[str, str], body: bytes | None = None
    ) -> tuple[int, bytes]:
        """Send the request and return the status and the body."""
        try:
            try:
                self._connection.connect()
                self._connection.sock.settimeout(self._timeout)
            except OSError as error:
                raise NotConnected(str(error)) from error
            with self._lock:
                if self._cut:
                    raise OSError("the request was cut off")
            self._connection.request(method, self._path, body=body, headers=headers)
            response = self._connection.getresponse()
            self._answered = True
            return response.status, response.read()
        finally:
            self._connection.close()

    def cut(self) -> None:
        """Stop waiting, unless an answer has begun to arrive.

        An answer on its way may hold a job, which is then worked, not lost.
        """
        with self._lock:
            self._cut = True
            sock = self._connection.sock
            if sock is None or self._answered:
                return
            try:
                with selectors.DefaultSelector() as selector:
                    selector.register(sock, selectors.EVENT_READ)
                    if selector.select(0):
                        return
                sock.shutdown(socket.SHUT_RDWR)
            except (OSError, ValueError, KeyError):
                pass
