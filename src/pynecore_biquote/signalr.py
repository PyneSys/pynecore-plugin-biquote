"""Minimal SignalR client for the Biquote tick hub (JSON protocol).

The hub speaks the ASP.NET Core SignalR JSON protocol, which is four message
kinds on a WebSocket, each ending in the ``0x1E`` record separator:

* ``1`` invocation: a method call, in both directions (``Subscribe`` out,
  ``ReceiveTick`` in);
* ``3`` completion: the answer to an invocation that carried an ``invocationId``;
* ``6`` ping: keep-alive, in both directions;
* ``7`` close: the server ends the connection, optionally with an error.

Negotiation is one HTTP ``POST``, then the WebSocket opens with the connection
token and a ``{"protocol":"json","version":1}`` handshake. This is about all the
official client does for this hub, without its dependencies, and it is the same
for the Python plugin and its browser twin.

The client does not reconnect: a lost connection ends it and the owner builds a
new one. The live framework already drives that cycle (``disconnect()`` then
``connect()``), and a fresh negotiation is what a reconnect needs anyway.
"""
import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

import httpx
import websockets
from websockets.exceptions import WebSocketException

from .exceptions import BiquoteError, BiquoteRateLimitError, BiquoteTransientError
from .helpers import HUB_PING_INTERVAL_S, HUB_SETUP_TIMEOUT_S, parse_retry_after

logger = logging.getLogger(__name__)

RECORD_SEPARATOR = '\x1e'

_INVOCATION = 1
_COMPLETION = 3
_PING = 6
_CLOSE = 7


class Socket(Protocol):
    """The part of a WebSocket connection the client uses."""

    async def send(self, message: str) -> None: ...

    async def recv(self) -> str | bytes: ...

    async def close(self) -> None: ...

    def __aiter__(self) -> Any: ...


SocketFactory = Callable[[str], Awaitable[Socket]]
"""Opens the WebSocket of a ``ws(s)://`` URL."""

InvocationHandler = Callable[[str, list], None]
"""Called with the target name and arguments of every server invocation. It runs
on the receive loop, so it must be cheap and must not block."""

CloseHandler = Callable[[BaseException | None], None]
"""Called once when the connection ends without :meth:`SignalRClient.stop`; the
argument is the reason, ``None`` for a clean server close."""


async def _open_socket(url: str) -> Socket:
    return await websockets.connect(url, open_timeout=HUB_SETUP_TIMEOUT_S)


def encode(message: dict) -> str:
    """Frame one protocol message."""
    return json.dumps(message, separators=(',', ':')) + RECORD_SEPARATOR


def decode(data: str | bytes) -> list[dict]:
    """Split a received WebSocket message into its protocol messages.

    :param data: One WebSocket message; it carries one or more frames.
    :raises BiquoteError: If a frame is not valid JSON.
    """
    text = data.decode('utf-8') if isinstance(data, bytes) else data
    try:
        return [json.loads(frame) for frame in text.split(RECORD_SEPARATOR) if frame]
    except ValueError as exc:
        raise BiquoteError(f"Biquote hub sent a malformed frame: {text[:200]!r}") from exc


class SignalRClient:
    """One SignalR connection to the tick hub.

    Use :meth:`start`, then :meth:`invoke`; the server's calls arrive at the
    ``on_invocation`` handler. :meth:`stop` ends it and is safe to call twice.
    """

    def __init__(self, hub_url: str, *, on_invocation: InvocationHandler,
                 on_close: CloseHandler,
                 transport: httpx.AsyncBaseTransport | None = None,
                 socket_factory: SocketFactory = _open_socket,
                 ping_interval: float = HUB_PING_INTERVAL_S,
                 setup_timeout: float = HUB_SETUP_TIMEOUT_S) -> None:
        """
        :param hub_url: The hub's ``https://`` URL.
        :param on_invocation: Receives every method call the server makes.
        :param on_close: Told once when the connection ends on its own.
        :param transport: Replaces the HTTP transport of the negotiation (tests).
        :param socket_factory: Opens the WebSocket (tests hand in a fake).
        :param ping_interval: Seconds between the client's keep-alive pings.
        :param setup_timeout: Seconds negotiation, handshake and each invocation
            may take.
        """
        self._hub_url = hub_url.rstrip('/')
        self._on_invocation = on_invocation
        self._on_close = on_close
        self._transport = transport
        self._socket_factory = socket_factory
        self._ping_interval = ping_interval
        self._setup_timeout = setup_timeout

        self._socket: Socket | None = None
        self._receive_task: asyncio.Task | None = None
        self._ping_task: asyncio.Task | None = None
        self._stop_task: asyncio.Task | None = None
        self._pending: dict[str, asyncio.Future] = {}
        self._invocation_seq = 0
        self._stopping = False
        self._finished = False

        self.last_received: float = time.monotonic()
        """``time.monotonic()`` of the last frame received: a quiet market still
        produces the server's pings, so a long silence means a dead transport."""

    @property
    def is_open(self) -> bool:
        """Whether the connection is up and has not ended."""
        return self._socket is not None and not self._finished

    async def start(self) -> None:
        """Negotiate, open the WebSocket and complete the handshake.

        :raises BiquoteTransientError: If the hub cannot be reached or does not
            answer in time.
        :raises BiquoteError: If the hub refuses the handshake.
        """
        try:
            token = await asyncio.wait_for(self._negotiate(), self._setup_timeout)
            socket = await self._socket_factory(self._websocket_url(token))
        except (httpx.TransportError, WebSocketException, OSError, TimeoutError) as exc:
            raise BiquoteTransientError(
                f"Biquote hub connection failed: {str(exc) or type(exc).__name__}") from exc
        self._socket = socket
        try:
            await socket.send(encode({'protocol': 'json', 'version': 1}))
            first = await asyncio.wait_for(socket.recv(), self._setup_timeout)
        except (WebSocketException, OSError, TimeoutError) as exc:
            await self._abort(socket)
            raise BiquoteTransientError(
                f"Biquote hub handshake failed: {str(exc) or type(exc).__name__}") from exc
        handshake, *rest = decode(first)
        if handshake.get('error'):
            await self._abort(socket)
            raise BiquoteError(f"Biquote hub refused the handshake: {handshake['error']}")
        self.last_received = time.monotonic()
        for message in rest:
            self._dispatch(message)
        self._receive_task = asyncio.create_task(self._receive_loop(socket))
        self._ping_task = asyncio.create_task(self._ping_loop(socket))

    async def invoke(self, target: str, *arguments: Any) -> None:
        """Call a hub method and wait for its completion.

        :param target: The hub method name (``Subscribe``).
        :param arguments: The method arguments.
        :raises BiquoteError: If the hub answers with an error.
        :raises BiquoteTransientError: If the connection is down or the hub does
            not answer in time.
        """
        socket = self._socket
        if socket is None or self._finished:
            raise BiquoteTransientError("Biquote hub connection is not open")
        self._invocation_seq += 1
        invocation_id = str(self._invocation_seq)
        completion: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[invocation_id] = completion
        try:
            await socket.send(encode({'type': _INVOCATION, 'invocationId': invocation_id,
                                      'target': target, 'arguments': list(arguments)}))
            await asyncio.wait_for(completion, self._setup_timeout)
        except (WebSocketException, OSError, TimeoutError) as exc:
            raise BiquoteTransientError(
                f"Biquote hub call {target} failed: {str(exc) or type(exc).__name__}") from exc
        finally:
            self._pending.pop(invocation_id, None)

    async def stop(self) -> None:
        """End the connection. Does not call ``on_close``.

        The teardown runs once, as its own task: a caller cancelled while it runs
        (the watchdog, when the owner reconnects) does not cut the socket's close
        short, and every later call waits for the same teardown to finish.
        """
        self._stopping = True
        teardown = self._stop_task
        if teardown is None:
            teardown = self._stop_task = asyncio.create_task(self._shutdown())
        # asyncio.wait does not cancel the task it waits on when the caller is cancelled
        await asyncio.wait((teardown,))
        teardown.result()

    async def _shutdown(self) -> None:
        for task in (self._ping_task, self._receive_task):
            if task is not None:
                task.cancel()
        for task in (self._ping_task, self._receive_task):
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)
        self._ping_task = self._receive_task = None
        socket, self._socket = self._socket, None
        if socket is not None:
            await self._abort(socket)
        self._fail_pending(BiquoteTransientError("Biquote hub connection stopped"))
        self._finished = True

    async def _negotiate(self) -> str:
        """Ask the hub for a connection token.

        :raises BiquoteRateLimitError: On ``429``.
        :raises BiquoteTransientError: On a 5xx or a success body that is not JSON
            (a gateway page in front of the hub).
        :raises BiquoteError: On any other refusal or a JSON body without a token.
        """
        async with httpx.AsyncClient(transport=self._transport,
                                     timeout=self._setup_timeout) as client:
            response = await client.post(f'{self._hub_url}/negotiate',
                                         params={'negotiateVersion': 1})
        status = response.status_code
        if status == 429:
            raise BiquoteRateLimitError(
                "Biquote rate limit hit on the hub negotiation",
                retry_after=parse_retry_after(response.headers.get('Retry-After')))
        if status >= 500:
            raise BiquoteTransientError(f"Biquote hub negotiation answered {status}")
        if status >= 400:
            raise BiquoteError(f"Biquote hub negotiation answered {status}")
        try:
            body = response.json()
        except ValueError as exc:
            raise BiquoteTransientError(
                "Biquote hub negotiation answered with a body that is not JSON") from exc
        try:
            return body.get('connectionToken') or body['connectionId']
        except (AttributeError, KeyError) as exc:
            raise BiquoteError(f"Biquote hub negotiation answered without a token: "
                               f"{response.text[:200]!r}") from exc

    def _websocket_url(self, token: str) -> str:
        scheme, _, rest = self._hub_url.partition('://')
        return f"{'wss' if scheme == 'https' else 'ws'}://{rest}?id={token}"

    async def _receive_loop(self, socket: Socket) -> None:
        reason: BaseException | None = None
        try:
            async for data in socket:
                self.last_received = time.monotonic()
                for message in decode(data):
                    if self._dispatch(message):
                        return
        except (WebSocketException, OSError, BiquoteError) as exc:
            reason = exc
        finally:
            self._finish(reason)

    def _dispatch(self, message: dict) -> bool:
        """Handle one protocol message; ``True`` when the server closed."""
        kind = message.get('type')
        if kind == _INVOCATION:
            self._on_invocation(message.get('target', ''), message.get('arguments') or [])
        elif kind == _COMPLETION:
            completion = self._pending.get(message.get('invocationId', ''))
            if completion is not None and not completion.done():
                if message.get('error'):
                    completion.set_exception(BiquoteError(
                        f"Biquote hub call failed: {message['error']}"))
                else:
                    completion.set_result(message.get('result'))
        elif kind == _CLOSE:
            if message.get('error'):
                logger.warning("Biquote hub closed the connection: %s", message['error'])
            return True
        return False

    async def _ping_loop(self, socket: Socket) -> None:
        try:
            while True:
                await asyncio.sleep(self._ping_interval)
                await socket.send(encode({'type': _PING}))
        except (WebSocketException, OSError):
            return

    def _finish(self, reason: BaseException | None) -> None:
        """The connection ended on its own: fail the waiters and tell the owner."""
        if self._finished:
            return
        self._finished = True
        self._fail_pending(BiquoteTransientError("Biquote hub connection closed"))
        if not self._stopping:
            self._on_close(reason)

    def _fail_pending(self, error: BaseException) -> None:
        for completion in self._pending.values():
            if not completion.done():
                completion.set_exception(error)
        self._pending.clear()

    @staticmethod
    async def _abort(socket: Socket) -> None:
        try:
            await socket.close()
        except (WebSocketException, OSError):
            pass
