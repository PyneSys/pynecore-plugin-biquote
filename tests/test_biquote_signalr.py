"""SignalR client: framing, handshake, invocation, completion and connection loss."""
import asyncio
import json

import httpx
import pytest

from pynecore_biquote.exceptions import BiquoteError, BiquoteRateLimitError, BiquoteTransientError
from pynecore_biquote.signalr import RECORD_SEPARATOR, SignalRClient, decode, encode


class FakeSocket:
    """A scripted WebSocket: ``incoming`` is what the server sends, ``sent`` what we sent."""

    def __init__(self) -> None:
        self.sent: list[dict] = []
        self.incoming: asyncio.Queue[str | None] = asyncio.Queue()
        self.closed = False

    async def send(self, message: str) -> None:
        self.sent.extend(decode(message))

    async def recv(self) -> str:
        message = await self.incoming.get()
        if message is None:
            raise ConnectionError('closed')
        return message

    async def close(self) -> None:
        self.closed = True
        self.incoming.put_nowait(None)

    def __aiter__(self):
        return self

    async def __anext__(self) -> str:
        message = await self.incoming.get()
        if message is None:
            raise StopAsyncIteration
        return message

    def server_sends(self, *messages: dict) -> None:
        self.incoming.put_nowait(''.join(encode(message) for message in messages))


def _client(socket: FakeSocket, calls: list, closes: list, **kwargs) -> tuple[SignalRClient, list]:
    urls: list[str] = []

    async def factory(url: str) -> FakeSocket:
        urls.append(url)
        return socket

    def negotiate(request: httpx.Request) -> httpx.Response:
        assert request.url.path == '/hubs/tick/negotiate'
        return httpx.Response(200, json={"connectionToken": "tok", "connectionId": "id"})

    client = SignalRClient(
        'https://example.test/hubs/tick', on_invocation=lambda target, args: calls.append((target, args)),
        on_close=closes.append, transport=httpx.MockTransport(negotiate), socket_factory=factory,
        ping_interval=3600, **kwargs)
    return client, urls


def __test_frames_end_with_the_record_separator_and_split_back__():
    wire = encode({'type': 6}) + encode({'type': 1, 'target': 'x', 'arguments': []})
    assert wire.count(RECORD_SEPARATOR) == 2
    assert [message['type'] for message in decode(wire)] == [6, 1]


def __test_a_malformed_frame_is_an_error__():
    with pytest.raises(BiquoteError):
        decode('{nope' + RECORD_SEPARATOR)


@pytest.mark.asyncio
async def __test_start_negotiates_handshakes_and_opens_the_websocket_with_the_token__():
    socket = FakeSocket()
    socket.server_sends({})
    client, urls = _client(socket, [], [])
    await client.start()
    assert urls == ['wss://example.test/hubs/tick?id=tok']
    assert socket.sent == [{'protocol': 'json', 'version': 1}]
    assert client.is_open
    await client.stop()
    assert not client.is_open and socket.closed


@pytest.mark.asyncio
async def __test_a_refused_handshake_is_an_error__():
    socket = FakeSocket()
    socket.server_sends({'error': 'Requested protocol is not available.'})
    client, _ = _client(socket, [], [])
    with pytest.raises(BiquoteError):
        await client.start()
    assert socket.closed


@pytest.mark.asyncio
async def __test_invoke_waits_for_the_completion_and_server_calls_reach_the_handler__():
    socket = FakeSocket()
    socket.server_sends({})
    calls: list = []
    client, _ = _client(socket, calls, [])
    await client.start()

    invoking = asyncio.create_task(client.invoke('Subscribe', ['EURUSD']))
    await asyncio.sleep(0)
    socket.server_sends({'type': 1, 'target': 'ReceiveTick', 'arguments': [{'symbol': 'EURUSD'}]},
                        {'type': 3, 'invocationId': '1', 'result': None})
    await invoking

    assert socket.sent[-1] == {'type': 1, 'invocationId': '1', 'target': 'Subscribe',
                               'arguments': [['EURUSD']]}
    assert calls == [('ReceiveTick', [{'symbol': 'EURUSD'}])]
    await client.stop()


@pytest.mark.asyncio
async def __test_a_failed_completion_raises_the_hub_error__():
    socket = FakeSocket()
    socket.server_sends({})
    client, _ = _client(socket, [], [])
    await client.start()
    invoking = asyncio.create_task(client.invoke('Subscribe', ['X']))
    await asyncio.sleep(0)
    socket.server_sends({'type': 3, 'invocationId': '1', 'error': 'unknown symbol'})
    with pytest.raises(BiquoteError, match='unknown symbol'):
        await invoking
    await client.stop()


@pytest.mark.asyncio
async def __test_a_server_close_tells_the_owner_once_and_a_local_stop_does_not__():
    socket = FakeSocket()
    socket.server_sends({})
    closes: list = []
    client, _ = _client(socket, [], closes)
    await client.start()
    socket.server_sends({'type': 7, 'error': 'shutting down'})
    for _ in range(5):
        await asyncio.sleep(0)
    assert closes == [None]
    assert not client.is_open
    await client.stop()
    assert closes == [None]

    quiet_socket = FakeSocket()
    quiet_socket.server_sends({})
    quiet_closes: list = []
    quiet, _ = _client(quiet_socket, [], quiet_closes)
    await quiet.start()
    await quiet.stop()
    assert quiet_closes == []


@pytest.mark.asyncio
async def __test_a_dropped_connection_fails_a_pending_invocation_as_transient__():
    socket = FakeSocket()
    socket.server_sends({})
    closes: list = []
    client, _ = _client(socket, [], closes)
    await client.start()
    invoking = asyncio.create_task(client.invoke('Subscribe', ['X']))
    await asyncio.sleep(0)
    await socket.close()
    with pytest.raises(BiquoteTransientError):
        await invoking
    assert len(closes) == 1


@pytest.mark.asyncio
async def __test_an_unreachable_hub_is_a_transient_error__():
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError('refused')

    client = SignalRClient('https://example.test/hubs/tick', on_invocation=lambda *_: None,
                           on_close=lambda *_: None, transport=httpx.MockTransport(refuse))
    with pytest.raises(BiquoteTransientError):
        await client.start()


@pytest.mark.asyncio
async def __test_a_cancelled_stop_does_not_cut_the_socket_close_short__():
    class SlowCloseSocket(FakeSocket):
        def __init__(self) -> None:
            super().__init__()
            self.closing = asyncio.Event()
            self.release = asyncio.Event()

        async def close(self) -> None:
            self.closing.set()
            await self.release.wait()
            await super().close()

    socket = SlowCloseSocket()
    socket.server_sends({})
    client, _ = _client(socket, [], [])
    await client.start()
    first = asyncio.create_task(client.stop())
    await asyncio.wait_for(socket.closing.wait(), 1)
    first.cancel()
    await asyncio.gather(first, return_exceptions=True)
    second = asyncio.create_task(client.stop())
    for _ in range(5):
        await asyncio.sleep(0)
    assert not second.done() and not socket.closed
    socket.release.set()
    await asyncio.wait_for(second, 1)
    assert socket.closed and not client.is_open


@pytest.mark.asyncio
async def __test_a_rate_limited_negotiation_is_a_rate_limit_error__():
    def limited(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={'Retry-After': '7'})

    client = SignalRClient('https://example.test/hubs/tick', on_invocation=lambda *_: None,
                           on_close=lambda *_: None, transport=httpx.MockTransport(limited))
    with pytest.raises(BiquoteRateLimitError) as caught:
        await client.start()
    assert caught.value.retry_after == 7.0


@pytest.mark.asyncio
async def __test_a_gateway_page_on_negotiation_is_a_transient_error__():
    def gateway(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text='<html>Bad gateway</html>')

    client = SignalRClient('https://example.test/hubs/tick', on_invocation=lambda *_: None,
                           on_close=lambda *_: None, transport=httpx.MockTransport(gateway))
    with pytest.raises(BiquoteTransientError):
        await client.start()


def __test_the_decoded_handshake_answer_is_an_empty_object__():
    assert decode('{}' + RECORD_SEPARATOR) == [{}]
    assert json.loads(encode({'type': 6}).rstrip(RECORD_SEPARATOR)) == {'type': 6}
