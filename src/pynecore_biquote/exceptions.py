"""Biquote plugin exception hierarchy."""

from pynecore.core.plugin import ProviderError, TransientProviderError


class BiquoteError(ProviderError):
    """Base class for every Biquote plugin exception.

    Subclassing :class:`~pynecore.core.plugin.ProviderError` lets the ``pyne data``
    CLI report these failures as a clean one-line error instead of a traceback.
    """


class BiquoteTransientError(TransientProviderError, BiquoteError):
    """The request did not reach a verdict from Biquote, or the service asked the
    client to slow down: a dropped connection, a timeout, a 5xx, a ``429``.
    The same call can succeed a moment later, so a long-running ``--live`` run
    waits and retries instead of halting.
    """


class BiquoteRateLimitError(BiquoteTransientError):
    """Biquote answered ``429`` (15 000 requests per minute per IP).

    :ivar retry_after: Seconds the service asked the client to wait, or ``None``
        when the response carried no ``Retry-After`` header.
    """

    def __init__(self, message: str, *, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class BiquoteUnsupportedTimeframeError(BiquoteError, ValueError):
    """The requested TradingView timeframe has no Biquote bar interval.

    Also a :class:`ValueError`, so timeframe validation that catches ``ValueError``
    routes it through the same error path as the other providers.
    """


class BiquoteSymbolError(BiquoteError):
    """The symbol is unknown to Biquote, or has no quotes in the requested range."""
