class RetryableError(Exception):
    """Temporary failure (timeout, 5xx). The ledger retries with backoff."""


class RateLimited(RetryableError):
    """Provider said 429. ``retry_after`` comes from its Retry-After header."""

    def __init__(self, retry_after: float, message: str = "rate limited"):
        super().__init__(f"{message} (retry after {retry_after:.1f}s)")
        self.retry_after = retry_after


class PermanentError(Exception):
    """Will never succeed on retry (400, 401, bad data). Job goes to 'dead'."""


class LeaseLost(Exception):
    """Another worker reclaimed this job; our result must be thrown away."""
