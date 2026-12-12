from collections.abc import Callable
from http.client import IncompleteRead
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

INSERT_RETRY_DELAYS = (1, 2, 4, 4, 4, 4, 4)
RETRYABLE_HTTP_STATUS = {408, 429, 502, 503, 504}


def insert_with_retry(request: Request, table: str, on_retry: Callable[[], None]) -> None:
    for delay in (*INSERT_RETRY_DELAYS, None):
        try:
            with urlopen(request, timeout=5) as response:
                response.read()
            return
        except HTTPError as error:
            code = error.headers.get("X-ClickHouse-Exception-Code", "")
            diagnostic = f"HTTP {error.code}"
            if code.isascii() and code.isdecimal():
                diagnostic += f", ClickHouse code {code}"
            error.close()
            if error.code not in RETRYABLE_HTTP_STATUS:
                raise RuntimeError(f"ClickHouse {table} insert rejected ({diagnostic})") from None
        except (URLError, ConnectionError, TimeoutError, IncompleteRead) as error:
            diagnostic = type(error).__name__
        if delay is None:
            raise RuntimeError(f"ClickHouse {table} insert retries exhausted ({diagnostic})")
        on_retry()
        time.sleep(delay)
