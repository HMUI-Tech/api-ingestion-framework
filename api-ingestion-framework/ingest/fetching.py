"""HTTP fetch with retries. The transport is injectable so tests never touch the network."""
import time

RETRYABLE = {429, 500, 502, 503, 504}


class FetchError(Exception):
    pass


def requests_transport(url, params):
    import requests
    r = requests.get(url, params=params, timeout=30)
    return r.status_code, r.text


def fetch(url, params, transport, max_retries=4, backoff_seconds=1.0, sleep=time.sleep):
    """Return the response body. Retry transient errors with exponential backoff."""
    for attempt in range(max_retries + 1):
        try:
            status, body = transport(url, params)
        except ConnectionError as exc:
            status, body = None, str(exc)
        if status == 200:
            return body
        if status is not None and status not in RETRYABLE:
            raise FetchError(f"{url} returned {status}: {body[:200]}")
        if attempt < max_retries:
            sleep(backoff_seconds * 2 ** attempt)
    raise FetchError(f"{url} failed after {max_retries + 1} attempts (last status {status})")
