import time
import requests

# at module top
CALLS = 0
WINDOW_START = time.time()
MAX_CALLS = 100
WINDOW_SECS = 60

MAX_RETRIES    = 3
BASE_BACKOFF   = 1.0   # seconds

def fetch_with_retries(url, params, timeout):
    """
    GET url with params, retrying on 5xx up to MAX_RETRIES
    with exponential backoff. Returns the successful Response,
    or raises the last exception if all retries fail.
    """
    backoff = BASE_BACKOFF
    for attempt in range(1, MAX_RETRIES+1):
        try:
            resp = requests.get(url, params=params, timeout=timeout)
            # If it’s a 500-range, raise to trigger retry logic
            if 500 <= resp.status_code < 600:
                raise requests.HTTPError(f"Server error: {resp.status_code}", response=resp)
            resp.raise_for_status()
            return resp

        except requests.HTTPError as e:
            # Only retry on 5xx
            code = getattr(e.response, "status_code", None)
            if code and 500 <= code < 600 and attempt < MAX_RETRIES:
                print(f"⚠️  Server error {code} on attempt {attempt}/{MAX_RETRIES}, retrying in {backoff}s…")
                time.sleep(backoff)
                backoff *= 2
                continue
            # otherwise re-raise
            raise
