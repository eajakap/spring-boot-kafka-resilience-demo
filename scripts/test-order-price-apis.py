#!/usr/bin/env python3
"""Send order and pricing requests repeatedly for a specified duration."""

import argparse
import json
import math
import sys
import threading
import time
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen


def positive_seconds(value):
    try:
        seconds = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a number") from exc
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("must be a finite number greater than zero")
    return seconds


def send_request(name, url, method, body, expected_status, timeout):
    headers = {"Content-Type": "application/json"} if body else {}
    try:
        request = Request(url, data=body, headers=headers, method=method)
        with urlopen(request, timeout=timeout) as response:
            status = response.status
            text = response.read().decode("utf-8", errors="replace")
    except HTTPError as exc:
        status = exc.code
        text = exc.read().decode("utf-8", errors="replace")
    except (URLError, OSError, HTTPException, ValueError) as exc:
        print(f"{name}: request failed: {exc}", file=sys.stderr, flush=True)
        return False

    success = status == expected_status
    output = sys.stdout if success else sys.stderr
    print(f"{name}: HTTP {status} {text}", file=output, flush=True)
    return success


def exercise(name, url, method, body, expected_status, deadline, interval, timeout, results):
    successes = failures = 0
    while time.monotonic() < deadline:
        started = time.monotonic()
        if send_request(name, url, method, body, expected_status, timeout):
            successes += 1
        else:
            failures += 1
        delay = min(started + interval, deadline) - time.monotonic()
        if delay > 0:
            time.sleep(delay)
    results[name] = (successes, failures)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("timeperiod", type=positive_seconds, help="duration in seconds")
    parser.add_argument("--interval", type=positive_seconds, default=1.0,
                        help="minimum seconds between requests to each API (default: 1)")
    parser.add_argument("--timeout", type=positive_seconds, default=10.0,
                        help="timeout in seconds for each request (default: 10)")
    parser.add_argument("--base-url", default="http://localhost:8080",
                        help="application URL (default: http://localhost:8080)")
    parser.add_argument("--cusip", default="TEST123", help="pricing CUSIP (default: TEST123)")
    args = parser.parse_args(argv)
    if not args.cusip.strip():
        parser.error("--cusip must not be empty")
    try:
        parsed_url = urlsplit(args.base_url)
        if (parsed_url.scheme not in ("http", "https") or not parsed_url.hostname
                or parsed_url.username is not None or parsed_url.query or parsed_url.fragment):
            raise ValueError
        parsed_url.port
    except ValueError:
        parser.error("--base-url must be an HTTP(S) URL without credentials, query, or fragment")

    base_url = args.base_url.rstrip("/")
    order = json.dumps({
        "customerId": "c-1", "product": "Laptop", "quantity": 2, "price": 1299.99
    }).encode("utf-8")
    deadline = time.monotonic() + args.timeperiod
    results = {}
    endpoints = (
        ("order", f"{base_url}/api/orders", "POST", order, 202),
        ("price", f"{base_url}/api/prices/{quote(args.cusip, safe='')}", "GET", None, 200),
    )
    threads = [
        threading.Thread(
            target=exercise,
            args=(*endpoint, deadline, args.interval, args.timeout, results),
        )
        for endpoint in endpoints
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    for name in ("order", "price"):
        success, failed = results[name]
        print(f"{name}: {success} succeeded, {failed} failed", flush=True)
    return 1 if any(failed or not success for success, failed in results.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
