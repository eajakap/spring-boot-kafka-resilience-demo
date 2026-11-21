#!/usr/bin/env python3
"""Exercise the application's pricing resilience using the local pricing mock."""

import argparse
import json
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from http.client import HTTPException
from threading import Barrier
from urllib.error import HTTPError, URLError
from urllib.request import urlopen


def positive_integer(value):
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a positive integer") from exc
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def get_response(url):
    try:
        with urlopen(url, timeout=15) as response:
            return response.status, response.read().decode("utf-8")
    except HTTPError as exc:
        with exc:
            return exc.code, exc.read().decode("utf-8", errors="replace")
    except (URLError, OSError, HTTPException, ValueError) as exc:
        raise RuntimeError(f"Request failed for {url}: {exc}") from exc


def set_mode(mock_url, mode):
    status, body = get_response(f"{mock_url}/__mode/{mode}")
    if status != 200:
        raise RuntimeError(f"Could not set mock mode to {mode}: HTTP {status} {body}")


def get_call_count(mock_url):
    status, body = get_response(f"{mock_url}/__stats")
    if status != 200:
        raise RuntimeError(f"Could not read mock statistics: HTTP {status} {body}")
    try:
        return int(json.loads(body)["calls"])
    except (ValueError, KeyError, TypeError) as exc:
        raise RuntimeError(f"Invalid mock statistics: {body}") from exc


def assert_price(response, cusip):
    status, body = response
    if status != 200:
        raise RuntimeError(f"Expected HTTP 200 for {cusip}, got {status}: {body}")
    try:
        price = json.loads(body, parse_float=Decimal)
        valid = (price["cusip"] == cusip and price["price"] == Decimal("101.25")
                 and bool(price["asOf"]))
    except (ValueError, KeyError, TypeError) as exc:
        raise RuntimeError(f"Unexpected price response: {body}") from exc
    if not valid:
        raise RuntimeError(f"Unexpected price response: {body}")


def run_scenarios(app_url, mock_url, open_wait_seconds):
    suffix = uuid.uuid4().hex[:8]
    cached = f"CACHE{suffix}"
    uncached = f"MISSING{suffix}"
    retry = f"RETRY{suffix}"

    def price(cusip):
        return get_response(f"{app_url}/api/prices/{cusip}")

    print(f"Testing {app_url} using mock {mock_url}", flush=True)
    set_mode(mock_url, "ok")
    assert_price(price(cached), cached)
    if get_call_count(mock_url) != 1:
        raise RuntimeError("The app did not call this mock. Check PRICING_BASE_URL.")
    print("PASS: successful price cached", flush=True)

    set_mode(mock_url, "flaky")
    assert_price(price(retry), retry)
    if get_call_count(mock_url) != 2:
        raise RuntimeError("Expected two upstream calls for the transient failure")
    print("PASS: transient failure retried", flush=True)

    set_mode(mock_url, "notfound")
    status, _ = price(cached)
    if status < 400 or get_call_count(mock_url) != 1:
        raise RuntimeError(
            f"Expected an error and one upstream call for HTTP 404; got HTTP {status}"
        )
    print("PASS: upstream 404 was not retried or masked by the cache", flush=True)

    set_mode(mock_url, "down")
    assert_price(price(cached), cached)
    if get_call_count(mock_url) < 1:
        raise RuntimeError("Expected at least one failing upstream call")
    status, _ = price(uncached)
    if status != 503:
        raise RuntimeError(f"Expected HTTP 503 for uncached price, got {status}")
    print("PASS: cached fallback and uncached HTTP 503", flush=True)

    for _ in range(15):
        before = get_call_count(mock_url)
        assert_price(price(cached), cached)
        if get_call_count(mock_url) == before:
            break
    else:
        raise RuntimeError("Breaker did not open; check the app's pricing resilience configuration")
    print("PASS: open breaker rejected upstream calls", flush=True)

    set_mode(mock_url, "ok")
    print(f"Waiting {open_wait_seconds} seconds for the breaker open period...", flush=True)
    time.sleep(open_wait_seconds)
    for _ in range(3):
        assert_price(price(cached), cached)
    if get_call_count(mock_url) != 3:
        raise RuntimeError(
            "Expected three upstream recovery probes; check the breaker open duration "
            "and half-open settings"
        )
    print("PASS: three half-open recovery calls reached the mock", flush=True)


def run_bulkhead_scenario(app_url, mock_url):
    concurrency = 32
    expected_limit = 20
    barrier = Barrier(concurrency)
    suffix = uuid.uuid4().hex[:8]

    def request_price(index):
        barrier.wait(timeout=10)
        cusip = f"BULK{suffix}{index}"
        return cusip, get_response(f"{app_url}/api/prices/{cusip}")

    print("Sending 32 concurrent price requests; watch the application log for bulkhead rejections.",
          flush=True)
    set_mode(mock_url, "slow")
    try:
        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            responses = list(executor.map(request_price, range(concurrency)))
        status, body = get_response(f"{mock_url}/__stats")
        if status != 200:
            raise RuntimeError(f"Could not read mock statistics: HTTP {status} {body}")
        try:
            max_active = json.loads(body)["max_active"]
        except (ValueError, KeyError, TypeError) as exc:
            raise RuntimeError(f"Invalid mock statistics: {body}") from exc

        successful = rejected = 0
        for cusip, response in responses:
            if response[0] == 200:
                assert_price(response, cusip)
                successful += 1
            elif response[0] == 503:
                rejected += 1
            else:
                raise RuntimeError(f"Unexpected response for {cusip}: HTTP {response[0]} {response[1]}")
        if max_active != expected_limit or rejected == 0 or successful != expected_limit:
            raise RuntimeError(
                f"Expected {expected_limit} overlapping upstream calls and 12 rejected requests; "
                f"observed max_active={max_active}, HTTP 200={successful}, HTTP 503={rejected}. "
                "Restart the application and mock, ensure no other traffic, and check the bulkhead settings."
            )
        print(f"PASS: {successful} succeeded and {rejected} returned HTTP 503; "
              f"mock peak concurrency was {max_active}. Check the application log for bulkhead rejection.",
              flush=True)
    finally:
        set_mode(mock_url, "ok")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app-url", default="http://localhost:8080")
    parser.add_argument("--mock-url", default="http://localhost:8081")
    parser.add_argument("--open-wait-seconds", type=positive_integer, default=31)
    parser.add_argument("--bulkhead", action="store_true",
                        help="run the concurrent bulkhead scenario instead of the retry/breaker scenarios")
    args = parser.parse_args()
    try:
        if args.bulkhead:
            run_bulkhead_scenario(args.app_url.rstrip("/"), args.mock_url.rstrip("/"))
        else:
            run_scenarios(args.app_url.rstrip("/"), args.mock_url.rstrip("/"),
                          args.open_wait_seconds)
    except (RuntimeError, UnicodeDecodeError) as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
