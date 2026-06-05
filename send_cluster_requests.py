#!/usr/bin/env python3
"""Send feed/recruit cluster mappings from a JSON file."""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


DEFAULT_BASE_URL = "http://inpose.co:7700"


class ConfigError(Exception):
    """Raised when the input JSON is invalid."""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="POST feed/recruit cluster mappings from a JSON file."
    )
    parser.add_argument("json_file", help="Path to the cluster JSON file.")
    parser.add_argument(
        "--base-url",
        help=f"API base URL. Defaults to JSON baseUrl or {DEFAULT_BASE_URL}.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="HTTP request timeout in seconds. Default: 10.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print requests without sending them.",
    )
    parser.add_argument(
        "--continue-on-error",
        action="store_true",
        help="Continue sending remaining requests after a failed request.",
    )
    parser.add_argument(
        "--rate-limit",
        type=float,
        default=20.0,
        help="Maximum requests per second. Use 0 to disable. Default: 20.",
    )
    return parser.parse_args()


def load_json(path: str) -> dict[str, Any]:
    try:
        with Path(path).open("r", encoding="utf-8") as file:
            data = json.load(file)
    except FileNotFoundError as exc:
        raise ConfigError(f"JSON file not found: {path}") from exc
    except json.JSONDecodeError as exc:
        raise ConfigError(f"Invalid JSON at line {exc.lineno}, column {exc.colno}") from exc

    if not isinstance(data, dict):
        raise ConfigError("Top-level JSON value must be an object.")
    return data


def require_int(item: dict[str, Any], key: str, section: str, row: int) -> int:
    value = item.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise ConfigError(f"{section}[{row}].{key} must be an integer.")
    return value


def require_model_id(item: dict[str, Any], section: str, row: int) -> int:
    return require_int(item, "modelId", section, row)


def build_requests(data: dict[str, Any]) -> list[tuple[str, dict[str, int]]]:
    requests: list[tuple[str, dict[str, int]]] = []

    feed_clusters = data.get("feedClusters", [])
    if not isinstance(feed_clusters, list):
        raise ConfigError("feedClusters must be an array.")
    for row, item in enumerate(feed_clusters):
        if not isinstance(item, dict):
            raise ConfigError(f"feedClusters[{row}] must be an object.")
        requests.append(
            (
                "/api/feed/cluster",
                {
                    "feedId": require_int(item, "feedId", "feedClusters", row),
                    "index": require_int(item, "index", "feedClusters", row),
                    "clusterId": require_int(item, "clusterId", "feedClusters", row),
                    "modelId": require_model_id(item, "feedClusters", row),
                },
            )
        )

    recruit_clusters = data.get("recruitClusters", [])
    if not isinstance(recruit_clusters, list):
        raise ConfigError("recruitClusters must be an array.")
    for row, item in enumerate(recruit_clusters):
        if not isinstance(item, dict):
            raise ConfigError(f"recruitClusters[{row}] must be an object.")
        requests.append(
            (
                "/api/recruit/cluster",
                {
                    "recruitId": require_int(item, "recruitId", "recruitClusters", row),
                    "clusterId": require_int(
                        item, "clusterId", "recruitClusters", row
                    ),
                    "modelId": require_model_id(item, "recruitClusters", row),
                },
            )
        )

    if not requests:
        raise ConfigError("No feedClusters or recruitClusters were provided.")
    return requests


def post_json(url: str, payload: dict[str, int], timeout: float) -> tuple[int, str]:
    body = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        response_body = response.read().decode("utf-8", errors="replace")
        return response.status, response_body


def wait_for_rate_limit(last_request_at: float | None, requests_per_second: float) -> float:
    if requests_per_second <= 0:
        return time.monotonic()
    if last_request_at is not None:
        interval = 1.0 / requests_per_second
        elapsed = time.monotonic() - last_request_at
        if elapsed < interval:
            time.sleep(interval - elapsed)
    return time.monotonic()


def main() -> int:
    args = parse_args()

    try:
        data = load_json(args.json_file)
        base_url = (args.base_url or data.get("baseUrl") or DEFAULT_BASE_URL).rstrip("/")
        if not isinstance(base_url, str) or not base_url:
            raise ConfigError("baseUrl must be a non-empty string.")
        requests = build_requests(data)
    except ConfigError as exc:
        print(f"Config error: {exc}", file=sys.stderr)
        return 2

    failures = 0
    last_request_at: float | None = None
    for number, (path, payload) in enumerate(requests, start=1):
        url = f"{base_url}{path}"
        prefix = f"[{number}/{len(requests)}] POST {url}"
        if args.dry_run:
            print(f"{prefix} {json.dumps(payload, ensure_ascii=False)}")
            continue

        try:
            last_request_at = wait_for_rate_limit(last_request_at, args.rate_limit)
            status, response_body = post_json(url, payload, args.timeout)
            print(f"{prefix} -> {status} {response_body}".rstrip())
        except urllib.error.HTTPError as exc:
            failures += 1
            response_body = exc.read().decode("utf-8", errors="replace")
            print(f"{prefix} -> HTTP {exc.code} {response_body}".rstrip(), file=sys.stderr)
            if not args.continue_on_error:
                break
        except urllib.error.URLError as exc:
            failures += 1
            print(f"{prefix} -> request failed: {exc.reason}", file=sys.stderr)
            if not args.continue_on_error:
                break

    if failures:
        print(f"Completed with {failures} failure(s).", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
