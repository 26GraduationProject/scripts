#!/usr/bin/env python3
"""Send feed cluster mappings from a JSON file."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
import urllib.error

from send_cluster_requests import (
    DEFAULT_BASE_URL,
    ConfigError,
    load_json,
    post_json,
    require_int,
    require_model_id,
    wait_for_rate_limit,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="POST feed cluster mappings from a JSON file."
    )
    parser.add_argument("json_file", help="Path to the feed cluster JSON file.")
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
    parser.add_argument(
        "--start-at",
        type=int,
        default=1,
        help="1-based request number to start from. Default: 1.",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=3,
        help="Retries per request after transient failures. Default: 3.",
    )
    parser.add_argument(
        "--checkpoint-file",
        help="Optional path to write the last successful 1-based request number.",
    )
    return parser.parse_args()


def build_feed_requests(data: dict) -> list[dict[str, int]]:
    feed_clusters = data.get("feedClusters")
    if not isinstance(feed_clusters, list):
        raise ConfigError("feedClusters must be an array.")

    requests: list[dict[str, int]] = []
    for row, item in enumerate(feed_clusters):
        if not isinstance(item, dict):
            raise ConfigError(f"feedClusters[{row}] must be an object.")
        requests.append(
            {
                "feedId": require_int(item, "feedId", "feedClusters", row),
                "index": require_int(item, "index", "feedClusters", row),
                "clusterId": require_int(item, "clusterId", "feedClusters", row),
                "modelId": require_model_id(item, "feedClusters", row),
            }
        )

    if not requests:
        raise ConfigError("No feedClusters were provided.")
    return requests


def main() -> int:
    args = parse_args()

    try:
        data = load_json(args.json_file)
        base_url = (args.base_url or data.get("baseUrl") or DEFAULT_BASE_URL).rstrip("/")
        if not isinstance(base_url, str) or not base_url:
            raise ConfigError("baseUrl must be a non-empty string.")
        requests = build_feed_requests(data)
        if args.start_at < 1 or args.start_at > len(requests):
            raise ConfigError(f"--start-at must be between 1 and {len(requests)}.")
    except ConfigError as exc:
        print(f"Config error: {exc}", file=sys.stderr)
        return 2

    url = f"{base_url}/api/feed/cluster"
    failures = 0
    last_request_at: float | None = None
    for number, payload in enumerate(requests[args.start_at - 1 :], start=args.start_at):
        prefix = f"[{number}/{len(requests)}] POST {url}"
        if args.dry_run:
            print(f"{prefix} {json.dumps(payload, ensure_ascii=False)}")
            continue

        for attempt in range(args.max_retries + 1):
            try:
                last_request_at = wait_for_rate_limit(last_request_at, args.rate_limit)
                status, response_body = post_json(url, payload, args.timeout)
                print(f"{prefix} -> {status} {response_body}".rstrip())
                if args.checkpoint_file:
                    Path(args.checkpoint_file).write_text(f"{number}\n", encoding="utf-8")
                break
            except urllib.error.HTTPError as exc:
                response_body = exc.read().decode("utf-8", errors="replace")
                retryable = exc.code >= 500
                if attempt < args.max_retries and retryable:
                    print(
                        f"{prefix} -> HTTP {exc.code}; retry {attempt + 1}/{args.max_retries}",
                        file=sys.stderr,
                    )
                    continue
                failures += 1
                print(
                    f"{prefix} -> HTTP {exc.code} {response_body}".rstrip(),
                    file=sys.stderr,
                )
                if not args.continue_on_error:
                    return 1
                break
            except urllib.error.URLError as exc:
                if attempt < args.max_retries:
                    print(
                        f"{prefix} -> request failed: {exc.reason}; retry {attempt + 1}/{args.max_retries}",
                        file=sys.stderr,
                    )
                    continue
                failures += 1
                print(f"{prefix} -> request failed: {exc.reason}", file=sys.stderr)
                if not args.continue_on_error:
                    return 1
                break
            except OSError as exc:
                if attempt < args.max_retries:
                    print(
                        f"{prefix} -> request failed: {exc}; retry {attempt + 1}/{args.max_retries}",
                        file=sys.stderr,
                    )
                    continue
                failures += 1
                print(f"{prefix} -> request failed: {exc}", file=sys.stderr)
                if not args.continue_on_error:
                    return 1
                break

    if failures:
        print(f"Completed with {failures} failure(s).", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
