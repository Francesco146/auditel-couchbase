"""Simple CLI runner for the Auditel Couchbase benchmarker.

Usage: python scripts/benchmark.py --warmup 2 --runs 5 --concurrency 1
"""

import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path

# Ensure src is on path when running this script directly
src_path = Path(__file__).parent.parent / "src"
sys.path.insert(0, str(src_path))

from auditel.benchmark.benchmarker import Benchmarker  # type: ignore # noqa: E402
from auditel.config.settings import (  # type: ignore # noqa: E402
    AppConfig,
    CouchbaseConfig,
)
from auditel.utils.logging import setup_logging  # type: ignore # noqa: E402


def main():
    parser = argparse.ArgumentParser(description="Run Auditel Couchbase benchmarks")
    parser.add_argument(
        "--warmup", type=int, default=1, help="Number of warmup runs (Default: 1)"
    )
    parser.add_argument(
        "--runs", type=int, default=5, help="Number of timed runs (Default: 5)"
    )
    parser.add_argument(
        "--concurrency", type=int, default=1, help="Parallel concurrency (Default: 1)"
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Couchbase host (overrides config) (Default: 127.0.0.1)",
    )
    parser.add_argument(
        "--username", default="admin", help="Couchbase username (Default: admin)"
    )
    parser.add_argument(
        "--password",
        default="admin1234",
        help="Couchbase password (Default: admin1234)",
    )
    parser.add_argument(
        "--port", type=int, default=8091, help="Couchbase admin port (Default: 8091)"
    )
    parser.add_argument(
        "--output-dir",
        default="./bench-results",
        help="Directory to write timestamped JSON results file to (Default: ./bench-results)",
    )
    parser.add_argument(
        "--loglevel",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
        help="Logging level (Default: INFO)",
    )

    args = parser.parse_args()

    log_level = getattr(logging, args.loglevel.upper(), logging.INFO)
    setup_logging("auditel", level=log_level)

    config = AppConfig.default()

    # Allow overriding Couchbase connection from CLI or environment for host usage
    host = args.host or os.environ.get("COUCHBASE_HOST")
    username = args.username or os.environ.get("COUCHBASE_USERNAME")
    password = args.password or os.environ.get("COUCHBASE_PASSWORD")
    port_env = os.environ.get("COUCHBASE_ADMIN_PORT")
    port = args.port or (int(port_env) if port_env else None)

    if host or username or password or port:
        # Build a CouchbaseConfig that overrides defaults
        cb = config.couchbase
        cb = CouchbaseConfig(
            host=host or cb.host,
            username=username or cb.username,
            password=password or cb.password,
            port=port or cb.port,
        )
        config.couchbase = cb

    if not os.environ.get("DOCKER_HEALTHCHECK"):
        config.docker_environment = False

    bench = Benchmarker(config)

    results = bench.run_all_benchmarks(
        warmup=args.warmup, runs=args.runs, concurrency=args.concurrency
    )

    os.makedirs(args.output_dir, exist_ok=True)
    timestamp = time.strftime("%Y%m%dT%H%M%S")
    filename = f"bench_results_{timestamp}.json"
    out_path = os.path.join(args.output_dir, filename)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=4)
    print(f"✅ Bench results written to: {out_path}")


if __name__ == "__main__":
    main()
