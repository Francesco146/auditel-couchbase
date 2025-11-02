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
from auditel.database.connection import CouchbaseConnection  # type: ignore # noqa: E402
from auditel.database.index_manager import IndexManager  # type: ignore # noqa: E402
from auditel.utils.logging import setup_logging  # type: ignore # noqa: E402


def _parse_args():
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
    parser.add_argument(
        "--wait-for-indexes",
        action="store_true",
        default=False,
        help="Wait for indexes to be online before benchmarking (Default: False)",
    )
    parser.add_argument(
        "--no-wait-for-indexes",
        dest="wait_for_indexes",
        action="store_false",
        help="Don't wait for indexes (useful for benchmarking without indexes)",
    )
    parser.add_argument(
        "--check-index-state",
        action="store_true",
        default=True,
        help="Check and warn about index state before running (Default: True)",
    )
    return parser.parse_args()


def _build_config_from_args(args: argparse.Namespace) -> AppConfig:
    config = AppConfig.default()

    # Allow overriding Couchbase connection from CLI or environment for host usage
    host = args.host or os.environ.get("COUCHBASE_HOST")
    username = args.username or os.environ.get("COUCHBASE_USERNAME")
    password = args.password or os.environ.get("COUCHBASE_PASSWORD")
    port_env = os.environ.get("COUCHBASE_ADMIN_PORT")
    port = args.port or (int(port_env) if port_env else None)

    if host or username or password or port:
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

    return config


def _check_index_state_if_requested(config: AppConfig, args: argparse.Namespace, logger: logging.Logger) -> None:
    if not args.check_index_state:
        return

    connection = None
    try:
        connection = CouchbaseConnection(config.couchbase)
        index_manager = IndexManager(connection)
        indexes_built = index_manager.are_all_indexes_built()

        if args.wait_for_indexes and not indexes_built:
            logger.warning(
                "⚠️ Not all indexes are built yet. Benchmarks will wait for indexes."
            )
        elif not args.wait_for_indexes and indexes_built:
            logger.warning(
                "⚠️ Indexes are already built! Benchmarking without --wait-for-indexes "
                "will still use existing indexes."
            )
            logger.warning(
                "⚠️ For true 'no indexes' benchmarks, flush buckets or drop indexes first."
            )
        elif args.wait_for_indexes and indexes_built:
            logger.info("✅ All indexes are built and ready")
        else:
            logger.info("ℹ️ Running benchmarks without waiting for indexes")
    except Exception as e:
        logger.warning(f"⚠️ Could not check index state: {e}")
        logger.warning("⚠️ Continuing with benchmarks anyway...")
    finally:
        if connection:
            try:
                connection.close()
            except Exception:
                pass


def _run_benchmarks_and_save(config: AppConfig, args: argparse.Namespace, logger: logging.Logger) -> None:
    bench = Benchmarker(config)
    logger.info(
        f"🏁 Running benchmarks (warmup={args.warmup}, runs={args.runs}, "
        f"concurrency={args.concurrency}, wait_for_indexes={args.wait_for_indexes})"
    )
    results = bench.run_all_benchmarks(
        warmup=args.warmup,
        runs=args.runs,
        concurrency=args.concurrency,
        wait_for_indexes=args.wait_for_indexes,
    )

    os.makedirs(args.output_dir, exist_ok=True)
    timestamp = time.strftime("%Y%m%dT%H%M%S")
    prefix = "no_indexes_" if not args.wait_for_indexes else "with_indexes_"
    filename = f"{prefix}bench_results_{timestamp}.json"
    out_path = os.path.join(args.output_dir, filename)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=4)
    print(f"✅ Bench results written to: {out_path}")


def main():
    args = _parse_args()

    log_level = getattr(logging, args.loglevel.upper(), logging.INFO)
    setup_logging("auditel", level=log_level)

    config = _build_config_from_args(args)

    logger = logging.getLogger(__name__)

    _check_index_state_if_requested(config, args, logger)

    try:
        _run_benchmarks_and_save(config, args, logger)
    except Exception as e:
        logger.error(f"❌ Benchmark failed: {e}")
        logger.warning("⚠️ Partial results may not be saved")
        sys.exit(1)


if __name__ == "__main__":
    main()
