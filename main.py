#!/usr/bin/env python3
"""Main entry point for the Auditel Couchbase import application.
This file also runs the benchmarker at the end of the import flow.
"""

import asyncio
import json
import os
import sys
import time
from pathlib import Path

# Add src directory to Python path, so we can run this file directly
# retaining logger configuration from app.py
src_path = Path(__file__).parent / "src"
sys.path.insert(0, str(src_path))

from auditel.app import AuditelApp  # type: ignore # noqa: E402
from auditel.benchmark.benchmarker import Benchmarker  # type: ignore # noqa: E402


async def main():
    """Main entry point."""
    app = AuditelApp()

    try:
        await app.run()

        warmup = int(os.environ.get("BENCH_WARMUP", "2"))
        runs = int(os.environ.get("BENCH_RUNS", "5"))
        concurrency = int(os.environ.get("BENCH_CONCURRENCY", "1"))

        bench = Benchmarker(app.config)
        results = bench.run_all_benchmarks(
            warmup=warmup, runs=runs, concurrency=concurrency
        )

        bench_output_dir = os.environ.get("BENCH_OUTPUT_DIR", "/app/bench-results")

        try:
            await asyncio.to_thread(os.makedirs, bench_output_dir, exist_ok=True)
            timestamp = time.strftime("%Y%m%dT%H%M%S")
            filename = f"bench_results_{timestamp}.json"
            out_path = os.path.join(bench_output_dir, filename)

            def _write_file(path, data):
                with open(path, "w", encoding="utf-8") as f:
                    json.dump(data, f, indent=4)

            await asyncio.to_thread(_write_file, out_path, results)
            print(f"✅ Benchmark results written to: {out_path}")
        except Exception as e:
            print(f"⚠️ Failed to write benchmark results to {bench_output_dir}: {e}")
            print(json.dumps(results, indent=4))

    except KeyboardInterrupt:
        print("\n🛑 Import interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"💥 Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
