"""Benchmarker implementation for the three core queries.

Features:
- Wait for indexes to be online before benchmarking (uses IndexManager)
- Warmup runs
- Multiple timed runs with optional concurrency
- Full materialization of query results to measure fetch time
- Aggregated metrics (min, max, mean, median, p95, stddev)
"""

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from statistics import mean, median, pstdev
from typing import Dict, List, Optional

from couchbase.exceptions import AmbiguousTimeoutException

from ..config.settings import AppConfig
from ..database.connection import CouchbaseConnection
from ..database.index_manager import IndexManager


class Benchmarker:
    """Run benchmarks for prepared N1QL queries against Couchbase.

    Usage: create an instance with an AppConfig (or default), then call
    `run_benchmarks()` or `run_query()` for ad-hoc queries.
    """

    # Queries taken from README.md
    QUERIES = {
        "q1_efficient": {
            "description": "Q1 efficient - only returns ids",
            "statement": """
SELECT vl.id
FROM viewing_logs vl
WHERE vl.program.pid = 109428
    AND vl.group_id IN (
        SELECT RAW vl2.group_id
        FROM viewing_logs vl2
        WHERE vl2.program.pid = 109428
        GROUP BY vl2.group_id
        HAVING COUNT(*) >= 3
    );
""",
        },
        "q1_full": {
            "description": "Q1 less efficient - returns full documents",
            "statement": """
SELECT ARRAY_AGG(vl) AS logs
FROM viewing_logs vl
WHERE vl.program.pid = 109428
GROUP BY vl.group_id
HAVING COUNT(*) >= 3;
""",
        },
        "q2": {
            "description": "Q2 - most viewed channel in 2002",
            "statement": """
SELECT ARRAY_AGG(canali_piu_visti.canale) AS canale,
       canali_piu_visti.numero_visioni
FROM (
    SELECT vl.channel AS canale,
           COUNT(*) AS numero_visioni
    FROM viewing_logs vl
    WHERE vl.starttime >= "2002-01-01 00:00:00"
        AND vl.endtime <= "2002-12-31 23:59:59"
    GROUP BY vl.channel) canali_piu_visti
GROUP BY canali_piu_visti.numero_visioni
ORDER BY numero_visioni DESC
LIMIT 1;
""",
        },
        "q3": {
            "description": "Q3 - users who never watched sports 2000-2008",
            "statement": """
SELECT u AS utente
FROM users u
WHERE u.user_id NOT IN (
    SELECT RAW vl.user_id
    FROM viewing_logs vl
    WHERE vl.program.genre = "sport"
        AND vl.starttime >= "2000-01-01 00:00:00"
        AND vl.endtime <= "2008-01-01 00:00:00" );
""",
        },
    }

    def __init__(self, config: Optional[AppConfig] = None, query_timeout_seconds: int = 300):
        self.config = config or AppConfig.default()
        self.logger = logging.getLogger(__name__)
        self.connection = CouchbaseConnection(self.config.couchbase)
        self.index_manager = IndexManager(self.connection)
        self.query_timeout_seconds = query_timeout_seconds

    def wait_for_indexes(self, index_names: List[str], timeout: int = 60 * 35) -> bool:
        """Wait (default 35 minutes) for given index names to be in `online` state.

        Returns True if all are online within timeout, False otherwise.
        """
        self.logger.info("Benchmarker: waiting for required indexes to be online...")

        start = time.time()
        remaining = set(index_names)
        while remaining and (time.time() - start) < timeout:
            for idx in remaining.copy():
                bucket = self.index_manager._get_bucket_for_index(idx)
                if bucket and self.index_manager.check_index_exists_and_built(
                    idx, bucket
                ):
                    remaining.remove(idx)
                    self.logger.info(f"Index {idx} is online")
            if remaining:
                time.sleep(2)

        if remaining:
            self.logger.warning(
                f"Some indexes did not become online in time: {remaining}"
            )
            return False
        return True

    def _execute_query(self, statement: str) -> List[dict]:
        """Execute N1QL and materialize all rows.

        This ensures we measure both query execution and fetch time.
        """
        # Run query with custom timeout
        from datetime import timedelta

        from couchbase.options import QueryOptions as CouchbaseQueryOptions

        try:
            result = self.connection.sync_cluster.query(
                statement,
                CouchbaseQueryOptions(timeout=timedelta(seconds=self.query_timeout_seconds))  # type: ignore[reportArgumentType]
            )
        except AmbiguousTimeoutException:
            result = []
        rows = list(result)
        return rows

    def _run_warmup(self, stmt: str, name: str, warmup: int) -> None:
        """Execute warmup runs for a query."""
        self.logger.info(f"Warmup: running {warmup} warmup runs for {name}")
        for _ in range(warmup):
            try:
                _ = self._execute_query(stmt)
            except AmbiguousTimeoutException:
                pass
            except Exception as e:
                self.logger.warning(f"Warmup run failed for {name}: {e}")

    def _run_sequential(
        self, stmt: str, runs: int, name: str
    ) -> tuple[List[float], List[int]]:
        """Run queries sequentially and collect timings."""
        timings: List[float] = []
        row_counts: List[int] = []

        def _single_run(_) -> Dict:
            s = time.perf_counter()
            try:
                rows = self._execute_query(stmt)
            except AmbiguousTimeoutException:
                rows = []
            elapsed = time.perf_counter() - s
            return {"elapsed": elapsed, "rows": len(rows)}

        for i in range(runs):
            try:
                res = _single_run(i)
                timings.append(res["elapsed"])
                row_counts.append(res["rows"])
            except Exception as e:
                self.logger.error(f"Run {i} failed for {name}: {e}")

        return timings, row_counts

    def _run_parallel(
        self, stmt: str, runs: int, concurrency: int, name: str
    ) -> tuple[List[float], List[int]]:
        """Run queries in parallel and collect timings."""
        timings: List[float] = []
        row_counts: List[int] = []

        def _single_run(_) -> Dict:
            s = time.perf_counter()
            try:
                rows = self._execute_query(stmt)
            except AmbiguousTimeoutException:
                rows = []
            elapsed = time.perf_counter() - s
            return {"elapsed": elapsed, "rows": len(rows)}

        with ThreadPoolExecutor(max_workers=concurrency) as ex:
            futures = [ex.submit(_single_run, i) for i in range(runs)]
            for fut in as_completed(futures):
                try:
                    res = fut.result()
                    timings.append(res["elapsed"])
                    row_counts.append(res["rows"])
                except Exception as e:
                    self.logger.error(f"Parallel run failed for {name}: {e}")

        return timings, row_counts

    def run_query(
        self,
        name: str,
        warmup: int = 1,
        runs: int = 5,
        concurrency: int = 1,
    ) -> Dict:
        """Run a named query with warmup/runs and concurrency.

        Returns a dict with timing metrics and some sample result stats.
        """
        if name not in self.QUERIES:
            raise ValueError(f"Unknown query name: {name}")

        stmt = self.QUERIES[name]["statement"]

        self._run_warmup(stmt, name, warmup)

        self.logger.info(
            f"Benchmark: running {runs} runs (concurrency={concurrency}) for {name}"
        )

        if concurrency == 1:
            timings, row_counts = self._run_sequential(stmt, runs, name)
        else:
            timings, row_counts = self._run_parallel(stmt, runs, concurrency, name)

        # Compute metrics
        metrics = self._compute_metrics(timings)
        sample = {
            "rows_mean": mean(row_counts) if row_counts else 0,
            "runs": len(timings),
        }

        return {
            "query": name,
            "description": self.QUERIES[name]["description"],
            "metrics": metrics,
            "sample": sample,
        }

    def _compute_metrics(self, timings: List[float]) -> Dict:
        if not timings:
            return {}
        timings_sorted = sorted(timings)
        return {
            "runs": len(timings),
            "min": timings_sorted[0],
            "max": timings_sorted[-1],
            "mean": mean(timings_sorted),
            "median": median(timings_sorted),
            "p95": timings_sorted[int(0.95 * len(timings_sorted)) - 1]
            if len(timings_sorted) >= 1
            else timings_sorted[-1],
            "stddev": pstdev(timings_sorted) if len(timings_sorted) > 1 else 0.0,
        }

    def run_all_benchmarks(
        self, warmup: int = 1, runs: int = 5, concurrency: int = 1, wait_for_indexes: bool = True
    ) -> Dict[str, Dict]:
        """Run the full suite of prepared benchmarks.

        Args:
            warmup: Number of warmup runs
            runs: Number of timed runs
            concurrency: Parallel concurrency level
            wait_for_indexes: If True, waits for indexes to be online before running (default: True)

        Steps:
        - Optionally ensure required indexes are online (uses IndexManager.required_indexes)
        - Run each query and return metrics
        """
        if wait_for_indexes:
            index_names = [cfg.name for cfg in self.index_manager.required_indexes]
            self.wait_for_indexes(index_names)
        else:
            self.logger.info("Skipping index wait - benchmarking without indexes")

        results = {}
        for q in ["q1_efficient", "q1_full", "q2", "q3"]:
            try:
                results[q] = self.run_query(
                    q, warmup=warmup, runs=runs, concurrency=concurrency
                )
            except Exception as e:
                self.logger.error(f"Error running benchmark {q}: {e}")
                results[q] = {"error": str(e)}

        return results

    def _save_results(self, results: Dict[str, Dict], prefix: str = "") -> str:
        """Save benchmark results to JSON file.

        Args:
            results: Benchmark results dictionary
            prefix: Prefix for the output filename (e.g., "no_indexes_")

        Returns:
            Path to the saved benchmark results file
        """
        import json
        from pathlib import Path

        # Create output directory
        output_dir = Path("./bench-results")
        output_dir.mkdir(exist_ok=True)

        # Generate filename with prefix and timestamp
        timestamp = time.strftime("%Y%m%dT%H%M%S")
        filename = f"{prefix}bench_results_{timestamp}.json"
        output_path = output_dir / filename

        # Save results
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(results, f, indent=4)

        self.logger.info(f"✅ Benchmark results saved to: {output_path}")
        return str(output_path)

    def run_benchmark_without_indexes(
        self, prefix: str = "no_indexes_", warmup: int = 1, runs: int = 5, concurrency: int = 1
    ) -> tuple[float, str]:
        """Run benchmarks without indexes, with proper state checking and error handling.

        Args:
            prefix: Prefix for result files (default: "no_indexes_")
            warmup: Number of warmup runs
            runs: Number of timed runs
            concurrency: Parallel concurrency level

        Returns:
            Tuple of (time_spent_seconds, results_file_path)
        """
        self.logger.info("🏁 Checking if 'without indexes' benchmark should run...")

        # Check if indexes are already built - if so, skip this benchmark
        if self.index_manager.are_all_indexes_built():
            self.logger.info(
                "⏭️  Indexes are already built - skipping 'without indexes' benchmark"
            )
            self.logger.info(
                "ℹ️  To run true 'no indexes' benchmarks, flush buckets or drop indexes first"
            )
            raise RuntimeError("Indexes already built - skipping 'without indexes' benchmark")

        self.logger.info("🏁 Running benchmarks WITHOUT indexes...")

        start_time = time.time()
        try:
            # Use longer timeout for queries without indexes (30 minutes)
            original_timeout = self.query_timeout_seconds
            self.query_timeout_seconds = 60 * 30
            self.logger.info(f"⏱️  Query timeout set to {self.query_timeout_seconds / 60:.2f} minutes")

            results = self.run_all_benchmarks(
                warmup=warmup,
                runs=runs,
                concurrency=concurrency,
                wait_for_indexes=False
            )

            # Restore original timeout
            self.query_timeout_seconds = original_timeout

            results_path = self._save_results(results, prefix)
            elapsed = time.time() - start_time
            self.logger.info("✅ Benchmark without indexes completed successfully")
            return elapsed, results_path
        except Exception as e:
            elapsed = time.time() - start_time
            self.logger.warning(f"⚠️ Benchmark without indexes failed: {e}")
            self.logger.warning("⚠️ Continuing with workflow...")
            return elapsed, ""

    def run_benchmark_with_indexes(
        self, prefix: str = "with_indexes_", warmup: int = 1, runs: int = 5, concurrency: int = 1
    ) -> tuple[float, str]:
        """Run benchmarks with indexes, ensuring they exist first.

        Args:
            prefix: Prefix for result files (default: "with_indexes_")
            warmup: Number of warmup runs
            runs: Number of timed runs
            concurrency: Parallel concurrency level

        Returns:
            Tuple of (time_spent_seconds, results_file_path)
        """
        self.logger.info("🏁 Running benchmarks WITH indexes...")

        # Verify indexes are built
        if not self.index_manager.are_all_indexes_built():
            self.logger.warning(
                "⚠️ Not all indexes are built yet! Benchmarks may be slower than expected."
            )

        start_time = time.time()
        try:
            # Use standard timeout for queries with indexes (5 minutes)
            original_timeout = self.query_timeout_seconds
            self.query_timeout_seconds = 60 * 5
            self.logger.info(f"⏱️  Query timeout set to {self.query_timeout_seconds / 60:.2f} minutes")

            results = self.run_all_benchmarks(
                warmup=warmup,
                runs=runs,
                concurrency=concurrency,
                wait_for_indexes=True
            )

            # Restore original timeout
            self.query_timeout_seconds = original_timeout

            results_path = self._save_results(results, prefix)
            elapsed = time.time() - start_time
            self.logger.info("✅ Benchmark with indexes completed successfully")
            return elapsed, results_path
        except Exception as e:
            elapsed = time.time() - start_time
            self.logger.warning(f"⚠️ Benchmark with indexes failed: {e}")
            self.logger.warning("⚠️ Continuing with workflow...")
            return elapsed, ""
