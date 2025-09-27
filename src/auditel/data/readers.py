"""CSV reading utilities."""

import csv
from typing import Any, Dict, Iterator, List

from ..config.settings import ImportConfig


class CSVReader:
    """CSV file reading utility with chunking support."""

    def __init__(self, config: ImportConfig):
        """
        Initialize CSV reader.

        Args:
            config: Import configuration
        """
        self.config = config

    def count_rows(self, file_path: str) -> int:
        """
        Count total rows in CSV file (excluding header).

        Args:
            file_path: Path to CSV file

        Returns:
            Number of data rows
        """
        with open(file_path, encoding=self.config.csv_encoding) as f:
            return sum(1 for _ in f) - 1  # Subtract header

    def read_chunks(self, file_path: str) -> Iterator[List[Dict[str, Any]]]:
        """
        Read CSV file in chunks.

        Args:
            file_path: Path to CSV file

        Yields:
            Chunks of CSV rows as dictionaries
        """
        with open(file_path, newline="", encoding=self.config.csv_encoding) as f:
            reader = csv.DictReader(f, delimiter=self.config.csv_delimiter)
            chunk = []

            for row in reader:
                chunk.append(row)
                if len(chunk) >= self.config.chunk_size:
                    yield chunk
                    chunk = []

            if chunk:  # Yield remaining rows
                yield chunk

    def read_all(self, file_path: str) -> List[Dict[str, Any]]:
        """
        Read entire CSV file into memory.

        Args:
            file_path: Path to CSV file

        Returns:
            List of all rows as dictionaries
        """
        with open(file_path, newline="", encoding=self.config.csv_encoding) as f:
            reader = csv.DictReader(f, delimiter=self.config.csv_delimiter)
            return list(reader)
