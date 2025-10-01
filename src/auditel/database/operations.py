"""Document operations for Couchbase collections."""

import asyncio
import logging
from typing import Any, Dict, List, Optional, Tuple

from acouchbase.collection import Collection as AsyncCollection
from couchbase.collection import Collection
from couchbase.exceptions import AmbiguousTimeoutException

from ..utils.progress import ServerAsyncTqdm


class DocumentOperations:
    """Handles document operations for Couchbase collections."""

    def __init__(self):
        """Initialize document operations."""
        self.logger = logging.getLogger(__name__)

    async def bulk_upsert_batch(
        self,
        collection: AsyncCollection,
        documents: List[Tuple[str, Dict[str, Any]]],
        progress_bar: ServerAsyncTqdm,
    ) -> None:
        """
        Perform bulk upsert of a batch of documents.

        Args:
            collection: Async collection to insert into
            documents: List of (key, document) tuples
            progress_bar: Progress bar to update
        """
        tasks = []
        for key, doc in documents:
            tasks.append(collection.upsert(key, doc))

        try:
            await asyncio.gather(*tasks, return_exceptions=True)
            progress_bar.update(len(documents))
        except Exception as e:
            self.logger.error(f"❌ Error in bulk upsert batch: {e}")
            # Fallback to individual operations
            error_count = 0
            for key, doc in documents:
                try:
                    await collection.upsert(key, doc)
                except AmbiguousTimeoutException:
                    pass
                except Exception as individual_error:
                    error_count += 1
                    if error_count <= 5:
                        self.logger.error(
                            f"❌ Error upserting document {key}: {individual_error}"
                        )
            progress_bar.update(len(documents))

    def get_document(
        self, collection: Collection, key: str, default: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        Get a document from collection with optional default.

        Args:
            collection: Sync collection to query
            key: Document key
            default: Default value if document not found

        Returns:
            Document content or default value
        """
        try:
            return collection.get(key).content_as[dict]
        except Exception as e:
            if default is not None:
                self.logger.warning(f"⚠️ Error getting document {key}: {e}")
                return default
            raise

    def document_exists(self, collection: Collection, key: str) -> bool:
        """
        Check if a document exists in collection.

        Args:
            collection: Sync collection to check
            key: Document key

        Returns:
            True if document exists, False otherwise
        """
        try:
            collection.get(key)
            return True
        except Exception:
            return False
