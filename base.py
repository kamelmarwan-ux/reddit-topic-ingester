"""
ingestion/base.py

Abstract base class for all platform ingesters.
The graph pipeline calls fetch_posts() only — it never knows what's below.

Contract:
- fetch_posts must return Post objects conforming to ingestion/models.py
- Implementations handle all platform-specific auth, rate limiting, pagination
- Exceptions must be raised as IngestionError — never swallowed silently
- fetch_posts is async — implementations must be non-blocking

Adding a new platform:
1. Create ingestion/platforms/<platform>.py
2. Subclass PlatformIngester
3. Implement fetch_posts
4. Register in ingestion/factory.py
Nothing else in the pipeline changes.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from ingestion.models import Post


class IngestionError(Exception):
    """
    Raised by any PlatformIngester when fetching fails unrecoverably.
    Celery task catches this and marks the job as failed with reason.

    Subclass for platform-specific error semantics if needed:
        class RedditRateLimitError(IngestionError): ...
        class TwitterAuthError(IngestionError): ...
    """
    pass


class PlatformIngester(ABC):
    """
    Platform-agnostic ingester interface.

    All ingesters must:
    - Implement fetch_posts
    - Return only Post objects (ingestion/models.py)
    - Raise IngestionError on unrecoverable failure
    - Handle their own auth and session lifecycle
    """

    @abstractmethod
    async def fetch_posts(self, topic: str, limit: int) -> list[Post]:
        """
        Fetch posts relevant to a topic from the platform.

        Args:
            topic:  Canonical topic label (already normalized upstream).
                    Ingester uses this as a search query — no normalization needed here.
            limit:  Maximum number of posts to return.
                    Implementations may return fewer if the platform yields fewer.

        Returns:
            List of Post objects. May be empty if no results found.
            Must never return None.

        Raises:
            IngestionError: On auth failure, rate limit exhaustion, or API unavailability.
        """
        ...

    @abstractmethod
    async def close(self) -> None:
        """
        Cleanly close any open sessions, connections, or clients.
        Called by Celery task on completion or failure.
        """
        ...