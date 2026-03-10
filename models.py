"""
ingestion/models.py

Platform-agnostic data contract between ingesters and the downstream pipeline.
Nothing below this layer should know which platform produced a Post.

Rules:
- No platform-specific fields on Post or EngagementSignals
- Platform-specific overflow goes into metadata dict
- metadata is never read by NLP, scoring, or graph layers
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime


@dataclass
class EngagementSignals:
    """
    Platform-agnostic engagement primitives.

    Mapping:
        Reddit  → replies=num_comments, upvotes=score, views=None
        X       → replies=reply_count, upvotes=like_count, views=impression_count
    """
    replies: int
    upvotes: int
    views: int | None = None  # Not all platforms expose this — None is valid, not missing


@dataclass
class Post:
    """
    Canonical post contract. Produced by any PlatformIngester.
    Consumed by NLP enrichment, scoring engine, and graph writer.

    Fields:
        id                  Globally unique post identifier (platform-prefixed recommended)
                            e.g. "reddit::abc123", "twitter::xyz789"
        author_handle       Platform username — becomes Creator.handle in Neo4j
        text                Full post body. Preprocessed to strip URLs/markdown upstream.
        created_at          UTC datetime of post creation
        engagement          Platform-agnostic engagement signals
        source_platform     Lowercase platform name: "reddit", "twitter"
        source_community    Subreddit name for Reddit, list/space identifier for X
                            Used for subreddit alignment scoring at relevance layer
        language            BCP-47 language tag if detected pre-ingest, else None
                            NLP layer runs langdetect/lingua-py regardless
        metadata            Platform-specific overflow. Never read by pipeline.
                            Safe to store for debugging and future platform-specific features.
    """
    id: str
    author_handle: str
    text: str
    created_at: datetime
    engagement: EngagementSignals
    source_platform: str
    source_community: str
    language: str | None = None
    metadata: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.id:
            raise ValueError("Post.id must not be empty")
        if not self.author_handle:
            raise ValueError("Post.author_handle must not be empty")
        if not self.text or not self.text.strip():
            raise ValueError("Post.text must not be empty or whitespace-only")
        if not self.source_platform:
            raise ValueError("Post.source_platform must not be empty")
        if not self.source_community:
            raise ValueError("Post.source_community must not be empty")
        if self.engagement.replies < 0 or self.engagement.upvotes < 0:
            raise ValueError("Engagement signals must be non-negative")