"""
ingestion/platforms/reddit.py

Reddit implementation of PlatformIngester using asyncpraw.
Fetches posts from relevant subreddits for a given topic.

Fetch strategy:
    1. Search r/all for the topic — captures cross-community signal
    2. Fetch top posts per result subreddit — captures community-specific depth
    3. Deduplicate by post ID before returning

Engagement mapping:
    replies  → submission.num_comments
    upvotes  → submission.score (upvotes - downvotes, Reddit's public metric)
    views    → None (Reddit does not expose view counts via API)

Author handle:
    submission.author.name — may be None if account deleted.
    Deleted author posts are skipped — they produce no Creator node.

Post ID:
    Prefixed as "reddit::{submission.id}" for global uniqueness across platforms.
"""

from __future__ import annotations

import asyncio
import logging
import re
from datetime import datetime, timezone

import asyncpraw
import asyncpraw.models

from ingestion.base import IngestionError, PlatformIngester
from ingestion.models import EngagementSignals, Post

logger = logging.getLogger(__name__)

# Reddit enforces 60 requests/minute for OAuth clients
# We stay conservative — pipeline will run multiple topics concurrently
_RATE_LIMIT_SLEEP_SECONDS = 1.0

# Subreddits to exclude from community signal — too generic to be meaningful
_EXCLUDED_SUBREDDITS = frozenset({"all", "popular", "home"})

# Max subreddits to deep-fetch after initial r/all search
_MAX_SUBREDDIT_DEPTH = 5

# Strip Reddit markdown and URLs before storing text
_URL_PATTERN = re.compile(r"https?://\S+|www\.\S+")
_MARKDOWN_PATTERN = re.compile(r"\[([^\]]+)\]\([^)]+\)")  # [text](url) → text


def _clean_text(text: str) -> str:
    text = _MARKDOWN_PATTERN.sub(r"\1", text)
    text = _URL_PATTERN.sub("", text)
    return text.strip()


class RedditIngester(PlatformIngester):
    """
    Fetches Reddit posts for a topic using asyncpraw.

    Instantiate with credentials from environment — never hardcode.
    Use as an async context manager or call close() explicitly.

    Example:
        ingester = RedditIngester(
            client_id=settings.REDDIT_CLIENT_ID,
            client_secret=settings.REDDIT_CLIENT_SECRET,
            user_agent=settings.REDDIT_USER_AGENT,
        )
        posts = await ingester.fetch_posts(topic="machine learning", limit=100)
        await ingester.close()
    """

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        user_agent: str,
    ) -> None:
        self._client_id = client_id
        self._client_secret = client_secret
        self._user_agent = user_agent
        self._reddit: asyncpraw.Reddit | None = None

    def _get_client(self) -> asyncpraw.Reddit:
        if self._reddit is None:
            self._reddit = asyncpraw.Reddit(
                client_id=self._client_id,
                client_secret=self._client_secret,
                user_agent=self._user_agent,
            )
        return self._reddit

    async def fetch_posts(self, topic: str, limit: int) -> list[Post]:
        """
        Fetch posts relevant to topic from Reddit.

        Strategy:
            - Search r/all with topic as query, time_filter="month"
            - Collect unique subreddits from results
            - Fetch top posts from top _MAX_SUBREDDIT_DEPTH subreddits
            - Deduplicate, clean, and return as Post objects

        Args:
            topic:  Canonical topic label. Used directly as search query.
            limit:  Target number of posts. Actual count may be lower.

        Returns:
            List of Post objects. Empty list if Reddit returns no results.

        Raises:
            IngestionError: On auth failure, network error, or API rejection.
        """
        reddit = self._get_client()
        seen_ids: set[str] = set()
        posts: list[Post] = []

        try:
            # Phase 1: Search r/all for topic signal
            subreddits_seen: dict[str, int] = {}  # subreddit → post count

            logger.info(f"[RedditIngester] Searching r/all for topic='{topic}' limit={limit}")

            async for submission in reddit.subreddit("all").search(
                query=topic,
                sort="relevance",
                time_filter="month",
                limit=limit,
            ):
                post = await self._submission_to_post(submission, topic)
                if post is None:
                    continue
                if post.id in seen_ids:
                    continue

                seen_ids.add(post.id)
                posts.append(post)

                sub_name = submission.subreddit.display_name.lower()
                if sub_name not in _EXCLUDED_SUBREDDITS:
                    subreddits_seen[sub_name] = subreddits_seen.get(sub_name, 0) + 1

                await asyncio.sleep(_RATE_LIMIT_SLEEP_SECONDS)

            # Phase 2: Deep-fetch top subreddits for community-specific signal
            top_subreddits = sorted(
                subreddits_seen, key=subreddits_seen.get, reverse=True
            )[:_MAX_SUBREDDIT_DEPTH]

            per_subreddit_limit = max(10, limit // max(len(top_subreddits), 1))

            for sub_name in top_subreddits:
                if len(posts) >= limit:
                    break

                logger.info(f"[RedditIngester] Deep-fetching r/{sub_name} limit={per_subreddit_limit}")

                try:
                    subreddit = await reddit.subreddit(sub_name)
                    async for submission in subreddit.top(
                        time_filter="month",
                        limit=per_subreddit_limit,
                    ):
                        if len(posts) >= limit:
                            break

                        post = await self._submission_to_post(submission, topic)
                        if post is None or post.id in seen_ids:
                            continue

                        seen_ids.add(post.id)
                        posts.append(post)
                        await asyncio.sleep(_RATE_LIMIT_SLEEP_SECONDS)

                except Exception as sub_err:
                    # A single subreddit failure should not abort the full fetch
                    logger.warning(f"[RedditIngester] Failed to fetch r/{sub_name}: {sub_err}")
                    continue

        except asyncpraw.exceptions.PRAWException as e:
            raise IngestionError(f"Reddit API error for topic='{topic}': {e}") from e
        except Exception as e:
            raise IngestionError(f"Unexpected error during Reddit ingestion: {e}") from e

        logger.info(f"[RedditIngester] Fetched {len(posts)} posts for topic='{topic}'")
        return posts

    async def _submission_to_post(
        self,
        submission: asyncpraw.models.Submission,
        topic: str,
    ) -> Post | None:
        """
        Convert an asyncpraw Submission to a Post.
        Returns None if the submission should be skipped.

        Skip conditions:
            - Deleted or None author
            - Empty or whitespace-only text after cleaning
            - Removed posts (selftext == "[removed]")
        """
        try:
            # Author check — deleted accounts produce no Creator node
            if submission.author is None:
                return None

            await submission.author.load()
            author_handle = submission.author.name
            if not author_handle:
                return None

            # Text extraction — prefer selftext for self-posts, title as fallback
            raw_text = ""
            if submission.is_self and submission.selftext:
                if submission.selftext in ("[removed]", "[deleted]"):
                    return None
                raw_text = f"{submission.title}\n\n{submission.selftext}"
            else:
                raw_text = submission.title

            text = _clean_text(raw_text)
            if not text:
                return None

            return Post(
                id=f"reddit::{submission.id}",
                author_handle=author_handle,
                text=text,
                created_at=datetime.fromtimestamp(submission.created_utc, tz=timezone.utc),
                engagement=EngagementSignals(
                    replies=submission.num_comments,
                    upvotes=max(submission.score, 0),  # score can be negative on Reddit
                    views=None,
                ),
                source_platform="reddit",
                source_community=submission.subreddit.display_name.lower(),
                language=None,  # langdetect runs in NLP enrichment task
                metadata={
                    "subreddit_id": submission.subreddit_id,
                    "permalink": submission.permalink,
                    "upvote_ratio": submission.upvote_ratio,
                    "flair": submission.link_flair_text,
                    "is_self": submission.is_self,
                    "over_18": submission.over_18,
                },
            )

        except Exception as e:
            logger.warning(f"[RedditIngester] Skipping submission {getattr(submission, 'id', '?')}: {e}")
            return None

    async def close(self) -> None:
        if self._reddit is not None:
            await self._reddit.close()
            self._reddit = None
            logger.info("[RedditIngester] asyncpraw session closed")

    async def __aenter__(self) -> RedditIngester:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()