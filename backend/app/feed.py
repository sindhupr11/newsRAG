"""Read-only queries behind the dashboard's news feed."""

import re
from datetime import datetime, timezone

from app.db import articles
from app.models import FeedArticle, FeedPage, SourceCount

FEED_SNIPPET_CHARS = 220


def _now_iso() -> str:
    # Same format the producer writes (UTC, second precision), so plain string
    # comparison on `published_at` orders correctly.
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _feed_filter(source: str | None, query: str | None) -> dict:
    # Some feeds date items in the future (e.g. scheduled sports fixtures);
    # keep those out of a "latest news" list.
    conditions: list[dict] = [{"published_at": {"$lte": _now_iso()}}]
    if source:
        conditions.append({"source": source})
    if query:
        pattern = {"$regex": re.escape(query.strip()), "$options": "i"}
        conditions.append({"$or": [{"title": pattern}, {"text": pattern}]})
    return {"$and": conditions}


async def latest_articles(limit: int, offset: int, source: str | None, query: str | None) -> FeedPage:
    match = _feed_filter(source, query)
    pipeline = [
        {"$match": match},
        {"$sort": {"published_at": -1}},
        {"$skip": offset},
        {"$limit": limit + 1},  # one extra tells us whether there is another page
        {
            "$project": {
                "title": 1, "url": 1, "source": 1, "published_at": 1, "indexed_at": 1, "first_seen_at": 1,
                "snippet": {"$substrCP": [{"$ifNull": ["$text", ""]}, 0, FEED_SNIPPET_CHARS]},
            }
        },
    ]
    docs = await articles.aggregate(pipeline).to_list(length=limit + 1)
    return FeedPage(
        articles=[
            FeedArticle(
                id=str(doc["_id"]),
                title=doc.get("title") or "Untitled",
                url=doc.get("url", ""),
                source=doc.get("source") or "Unknown",
                published_at=doc.get("published_at", ""),
                indexed_at=doc.get("indexed_at"),
                first_seen_at=doc.get("first_seen_at"),
                snippet=doc.get("snippet", ""),
            )
            for doc in docs[:limit]
        ],
        has_more=len(docs) > limit,
    )


async def sources() -> list[SourceCount]:
    pipeline = [
        {"$group": {"_id": "$source", "count": {"$sum": 1}}},
        {"$sort": {"count": -1, "_id": 1}},
    ]
    return [
        SourceCount(name=doc["_id"] or "Unknown", count=doc["count"])
        async for doc in articles.aggregate(pipeline)
    ]


async def last_indexed_at() -> str | None:
    doc = await articles.find_one(
        {"indexed_at": {"$exists": True}}, {"indexed_at": 1}, sort=[("indexed_at", -1)]
    )
    return doc["indexed_at"] if doc else None
