"""MongoDB connection and index setup."""

import asyncio
import logging

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorCollection
from pymongo.errors import CollectionInvalid

from app import config

log = logging.getLogger("db")

INDEX_SETUP_RETRY_SECONDS = 5
TTL_INDEX_NAME = "published_date_ttl"

VECTOR_INDEX = {
    "name": config.VECTOR_INDEX_NAME,
    "type": "vectorSearch",
    "definition": {
        "fields": [
            {
                "type": "vector",
                "path": "embedding",
                "numDimensions": config.EMBEDDING_DIMENSIONS,
                "similarity": "cosine",
            }
        ]
    },
}

client = AsyncIOMotorClient(config.MONGODB_URI)
articles: AsyncIOMotorCollection = client[config.MONGODB_DB][config.MONGODB_COLLECTION]


async def _create_indexes_once() -> None:
    db = articles.database

    # A search index can only be created on a collection that exists, and the
    # backend usually starts before Flink has written the first article.
    try:
        await db.create_collection(config.MONGODB_COLLECTION)
        log.info("Created collection '%s'", config.MONGODB_COLLECTION)
    except CollectionInvalid:
        pass  # already exists

    await articles.create_index([("published_at", -1)])
    await articles.create_index([("indexed_at", -1)])
    await _ensure_ttl_index()

    existing = await articles.list_search_indexes().to_list(length=None)
    if any(index["name"] == config.VECTOR_INDEX_NAME for index in existing):
        log.info("Vector index '%s' already exists", config.VECTOR_INDEX_NAME)
        return

    await articles.create_search_index(model=VECTOR_INDEX)
    log.info("Requested vector index '%s'", config.VECTOR_INDEX_NAME)


async def _ensure_ttl_index() -> None:
    """Expire articles MAX_ARTICLE_AGE_HOURS after publication; update the index if that changed."""
    seconds = int(config.MAX_ARTICLE_AGE_HOURS * 3600)
    existing = await articles.index_information()

    if TTL_INDEX_NAME not in existing:
        await articles.create_index("published_date", name=TTL_INDEX_NAME, expireAfterSeconds=seconds)
        log.info("Created TTL index: articles expire %.0fh after publication", config.MAX_ARTICLE_AGE_HOURS)
    elif existing[TTL_INDEX_NAME].get("expireAfterSeconds") != seconds:
        await articles.database.command(
            "collMod", config.MONGODB_COLLECTION,
            index={"name": TTL_INDEX_NAME, "expireAfterSeconds": seconds},
        )
        log.info("Updated TTL index: articles expire %.0fh after publication", config.MAX_ARTICLE_AGE_HOURS)


async def ensure_indexes() -> None:
    """Create the collection and its indexes, retrying until the search engine is ready."""
    while True:
        try:
            await _create_indexes_once()
            return
        except Exception as e:
            log.warning("Vector index setup failed (%s); retrying in %ds", e, INDEX_SETUP_RETRY_SECONDS)
            await asyncio.sleep(INDEX_SETUP_RETRY_SECONDS)
