"""All backend settings, read once from the environment."""

import os

MONGODB_URI = os.getenv("MONGODB_URI", "mongodb://mongodb:27017/?directConnection=true")
MONGODB_DB = os.getenv("MONGODB_DB", "news_rag")
MONGODB_COLLECTION = os.getenv("MONGODB_COLLECTION", "articles")
VECTOR_INDEX_NAME = os.getenv("VECTOR_INDEX_NAME", "vector_index")

EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL", "BAAI/bge-small-en-v1.5")
EMBEDDING_DIMENSIONS = 384

# Cosine similarity (-1..1) below which retrieved articles are ignored.
MIN_COSINE_SIMILARITY = float(os.getenv("MIN_COSINE_SIMILARITY", "0.56"))

# Articles older than this are deleted from MongoDB (TTL index).
MAX_ARTICLE_AGE_HOURS = float(os.getenv("MAX_ARTICLE_AGE_HOURS", "24"))

OPENAI_BASE_URL = os.getenv("OPENAI_BASE_URL", "https://api.openai.com/v1")
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "sk-placeholder")
OPENAI_MODEL = os.getenv("OPENAI_MODEL", "gpt-4o-mini")
