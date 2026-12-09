"""Retrieval (MongoDB $vectorSearch) and answer generation (OpenAI-compatible LLM)."""

import logging
import re
from functools import lru_cache

from fastembed import TextEmbedding
from openai import AsyncOpenAI

from app import config
from app.db import articles
from app.models import SourceArticle

log = logging.getLogger("rag")

SNIPPET_CHARS = 300
PROJECTED_FIELDS = {"title": 1, "url": 1, "source": 1, "published_at": 1, "text": 1}

SYSTEM_PROMPT = (
    "You are a factual news assistant. Answer the user's question accurately and "
    "concisely using ONLY the provided news articles. Some articles may be unrelated "
    "to the question: ignore those. Cite only the articles you actually used, by their "
    "bracketed number, e.g. [1], [2]. If none of the articles answer the question, say "
    "you couldn't find recent news on it and cite nothing."
)
NO_SOURCES_ANSWER = "I couldn't find any recent news articles relevant to your question."

# Some models (e.g. gpt-oss) cite as 【1】 or 【1†L1-L3】 despite the prompt; normalise to [1].
MODEL_CITATION = re.compile(r"【(\d+)(?:†[^】]*)?】")
CITATION = re.compile(r"\[(\d+)\]")


@lru_cache(maxsize=1)
def embedding_model() -> TextEmbedding:
    log.info("Loading embedding model %s", config.EMBEDDING_MODEL)
    return TextEmbedding(model_name=config.EMBEDDING_MODEL)


@lru_cache(maxsize=1)
def llm_client() -> AsyncOpenAI:
    return AsyncOpenAI(base_url=config.OPENAI_BASE_URL, api_key=config.OPENAI_API_KEY)


def embed(text: str) -> list[float]:
    return next(iter(embedding_model().embed([text]))).tolist()


def to_source(doc: dict, citation: int) -> SourceArticle:
    text = doc.get("text", "")
    snippet = text if len(text) <= SNIPPET_CHARS else text[:SNIPPET_CHARS] + "..."
    return SourceArticle(
        id=str(doc["_id"]),
        title=doc.get("title") or "Untitled",
        url=doc.get("url", ""),
        source=doc.get("source") or "Unknown",
        published_at=str(doc.get("published_at", "")),
        snippet=snippet,
        score=doc.get("score"),
        citation=citation,
    )


def atlas_score_to_cosine(score: float) -> float:
    """$vectorSearch reports (1 + cosine) / 2 for cosine indexes; undo that."""
    return 2 * score - 1


async def vector_search(query: str, top_k: int) -> list[dict]:
    """Top-k nearest articles, each with `score` = cosine similarity to the query."""
    pipeline = [
        {
            "$vectorSearch": {
                "index": config.VECTOR_INDEX_NAME,
                "path": "embedding",
                "queryVector": embed(query),
                "numCandidates": max(50, top_k * 10),
                "limit": top_k,
            }
        },
        {"$project": {**PROJECTED_FIELDS, "score": {"$meta": "vectorSearchScore"}}},
    ]
    docs = await articles.aggregate(pipeline).to_list(length=top_k)
    for doc in docs:
        doc["score"] = atlas_score_to_cosine(doc["score"])
    return docs


async def most_recent(top_k: int) -> list[dict]:
    cursor = articles.find({}, PROJECTED_FIELDS).sort("published_at", -1).limit(top_k)
    return await cursor.to_list(length=top_k)


async def retrieve(query: str, top_k: int) -> list[SourceArticle]:
    """
    The up-to-top_k articles most similar to the query, keeping only those with
    cosine similarity >= MIN_COSINE_SIMILARITY. May return none.

    While the vector index is still building, $vectorSearch either errors or
    returns nothing at all; only in that case fall back to the most recent
    articles, so the chat still works on a fresh install.
    """
    try:
        nearest = await vector_search(query, top_k)
    except Exception as e:
        log.warning("$vectorSearch failed: %s", e)
        nearest = []

    if nearest:
        docs = [doc for doc in nearest if doc["score"] >= config.MIN_COSINE_SIMILARITY]
        log.info(
            "Kept %d of %d articles with cosine >= %.2f (scores: %s)",
            len(docs), len(nearest), config.MIN_COSINE_SIMILARITY,
            ", ".join(f"{doc['score']:.2f}" for doc in nearest),
        )
    else:
        log.info("Vector index returned nothing (still building?); using most recent articles")
        docs = await most_recent(top_k)

    return [to_source(doc, citation=i) for i, doc in enumerate(docs, start=1)]


def format_context(sources: list[SourceArticle]) -> str:
    return "\n\n".join(
        f"[{i}] Title: {s.title}\n"
        f"Source: {s.source} ({s.published_at})\n"
        f"Content: {s.snippet}\n"
        f"URL: {s.url}"
        for i, s in enumerate(sources, start=1)
    )


def cited_sources(text: str, sources: list[SourceArticle]) -> list[SourceArticle]:
    """The sources the answer actually cites, in citation order (possibly none)."""
    cited = {int(n) for n in CITATION.findall(text)}
    return [s for s in sources if s.citation in cited]


async def answer(query: str, sources: list[SourceArticle]) -> tuple[str, list[SourceArticle]]:
    """Ask the LLM to answer from the articles; returns the answer and the sources it cites."""
    if not sources:
        return NO_SOURCES_ANSWER, []

    user_prompt = f"News articles:\n{format_context(sources)}\n\nQuestion: {query}"
    try:
        response = await llm_client().chat.completions.create(
            model=config.OPENAI_MODEL,
            messages=[
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": user_prompt},
            ],
            temperature=0.2,
        )
        text = response.choices[0].message.content or "No answer generated."
        text = MODEL_CITATION.sub(r"[\1]", text)
        return text, cited_sources(text, sources)
    except Exception as e:
        log.error("LLM call failed: %s", e)
        message = (
            f"Found {len(sources)} possibly related articles (below), but the language "
            f"model could not be reached to summarize them. ({e})"
        )
        return message, sources
