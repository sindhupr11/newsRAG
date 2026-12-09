"""FastAPI app: the dashboard page plus the chat and news-feed API."""

import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse

from app import db, feed, rag
from app.models import ChatRequest, ChatResponse, FeedPage, HealthResponse, SourceCount

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
log = logging.getLogger("api")

DASHBOARD_PAGE = Path(__file__).parent / "static" / "index.html"


@asynccontextmanager
async def lifespan(app: FastAPI):
    rag.embedding_model()  # load once at startup, not on the first request
    index_setup = asyncio.create_task(db.ensure_indexes())
    yield
    index_setup.cancel()
    db.client.close()


app = FastAPI(
    title="News RAG API",
    description="Answers questions about live news ingested through Kafka and Flink.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/", include_in_schema=False)
async def dashboard():
    return FileResponse(DASHBOARD_PAGE)


@app.get("/health", response_model=HealthResponse)
async def health():
    try:
        count = await db.articles.count_documents({})
        publishers = await feed.sources()
        last_indexed = await feed.last_indexed_at()
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Database unavailable: {e}")
    return HealthResponse(
        status="ok",
        database="connected",
        total_articles=count,
        total_sources=len(publishers),
        last_indexed_at=last_indexed,
    )


@app.get("/articles", response_model=FeedPage)
async def articles(
    limit: int = Query(30, ge=1, le=100),
    offset: int = Query(0, ge=0),
    source: str | None = Query(None, description="Only articles from this publisher"),
    q: str | None = Query(None, max_length=200, description="Text to search for in title or body"),
):
    return await feed.latest_articles(limit, offset, source, q or None)


@app.get("/sources", response_model=list[SourceCount])
async def sources():
    return await feed.sources()


@app.post("/chat", response_model=ChatResponse)
async def chat(request: ChatRequest):
    question = request.message.strip()
    if not question:
        raise HTTPException(status_code=400, detail="Message cannot be empty.")

    retrieved = await rag.retrieve(question, request.top_k)
    text, cited = await rag.answer(question, retrieved)
    return ChatResponse(answer=text, sources=cited)
