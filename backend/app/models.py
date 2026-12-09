from pydantic import BaseModel, Field


class ChatRequest(BaseModel):
    message: str = Field(..., description="The user's question")
    top_k: int = Field(default=5, ge=1, le=5, description="How many articles to retrieve as context (at most 5)")


class SourceArticle(BaseModel):
    id: str
    title: str
    url: str
    source: str
    published_at: str
    snippet: str
    score: float | None = Field(default=None, description="Cosine similarity to the question (-1..1)")
    citation: int = Field(..., description="The number the answer uses to cite this article, e.g. 3 for [3]")


class ChatResponse(BaseModel):
    answer: str
    sources: list[SourceArticle]


class HealthResponse(BaseModel):
    status: str
    database: str
    total_articles: int
    total_sources: int
    last_indexed_at: str | None = Field(default=None, description="When Flink last indexed a new or changed article (UTC)")


class FeedArticle(BaseModel):
    id: str
    title: str
    url: str
    source: str
    published_at: str
    indexed_at: str | None = Field(default=None, description="When Flink last indexed this article (UTC)")
    first_seen_at: str | None = Field(default=None, description="When the pipeline first ingested this article (UTC)")
    snippet: str


class FeedPage(BaseModel):
    articles: list[FeedArticle]
    has_more: bool


class SourceCount(BaseModel):
    name: str
    count: int
