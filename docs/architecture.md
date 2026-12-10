# Architecture

How the pipeline works, step by step. For setup, see the [README](../README.md).

## Why Kafka and Flink?

Kafka sits between fetching and processing. The producer only appends articles to a log, so if Flink is down or slow nothing is lost; it picks up where it left off. The log can also be read again from the start, which is how you'd re-embed everything after changing the model or the HTML cleanup. No separate backfill job is needed.

Flink handles each article as it arrives instead of re-indexing on a schedule. It writes to MongoDB with upserts keyed by the URL hash, so an article sent twice, or an edited version of it, replaces the old document rather than adding a second one.

Repeats are filtered in two places. The producer remembers a hash of every article it has sent, so a poll usually puts 10–20 messages on Kafka instead of about 1,000. That memory is lost when the producer restarts, though, and Kafka replays old messages when Flink restarts. So Flink keeps its own hash per article in keyed state and drops anything it has already embedded, which keeps restarts cheap.

The whole pipeline holds a rolling 24 hours. The producer ignores older articles, Kafka keeps messages for 24 hours, and a MongoDB TTL index deletes articles 24 hours after publication. One setting, `MAX_ARTICLE_AGE_HOURS`, controls all three.

## How the data flows

### RSS to producer

Every 5 minutes the producer ([producer/main.py](../producer/main.py)) reads all the feeds and goes through their entries in `feeds.txt` order. It skips an entry that:

- was published more than `MAX_ARTICLE_AGE_HOURS` ago, is dated more than 10 minutes in the future, or has no date;
- another feed already supplied in this poll (same URL);
- is identical to the version it last sent (same SHA-256 hash of title, URL, source, publish time and body).

What's left is new or edited, and goes to Kafka. Each poll logs a line like `sent 12 (5 new, 7 changed); skipped 646 unchanged, 345 older than the window, 49 duplicates across feeds, 1 future-dated`. The producer only remembers articles still inside the window, and forgets everything on restart, so after a restart it sends the day's articles once more.

### Producer to Kafka

Each article is one message, keyed by the SHA-256 hash of its URL:

```json
{
  "id": "3f1c…",
  "title": "Article title",
  "url": "https://…",
  "source": "BBC News",
  "published_at": "2026-12-09T15:44:00+00:00",
  "raw_html": "<p>Summary or full content…</p>"
}
```

### Kafka to Flink: change detection

The producer filters repeats, but it can't help in two cases: when it restarts and forgets what it sent, and when Flink restarts and Kafka replays the topic. The job ([flink/jobs/stream_job.py](../flink/jobs/stream_job.py)) covers both. It keys the stream by article `id`, and a `KeyedProcessFunction` stores one value per article in Flink state, the same content hash the producer uses. When a record arrives, Flink compares hashes:

- no stored hash means the article is new, so it's passed on;
- a different hash means it was edited, so it's passed on and the stored hash is updated;
- the same hash means it's a repeat, so it's dropped before the embedding step, which is the expensive one.

Flink counts the three outcomes in the metrics `articles_new`, `articles_changed` and `articles_unchanged`, which you can find in the Flink dashboard under the `skip-unchanged-articles` operator → Metrics. Normally almost everything counts as new or changed, because the producer has already removed the repeats. After a producer restart the unchanged count jumps: in one test Flink dropped 612 of the 651 re-sent articles and re-embedded only a handful. Each stored hash expires after 2 days (state TTL), which covers every article that can still arrive.

### Flink to MongoDB

For each new or changed article, the job strips the HTML, embeds `title + first 500 characters of text`, and upserts the document by `_id`:

```json
{
  "_id": "3f1c…",
  "title": "…", "url": "…", "source": "…", "published_at": "…",
  "published_date": ISODate("…"),
  "text": "Clean plain text…",
  "embedding": [0.012, -0.045, "… 384 floats …"],
  "indexed_at": "2026-12-09T16:54:38+00:00",
  "first_seen_at": "2026-12-09T15:44:12+00:00"
}
```

`published_date` is `published_at` stored as a real date. A TTL index on it (`expireAfterSeconds` = `MAX_ARTICLE_AGE_HOURS`) makes MongoDB delete each article 24 hours after publication. The TTL monitor runs about once a minute. The backend creates the index on startup and updates it if you change the window.

`indexed_at` is when the current version became searchable. `first_seen_at` is set only when the article is first inserted (`$setOnInsert`), so edits and replays don't change it; the dashboard uses it for the NEW label.

### Backend to LLM

`POST /chat` embeds the question with the same model and runs `$vectorSearch` for the 5 closest articles. Then it filters twice. First, articles with cosine similarity below `MIN_COSINE_SIMILARITY` are dropped before the LLM sees them; if none are left, the backend says it found nothing and doesn't call the LLM. Second, the LLM answers from the remaining articles and cites them as `[1]`, `[2]` and so on, and the response includes only the articles it cited. So an answer shows anywhere from 0 to 5 sources.

MongoDB reports cosine scores as `(1 + cosine) / 2`. The backend converts them back, so `score` in the API is plain cosine similarity. The backend also creates the vector index on startup and keeps retrying until MongoDB's search engine is ready. Until the index can be queried, `/chat` falls back to the most recent articles.

## Project layout

```text
news-rag/
├── docker-compose.yml
├── .env.example
├── producer/              # RSS → Kafka
│   ├── main.py
│   └── feeds.txt          # the feeds to poll, grouped by topic
├── flink/                 # Flink image (PyFlink, Kafka connector, FastEmbed model baked in)
│   ├── Dockerfile
│   └── jobs/stream_job.py # Kafka → clean → embed → MongoDB upsert
└── backend/               # FastAPI
    └── app/
        ├── main.py        # routes (see docs/api.md)
        ├── feed.py        # queries behind the dashboard's news feed
        ├── rag.py         # retrieval + LLM answer
        ├── db.py          # Mongo client + vector index setup
        ├── config.py      # settings from the environment
        ├── models.py      # request/response schemas
        └── static/index.html  # dashboard: live feed + chat (no build step)
```

