# News RAG: keeping a RAG system fresh with Kafka and Flink

This is a question-answering system over today's news. Articles published in the last 24 hours, and any later edits to them, go through Apache Kafka and Apache Flink, get embedded, and land in MongoDB vector search a few seconds after the producer fetches them. Anything older is deleted automatically, so the LLM only ever answers from the last day of news.

I built it to show the pipeline more than the chat: how a streaming log (Kafka) and a stream processor (Flink) keep a RAG system's data current without rebuilding the index.

```text
  INGEST (every 5 min)                          ASK (on every question)

  RSS feeds                                     You
      │                                          │  question
      ▼                                          ▼
  Producer    keeps new or changed articles     Backend   finds the closest articles,
      │       from the last 24 hours             │  ▲      asks the LLM, returns answer
      ▼                                          │  │
  Kafka       stores them in order               │  │
      │                                          │  │
      ▼                                          │  │
  Flink       skips repeats, embeds the text     │  │
      │                                          │  │
      ▼                                          ▼  │
  MongoDB     article + vector  ◄────────────── vector search
```

## Why Kafka and Flink?

Kafka sits between fetching and processing. The producer only appends articles to a log, so if Flink is down or slow nothing is lost; it picks up where it left off. The log can also be read again from the start, which is how you'd re-embed everything after changing the model or the HTML cleanup. No separate backfill job is needed.

Flink handles each article as it arrives instead of re-indexing on a schedule. It writes to MongoDB with upserts keyed by the URL hash, so an article sent twice, or an edited version of it, replaces the old document rather than adding a second one.

Repeats are filtered in two places. The producer remembers a hash of every article it has sent, so a poll usually puts 10–20 messages on Kafka instead of about 1,000. That memory is lost when the producer restarts, though, and Kafka replays old messages when Flink restarts. So Flink keeps its own hash per article in keyed state and drops anything it has already embedded, which keeps restarts cheap.

The whole pipeline holds a rolling 24 hours. The producer ignores older articles, Kafka keeps messages for 24 hours, and a MongoDB TTL index deletes articles 24 hours after publication. One setting, `MAX_ARTICLE_AGE_HOURS`, controls all three.

## Services

`docker compose up` starts six containers:

| Service | What it does | Port on your machine |
|---|---|---|
| `producer` | Polls RSS feeds and publishes each article to Kafka | – |
| `kafka` | Single-node Kafka in KRaft mode (no ZooKeeper) | 9094 |
| `flink-jobmanager` | Coordinates Flink, starts the ingest job on boot (application mode), and hosts the Flink dashboard | 8081 |
| `flink-taskmanager` | Runs the job: clean → embed → upsert | – |
| `mongodb` | Stores articles and vectors and serves `$vectorSearch` (`mongodb-atlas-local`) | 27017 |
| `backend` | FastAPI: the dashboard at `/`, the REST API (see below), and API docs at `/docs` | 8000 |

## Quickstart

You need Docker with Compose v2 and 6–8 GB of RAM available to Docker. You also need an LLM endpoint that speaks the OpenAI API, such as OpenAI, Groq or a local Ollama.

### 1. Configure

```bash
cp .env.example .env
```

Set the three LLM variables in `.env`. For example:

```bash
# OpenAI
OPENAI_BASE_URL=https://api.openai.com/v1
OPENAI_API_KEY=sk-...
OPENAI_MODEL=gpt-4o-mini

# Groq
OPENAI_BASE_URL=https://api.groq.com/openai/v1
OPENAI_API_KEY=gsk_...
OPENAI_MODEL=openai/gpt-oss-120b

# Ollama on your machine (run `ollama pull llama3.2` first)
OPENAI_BASE_URL=http://host.docker.internal:11434/v1
OPENAI_API_KEY=ollama
OPENAI_MODEL=llama3.2
```

If something else on your machine already uses one of the ports above, change the matching `*_HOST_PORT` value in `.env`.

### 2. Start

```bash
docker compose up -d --build
```

The first build takes 5–10 minutes, mostly for the Flink image. Later starts take seconds.

### 3. Use it

Give it about a minute, then open the dashboard at http://localhost:8000. The left side is a live feed of every indexed article, newest first, with search and a publisher filter. It refreshes on its own and marks articles that just arrived as NEW. The right side is the chat. Each article has an "Ask about this" button, and `http://localhost:8000/?ask=your+question` opens the page with that question already asked.

To check the pipeline, open the Flink dashboard at http://localhost:8081, where the job `news-rag-ingest` should be RUNNING. `curl localhost:8000/health` should show `total_articles` above 0.

## News sources

The producer polls the 29 feeds in [producer/feeds.txt](producer/feeds.txt):

| Group | Sources |
|---|---|
| World & general | BBC News, BBC World, NYT, The Guardian, Al Jazeera, NPR |
| India | The Hindu, Times of India, NDTV, Hindustan Times, Mint, Economic Times, BBC India |
| Technology & AI | TechCrunch, The Verge, Ars Technica, WIRED, MIT Technology Review, Engadget, BBC Tech, NYT Tech, Guardian Tech |
| Business | BBC Business, NYT Business, Guardian Business, CNBC |
| Science | BBC Science & Environment, NYT Science |
| Sport | BBC Sport |

Each line of the file is `Publisher name | feed URL`, and the name is what the chat shows as the source. Use one name per publisher rather than per section, because the same story often appears in several of a publisher's feeds. Within a poll the producer handles each URL once, and the first feed in file order wins, so a story always arrives under the same name and isn't mistaken for an edit.

The file is mounted into the container and read again on every poll, so you can add or remove feeds without a rebuild or restart.

## Configuration

Every setting has a default in `docker-compose.yml`. Override any of them in `.env`.

| Variable | Default | Purpose |
|---|---|---|
| `OPENAI_BASE_URL` / `OPENAI_API_KEY` / `OPENAI_MODEL` | OpenAI, `gpt-4o-mini` | Any OpenAI-compatible chat endpoint |
| `RSS_FEEDS` | *(unset)* | Comma-separated feed URLs. Overrides `producer/feeds.txt` |
| `POLL_INTERVAL_SECONDS` | `300` | How often the producer polls the feeds |
| `MAX_ARTICLE_AGE_HOURS` | `24` | The "today" window, in whole hours. The producer only ingests articles published this recently, MongoDB deletes older ones, and Kafka keeps messages this long |
| `KAFKA_TOPIC` | `news-articles` | Topic the producer writes and Flink reads |
| `MONGODB_DB` / `MONGODB_COLLECTION` | `news_rag` / `articles` | Where articles are stored |
| `VECTOR_INDEX_NAME` | `vector_index` | Name of the `$vectorSearch` index |
| `MIN_COSINE_SIMILARITY` | `0.56` | Articles less similar than this to the question are not used (cosine, −1 to 1) |
| `EMBEDDING_MODEL` | `BAAI/bge-small-en-v1.5` | FastEmbed model. Must output 384 dimensions to match the index |
| `*_HOST_PORT` | see Services | Host ports for the backend, Flink UI, MongoDB and Kafka |

## How the data flows

### RSS to producer

Every 5 minutes the producer ([producer/main.py](producer/main.py)) reads all the feeds and goes through their entries in `feeds.txt` order. It skips an entry that:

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

The producer filters repeats, but it can't help in two cases: when it restarts and forgets what it sent, and when Flink restarts and Kafka replays the topic. The job ([flink/jobs/stream_job.py](flink/jobs/stream_job.py)) covers both. It keys the stream by article `id`, and a `KeyedProcessFunction` stores one value per article in Flink state, the same content hash the producer uses. When a record arrives, Flink compares hashes:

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

## Facts and figures

Numbers marked *measured* come from one session on December 9, 2026: the default 29 feeds, on an Apple Silicon Mac with 10 CPUs and 25 GB of RAM given to Docker, using Groq's `openai/gpt-oss-120b`. They'll vary with your hardware, your feeds and the time of day. Everything else is how the code is configured.

### Freshness

#### How often are new articles picked up?

The producer polls every feed every 5 minutes (`POLL_INTERVAL_SECONDS=300`), and fetching all 29 takes about 10–15 seconds (*measured*). Flink isn't polled. It runs continuously and handles each Kafka message as soon as it arrives.

#### How long from Kafka to searchable?

About 2 seconds in a normal poll: median 1.5–2.1 s, max 2.1 s (*measured*). That covers change detection, HTML cleanup, embedding and the MongoDB upsert.

#### How long from publication to searchable?

It adds up to the publisher's own RSS delay, up to 5 minutes waiting for the next poll, about 15 seconds of fetching and about 2 seconds in the pipeline. The median time from an article's `published_at` to its first indexing was about 8 minutes (*measured*, 24 new articles). Some publishers add or update RSS items hours after the publish time they state, so the tail is long.

#### How often is the database updated?

After every poll, but only with articles that are new or changed. Of the roughly 650 articles in the 24-hour window, a typical poll sent 8–24 to Kafka, for example 5 new and 7 edited (*measured*, evening UTC), and skipped the rest as unchanged. MongoDB's TTL monitor separately deletes articles as they turn 24 hours old, about once a minute.

The dashboard's "Updated x min ago" is the last time any article was written, not the last poll, so it stays put after a quiet poll.

#### What happens right after `docker compose up`?

The first poll sends everything from the last 24 hours. In my run that was 658 articles, after skipping 346 older ones, 49 cross-feed duplicates and 1 future-dated item (*measured*). Flink starts with empty change-detection state, so it embeds all of them, and each was searchable a median of 7 seconds after reaching Kafka (max 12 s, *measured*). The chat works from then on. On a brand-new database the vector index can take a little longer to become queryable, and until it does the backend falls back to the most recent articles.

#### How old are the articles you start with?

At most 24 hours (`MAX_ARTICLE_AGE_HOURS`). For comparison, this is how old everything the feeds listed was before the 24-hour filter (*measured*):

| Published within | Share of articles |
|---|---|
| 1 hour | 10% |
| 6 hours | 39% |
| 24 hours | 68% |
| 3 days | 86% |
| 7 days | 92% |

So about two-thirds of what the feeds list makes it in. It varies a lot by publisher. The Hindu's median item was under an hour old, while BBC News and the NYT were around 40 hours, so many of their items are filtered out. Some feeds also pin very old items (Economic Times stories from 2019, a BBC app promo from 2025) or future-dated ones (a BBC Sport item 16 days ahead), and the window filter removes those too.

### Retention

| Where | Kept for | Notes |
|---|---|---|
| MongoDB (`articles`) | 24 hours after publication (TTL index on `published_date`) | About 750 articles and 4 MB at any time (*measured*). Stored in the `mongodb-data` volume, so it survives restarts; `docker compose down -v` deletes it. |
| Kafka (`news-articles`) | 24 hours (`log.retention.hours`), deleted in 1-hour segments (`log.roll.hours=1`) | One partition, replication factor 1. Normal polls add 8–24 messages of about 870 bytes, about 4 MB a day, plus about 650 messages whenever the producer restarts. The log directory isn't on a volume, so recreating the Kafka container empties the topic. |
| Producer's record of sent articles | While the article is inside the 24-hour window | In memory and lost on restart, so a restart re-sends the day's articles once. Flink drops those repeats. |
| Flink change-detection state | 2 days after an article last changed (state TTL) | In memory. Checkpointing is off, so a Flink restart forgets every hash, replays the last 24 hours from Kafka and re-embeds each article once. |

### What is stored and embedded

The embedded text is `"<title>. <first 500 characters of the cleaned text>"`. The cleaned text is the RSS item's HTML (its full content if the feed has it, otherwise its summary) with `script`, `style`, `nav`, `header` and `footer` removed. The pipeline doesn't fetch the full article from the publisher's site.

That's usually not much text. RSS summaries have a median length of 133 characters, and 87% are 500 characters or less, so the whole summary is normally embedded (*measured*). A few feeds include full articles (MIT Technology Review items run to about 18,000 characters), and only their first 500 characters are embedded.

The model is `BAAI/bge-small-en-v1.5` through FastEmbed (ONNX Runtime, CPU), with 384 dimensions and cosine similarity. It takes about 17 ms per article, around 58 a second one at a time (*measured*). The model is built into the Docker images, so nothing is downloaded at runtime.

Each MongoDB document has `_id` (SHA-256 of the URL), `title`, `url`, `source`, `published_at`, `text` (all of the cleaned text, not just the embedded part), `embedding` (384 floats), `indexed_at` and `first_seen_at`. A document averages about 5.7 KB, most of it the vector, and 1,000 articles take about 6 MB (*measured*).

### Retrieval and answers

| Setting | Value | Where |
|---|---|---|
| Articles retrieved per question (`top_k`) | 5 (the maximum; can be 1–5) | `ChatRequest.top_k` |
| ANN candidates considered (`numCandidates`) | 50 | `rag.vector_search` |
| Minimum cosine similarity | 0.56 (range −1 to 1) | `MIN_COSINE_SIMILARITY` |
| Text from each article sent to the LLM | First 300 characters (the whole text for 81% of articles) | `SNIPPET_CHARS` |
| LLM temperature | 0.2 | `rag.answer` |
| Sources shown with an answer | 0–5, only the ones the answer cites | `rag.cited_sources` |

Because the backend converts MongoDB's `(1 + cosine) / 2` score back, 0.56 really is cosine similarity. With this model and news text, relevant articles scored about 0.57–0.77 (*measured*). Most unrelated ones scored 0.50–0.56, but generic items can score higher: a BBC "Download now" promo scored 0.68 for "latest news on AI". The ranges overlap, so the threshold only cuts the weakest matches and the citation filter decides what's shown.

Retrieval (embedding the question, `$vectorSearch` and the threshold) takes about 16 ms (*measured*). A full `/chat` round trip with Groq takes about a second, 0.5–1.1 s (*measured*). Nearly all of that is the LLM call, so a local model will be slower.

## REST API

| Route | What it returns |
|---|---|
| `GET /` | The dashboard |
| `POST /chat` | `{"message": "…"}` → an answer plus the 0–5 articles it cites |
| `GET /articles` | Indexed articles, newest first. Query parameters: `limit`, `offset`, `source`, `q` (search) |
| `GET /sources` | Publishers and how many articles each has |
| `GET /health` | Article and source counts, and `last_indexed_at` |

Interactive docs are at http://localhost:8000/docs.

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
        ├── main.py        # routes (see "REST API")
        ├── feed.py        # queries behind the dashboard's news feed
        ├── rag.py         # retrieval + LLM answer
        ├── db.py          # Mongo client + vector index setup
        ├── config.py      # settings from the environment
        ├── models.py      # request/response schemas
        └── static/index.html  # dashboard: live feed + chat (no build step)
```

## Everyday commands

```bash
docker compose logs -f flink-taskmanager   # watch new/changed articles being indexed
docker compose logs -f backend             # retrieval / LLM errors
docker compose up -d backend               # apply .env changes to the backend (no rebuild needed)
docker compose down                        # stop; indexed articles are kept
docker compose down -v                     # stop and delete all data
```

## Troubleshooting

If Docker says a port is already allocated, another container or app is using it. Change the matching `*_HOST_PORT` in `.env`.

If the chat says it couldn't reach the language model, check the three `OPENAI_*` values in `.env`, then run `docker compose up -d backend`.

If there are no articles after a few minutes, check that the Flink job is RUNNING on the Flink dashboard, and read `docker compose logs flink-jobmanager flink-taskmanager producer`.
