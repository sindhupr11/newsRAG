# Facts and figures

Numbers marked *measured* come from one session on December 9, 2026: the default 29 feeds, on an Apple Silicon Mac with 10 CPUs and 25 GB of RAM given to Docker, using Groq's `openai/gpt-oss-120b`. They'll vary with your hardware, your feeds and the time of day. Everything else is how the code is configured.

## Freshness

### How often are new articles picked up?

The producer polls every feed every 5 minutes (`POLL_INTERVAL_SECONDS=300`), and fetching all 29 takes about 10–15 seconds (*measured*). Flink isn't polled. It runs continuously and handles each Kafka message as soon as it arrives.

### How long from Kafka to searchable?

About 2 seconds in a normal poll: median 1.5–2.1 s, max 2.1 s (*measured*). That covers change detection, HTML cleanup, embedding and the MongoDB upsert.

### How long from publication to searchable?

It adds up to the publisher's own RSS delay, up to 5 minutes waiting for the next poll, about 15 seconds of fetching and about 2 seconds in the pipeline. The median time from an article's `published_at` to its first indexing was about 8 minutes (*measured*, 24 new articles). Some publishers add or update RSS items hours after the publish time they state, so the tail is long.

### How often is the database updated?

After every poll, but only with articles that are new or changed. Of the roughly 650 articles in the 24-hour window, a typical poll sent 8–24 to Kafka, for example 5 new and 7 edited (*measured*, evening UTC), and skipped the rest as unchanged. MongoDB's TTL monitor separately deletes articles as they turn 24 hours old, about once a minute.

The dashboard's "Updated x min ago" is the last time any article was written, not the last poll, so it stays put after a quiet poll.

### What happens right after `docker compose up`?

The first poll sends everything from the last 24 hours. In my run that was 658 articles, after skipping 346 older ones, 49 cross-feed duplicates and 1 future-dated item (*measured*). Flink starts with empty change-detection state, so it embeds all of them, and each was searchable a median of 7 seconds after reaching Kafka (max 12 s, *measured*). The chat works from then on. On a brand-new database the vector index can take a little longer to become queryable, and until it does the backend falls back to the most recent articles.

## Retention

| Where | Kept for | Notes |
|---|---|---|
| MongoDB (`articles`) | 24 hours after publication (TTL index on `published_date`) | About 750 articles and 4 MB at any time (*measured*). Stored in the `mongodb-data` volume, so it survives restarts; `docker compose down -v` deletes it. |
| Kafka (`news-articles`) | 24 hours (`log.retention.hours`), deleted in 1-hour segments (`log.roll.hours=1`) | One partition, replication factor 1. Normal polls add 8–24 messages of about 870 bytes, about 4 MB a day, plus about 650 messages whenever the producer restarts. The log directory isn't on a volume, so recreating the Kafka container empties the topic. |
| Producer's record of sent articles | While the article is inside the 24-hour window | In memory and lost on restart, so a restart re-sends the day's articles once. Flink drops those repeats. |
| Flink change-detection state | 2 days after an article last changed (state TTL) | In memory. Checkpointing is off, so a Flink restart forgets every hash, replays the last 24 hours from Kafka and re-embeds each article once. |

## What is stored and embedded

The embedded text is `"<title>. <first 500 characters of the cleaned text>"`. The cleaned text is the RSS item's HTML (its full content if the feed has it, otherwise its summary) with `script`, `style`, `nav`, `header` and `footer` removed. The pipeline doesn't fetch the full article from the publisher's site.

That's usually not much text. RSS summaries have a median length of 133 characters, and 87% are 500 characters or less, so the whole summary is normally embedded (*measured*). A few feeds include full articles (MIT Technology Review items run to about 18,000 characters), and only their first 500 characters are embedded.

The model is `BAAI/bge-small-en-v1.5` through FastEmbed (ONNX Runtime, CPU), with 384 dimensions and cosine similarity. It takes about 17 ms per article, around 58 a second one at a time (*measured*). The model is built into the Docker images, so nothing is downloaded at runtime.

Each MongoDB document has `_id` (SHA-256 of the URL), `title`, `url`, `source`, `published_at`, `text` (all of the cleaned text, not just the embedded part), `embedding` (384 floats), `indexed_at` and `first_seen_at`. A document averages about 5.7 KB, most of it the vector, and 1,000 articles take about 6 MB (*measured*).

## Retrieval and answers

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

