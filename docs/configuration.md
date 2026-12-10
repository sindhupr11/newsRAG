# Configuration

## News sources

The producer polls the 29 feeds in [producer/feeds.txt](../producer/feeds.txt):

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

## Settings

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
| `*_HOST_PORT` | see [Services](../README.md#services) | Host ports for the backend, Flink UI, MongoDB and Kafka |

