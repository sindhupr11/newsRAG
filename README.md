# News RAG: keeping a RAG system fresh with Kafka and Flink

This is a question-answering system over today's news. Articles published in the last 24 hours, and any later edits to them, go through Apache Kafka and Apache Flink, get embedded, and land in MongoDB vector search a few seconds after the producer fetches them. Anything older is deleted automatically, so the LLM only ever answers from the last day of news.

I built it to show the pipeline more than the chat: how a streaming log (Kafka) and a stream processor (Flink) keep a RAG system's data current without rebuilding the index.

The system has two parts joined by a vector database:

1. **Data pipeline:** keeps the vector database up to date with the last 24 hours of news.
2. **RAG:** answers your question using the articles it retrieves from the vector database.

```mermaid
flowchart LR
  subgraph pipeline["Data pipeline"]
    direction TB
    rss["RSS feeds"]
    producer["Producer<br/>keeps only new or edited articles<br/>from the last 24 hours"]
    kafka[("Kafka<br/>stores them in order")]
    flink["Flink<br/>drops repeats, turns text into vectors"]
    rss -->|"polled every 5 minutes"| producer
    producer --> kafka --> flink
  end

  db[("Vector DB<br/>MongoDB<br/>articles from the last 24 hours")]

  rag["RAG<br/>retrieves the closest articles,<br/>asks the LLM to answer from them"]
  you(["You"])

  flink -->|"writes article + vector"| db
  db -->|"closest articles"| rag
  you -->|"question"| rag
  rag -->|"answer + sources"| you

  classDef key font-weight:bold,stroke-width:3px
  class kafka,flink,db,rag key
```

Kafka keeps a replayable log between fetching and processing, so nothing is lost if Flink is slow or down. Flink embeds each article as it arrives and upserts it by URL hash, so edits replace the old version instead of duplicating it. Everything holds a rolling 24-hour window. More in [Architecture](docs/architecture.md).

## Services

`docker compose up` starts six containers:

| Service | What it does |
|---|---|
| `producer` | Polls RSS feeds and publishes each article to Kafka |
| `kafka` | Single-node Kafka in KRaft mode (no ZooKeeper) |
| `flink-jobmanager` | Coordinates Flink, starts the ingest job on boot (application mode), and hosts the Flink dashboard |
| `flink-taskmanager` | Runs the job: clean → embed → upsert |
| `mongodb` | Stores articles and vectors and serves `$vectorSearch` (`mongodb-atlas-local`) |
| `backend` | FastAPI: the dashboard at `/`, the [REST API](docs/api.md), and API docs at `/docs` |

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

If something else on your machine already uses one of the ports above, change the matching `*_HOST_PORT` value in `.env`. Every other setting, and the list of news feeds, is in [Configuration](docs/configuration.md).

### 2. Start

```bash
docker compose up -d --build
```

The first build takes 5–10 minutes, mostly for the Flink image. Later starts take seconds.

### 3. Use it

Give it about a minute, then open the dashboard at http://localhost:8000. The left side is a live feed of every indexed article, newest first, with search and a publisher filter. It refreshes on its own and marks articles that just arrived as NEW. The right side is the chat. Each article has an "Ask about this" button, and `http://localhost:8000/?ask=your+question` opens the page with that question already asked.

To check the pipeline, open the Flink dashboard at http://localhost:8081, where the job `news-rag-ingest` should be RUNNING. `curl localhost:8000/health` should show `total_articles` above 0.

## Documentation

| Doc | What's in it |
|---|---|
| [Architecture](docs/architecture.md) | Why Kafka and Flink, how each step of the data flow works, and the project layout |
| [Configuration](docs/configuration.md) | The news feeds and every environment variable |
| [REST API](docs/api.md) | The backend's routes |
| [Facts and figures](docs/facts-and-figures.md) | Measured freshness, retention, embedding and retrieval numbers |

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
