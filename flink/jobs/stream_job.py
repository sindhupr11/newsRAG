"""
PyFlink streaming job:

    Kafka `news-articles`
      -> key by article id
      -> skip unchanged articles   (keyed state: last content hash per article)
      -> clean HTML + embed         (FastEmbed, 384 dims)
      -> upsert into MongoDB        (by article id)

The producer already sends only new or changed articles, but its memory is lost
when it restarts, and Kafka replays old records when this job restarts. Flink
keeps its own hash of each article's content and only lets new or edited
articles through to the expensive embedding step. Upserting by id means an
edited article replaces its old version instead of creating a duplicate.
"""

import hashlib
import json
import logging
import os
from datetime import datetime, timezone

from bs4 import BeautifulSoup
from fastembed import TextEmbedding
from pymongo import MongoClient
from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import KeyedProcessFunction, MapFunction, RuntimeContext
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("news-stream-job")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "news-articles")
KAFKA_GROUP_ID = "flink-news-rag"
MONGODB_URI = os.getenv("MONGODB_URI", "mongodb://mongodb:27017/?directConnection=true")
MONGODB_DB = os.getenv("MONGODB_DB", "news_rag")
MONGODB_COLLECTION = os.getenv("MONGODB_COLLECTION", "articles")
EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL", "BAAI/bge-small-en-v1.5")

JOB_NAME = "news-rag-ingest"
EMBED_TEXT_CHARS = 500
NOISE_TAGS = ["script", "style", "nav", "header", "footer"]

# Must match CONTENT_FIELDS in producer/main.py.
CONTENT_FIELDS = ("title", "url", "source", "published_at", "raw_html")
# Bounds state size; the producer only sends articles from the last 24h.
SEEN_STATE_TTL = Time.days(2)
INVALID_KEY = "__invalid__"


def html_to_text(html: str) -> str:
    soup = BeautifulSoup(html or "", "html.parser")
    for tag in soup(NOISE_TAGS):
        tag.decompose()
    return soup.get_text(separator=" ", strip=True)


def article_key(raw_json: str) -> str:
    try:
        return json.loads(raw_json)["id"]
    except (ValueError, KeyError, TypeError):
        return INVALID_KEY


def content_hash(article: dict) -> str:
    content = json.dumps([article.get(field, "") for field in CONTENT_FIELDS])
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


class SkipUnchanged(KeyedProcessFunction):
    """
    Change detection. Runs on a stream keyed by article id and keeps, per
    article, the hash of the last version it let through. Emits a record only
    if the article is new or its content changed; drops exact repeats.

    Counts each outcome in Flink metrics (articles_new / articles_changed /
    articles_unchanged), visible per operator in the Flink dashboard.
    """

    def open(self, runtime_context: RuntimeContext):
        descriptor = ValueStateDescriptor("content_hash", Types.STRING())
        descriptor.enable_time_to_live(StateTtlConfig.new_builder(SEEN_STATE_TTL).build())
        self.last_hash = runtime_context.get_state(descriptor)

        metrics = runtime_context.get_metrics_group()
        self.new_count = metrics.counter("articles_new")
        self.changed_count = metrics.counter("articles_changed")
        self.unchanged_count = metrics.counter("articles_unchanged")

    def process_element(self, raw_json: str, ctx: KeyedProcessFunction.Context):
        if ctx.get_current_key() == INVALID_KEY:
            log.warning("Dropping malformed record: %.200s", raw_json)
            return

        new_hash = content_hash(json.loads(raw_json))
        previous_hash = self.last_hash.value()

        if new_hash == previous_hash:
            self.unchanged_count.inc()
            return

        (self.new_count if previous_hash is None else self.changed_count).inc()
        self.last_hash.update(new_hash)
        yield raw_json


class EmbedAndUpsert(MapFunction):
    """
    Turns a raw article JSON string into a MongoDB document with an embedding
    and upserts it. Returns a short status string for logging.

    The Mongo client and embedding model are created in open(), which runs once
    per parallel worker, not in __init__, which runs on the client and is pickled.
    """

    def __init__(self, mongo_uri: str, db_name: str, collection_name: str, model_name: str):
        self.mongo_uri = mongo_uri
        self.db_name = db_name
        self.collection_name = collection_name
        self.model_name = model_name
        self.client = None
        self.collection = None
        self.model = None

    def open(self, runtime_context: RuntimeContext):
        self.client = MongoClient(self.mongo_uri)
        self.collection = self.client[self.db_name][self.collection_name]
        self.model = TextEmbedding(model_name=self.model_name)
        log.info("Worker ready: model=%s, collection=%s.%s",
                 self.model_name, self.db_name, self.collection_name)

    def close(self):
        if self.client:
            self.client.close()

    def embed(self, text: str) -> list[float]:
        return next(iter(self.model.embed([text]))).tolist()

    def map(self, raw_json: str) -> str:
        try:
            article = json.loads(raw_json)
            title = article.get("title", "")
            text = html_to_text(article.get("raw_html", "")) or title

            doc = {
                "title": title,
                "url": article.get("url", ""),
                "source": article.get("source", ""),
                "published_at": article.get("published_at", ""),
                # A real date, for MongoDB's TTL index.
                "published_date": datetime.fromisoformat(article["published_at"]),
                "text": text,
                "embedding": self.embed(f"{title}. {text[:EMBED_TEXT_CHARS]}"),
                "indexed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            }
            self.collection.update_one(
                {"_id": article["id"]},
                # Insert-only, so edits and replays don't make an old article look new.
                {"$set": doc, "$setOnInsert": {"first_seen_at": doc["indexed_at"]}},
                upsert=True,
            )
            return f"indexed {article['id'][:12]} {title[:60]}"
        except Exception as e:
            log.exception("Failed to index record")
            return f"error {e}"


def build_kafka_source() -> KafkaSource:
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_topics(KAFKA_TOPIC)
        .set_group_id(KAFKA_GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    articles = env.from_source(
        build_kafka_source(),
        WatermarkStrategy.no_watermarks(),
        "kafka-news-articles",
    )

    new_or_changed = (
        articles
        .key_by(article_key, key_type=Types.STRING())
        .process(SkipUnchanged(), output_type=Types.STRING())
        .name("skip-unchanged-articles")
    )

    new_or_changed.map(
        EmbedAndUpsert(MONGODB_URI, MONGODB_DB, MONGODB_COLLECTION, EMBEDDING_MODEL),
        output_type=Types.STRING(),
    ).name("embed-and-upsert-to-mongodb").print()

    log.info("Submitting job '%s' (topic=%s)", JOB_NAME, KAFKA_TOPIC)
    env.execute(JOB_NAME)


if __name__ == "__main__":
    main()
