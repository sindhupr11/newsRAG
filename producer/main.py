"""
News producer: polls RSS feeds and publishes today's new or changed articles to Kafka.

Every poll, for each feed entry, in feeds.txt order:

  1. Skip it unless it was published within the last MAX_ARTICLE_AGE_HOURS
     (a rolling "today" window), or if it has no usable date.
  2. Skip it if another feed already supplied the same URL in this poll.
  3. Skip it if it's identical to the version last sent (content hash).
  4. Otherwise publish it to Kafka, keyed by the SHA-256 hash of its URL.

Deduplication state lives in memory, so after a restart the producer re-sends
today's articles once. Flink's own change detection drops those repeats before
they reach the embedding step.
"""

import hashlib
import json
import logging
import os
import socket
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import NamedTuple

import feedparser
from dateutil import parser as date_parser
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("news-producer")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "news-articles")
RSS_FEEDS = os.getenv("RSS_FEEDS", "")
FEEDS_FILE = Path(os.getenv("FEEDS_FILE", Path(__file__).parent / "feeds.txt"))
POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "300"))
MAX_ARTICLE_AGE = timedelta(hours=float(os.getenv("MAX_ARTICLE_AGE_HOURS", "24")))

# Tolerate publisher clocks running slightly ahead.
MAX_CLOCK_SKEW = timedelta(minutes=10)

# Fields whose change makes an article worth re-sending. Keep in sync with
# CONTENT_FIELDS in flink/jobs/stream_job.py.
CONTENT_FIELDS = ("title", "url", "source", "published_at", "raw_html")

CONNECT_ATTEMPTS = 15
CONNECT_RETRY_SECONDS = 5
FETCH_TIMEOUT_SECONDS = 20
USER_AGENT = "Mozilla/5.0 (compatible; news-rag/1.0)"  # some publishers block unknown clients

# feedparser has no timeout of its own; without this one stalled feed blocks the loop.
socket.setdefaulttimeout(FETCH_TIMEOUT_SECONDS)


class Feed(NamedTuple):
    url: str
    name: str | None  # publisher name to show; None means use the feed's own title


def parse_feed_line(line: str) -> Feed | None:
    """Parse `Name | URL` or a bare `URL`; returns None for blank/comment lines."""
    line = line.split("#", 1)[0].strip()
    if not line:
        return None
    if "|" in line:
        name, url = (part.strip() for part in line.split("|", 1))
        return Feed(url, name or None)
    return Feed(line, None)


def load_feeds() -> list[Feed]:
    """Feeds from RSS_FEEDS (comma-separated URLs) if set, else from FEEDS_FILE."""
    lines = RSS_FEEDS.split(",") if RSS_FEEDS.strip() else FEEDS_FILE.read_text().splitlines()
    return [feed for feed in map(parse_feed_line, lines) if feed]


def url_hash(url: str) -> str:
    return hashlib.sha256(url.strip().encode("utf-8")).hexdigest()


def content_hash(article: dict) -> str:
    content = json.dumps([article.get(field, "") for field in CONTENT_FIELDS])
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def published_time(entry) -> datetime | None:
    """The entry's publish (or update) time in UTC, or None if it has no usable date."""
    for field in ("published", "updated"):
        value = entry.get(field)
        if value:
            try:
                return date_parser.parse(value).astimezone(timezone.utc)
            except (ValueError, OverflowError):
                pass
    return None


def body_html(entry) -> str:
    """Return the richest HTML body the feed offers: full content, else summary."""
    if entry.get("content"):
        return entry.content[0].value
    return entry.get("summary") or entry.get("description") or ""


def to_article(entry, source: str, published: datetime) -> dict | None:
    url = entry.get("link")
    title = entry.get("title")
    if not url or not title:
        return None
    return {
        "id": url_hash(url),
        "title": title,
        "url": url,
        "source": source,
        "published_at": published.isoformat(),
        "raw_html": body_html(entry),
    }


class SentArticles:
    """Remembers the content hash of the last version sent for each article."""

    def __init__(self):
        self._sent: dict[str, tuple[str, datetime]] = {}  # id -> (content hash, published)

    def status(self, article: dict) -> str:
        """'new', 'changed' or 'unchanged' compared with what was last sent."""
        previous = self._sent.get(article["id"])
        if previous is None:
            return "new"
        return "unchanged" if previous[0] == content_hash(article) else "changed"

    def remember(self, article: dict, published: datetime) -> None:
        self._sent[article["id"]] = (content_hash(article), published)

    def forget_older_than(self, cutoff: datetime) -> None:
        """Drop articles that have left the window; they'll never be sent again."""
        self._sent = {key: value for key, value in self._sent.items() if value[1] >= cutoff}

    def __len__(self) -> int:
        return len(self._sent)


def connect_to_kafka() -> KafkaProducer:
    for attempt in range(1, CONNECT_ATTEMPTS + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                key_serializer=lambda key: key.encode("utf-8"),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            )
            log.info("Connected to Kafka at %s", KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except Exception as e:
            log.warning("Kafka not ready (attempt %d/%d): %s", attempt, CONNECT_ATTEMPTS, e)
            time.sleep(CONNECT_RETRY_SECONDS)
    raise RuntimeError(f"Could not connect to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")


def publish_feed(producer: KafkaProducer, feed: Feed, sent: SentArticles,
                 seen_this_poll: set[str], window_start: datetime, now: datetime) -> Counter:
    """Publish one feed's new or changed articles from today's window; returns outcome counts."""
    parsed = feedparser.parse(feed.url, request_headers={"User-Agent": USER_AGENT})
    source = feed.name or parsed.feed.get("title", feed.url)

    outcomes = Counter()
    for entry in parsed.entries:
        published = published_time(entry)
        if published is None:
            outcomes["undated"] += 1
            continue
        if published < window_start:
            outcomes["too_old"] += 1
            continue
        if published > now + MAX_CLOCK_SKEW:
            outcomes["future"] += 1
            continue

        article = to_article(entry, source, published)
        if article is None:
            outcomes["incomplete"] += 1
            continue

        # The same story often appears in several feeds. Only the first copy (in
        # feeds.txt order) counts, so it always arrives with the same source and text.
        if article["id"] in seen_this_poll:
            outcomes["duplicate"] += 1
            continue
        seen_this_poll.add(article["id"])

        status = sent.status(article)
        outcomes[status] += 1
        if status != "unchanged":
            producer.send(KAFKA_TOPIC, key=article["id"], value=article)
            sent.remember(article, published)

    producer.flush()
    return outcomes


def poll(producer: KafkaProducer, sent: SentArticles) -> Counter:
    # Re-read every cycle so edits to feeds.txt apply without a restart.
    feeds = load_feeds()
    if not feeds:
        raise SystemExit(f"No feeds configured: add URLs to {FEEDS_FILE} or set RSS_FEEDS.")

    now = datetime.now(timezone.utc)
    window_start = now - MAX_ARTICLE_AGE
    sent.forget_older_than(window_start)

    totals = Counter()
    seen_this_poll: set[str] = set()
    for feed in feeds:
        try:
            totals += publish_feed(producer, feed, sent, seen_this_poll, window_start, now)
        except Exception:
            log.exception("Failed to process feed %s", feed.url)
    totals["feeds"] = len(feeds)
    return totals


def main():
    log.info("Starting producer -> topic '%s' (articles from the last %s)", KAFKA_TOPIC, MAX_ARTICLE_AGE)
    producer = connect_to_kafka()
    sent = SentArticles()

    while True:
        c = poll(producer, sent)
        log.info(
            "Poll done: sent %d (%d new, %d changed); skipped %d unchanged, %d older than the window, "
            "%d duplicates across feeds, %d future-dated, %d undated. Tracking %d articles from %d feeds. "
            "Next poll in %ds.",
            c["new"] + c["changed"], c["new"], c["changed"], c["unchanged"], c["too_old"],
            c["duplicate"], c["future"], c["undated"], len(sent), c["feeds"], POLL_INTERVAL_SECONDS,
        )
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
