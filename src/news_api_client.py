"""Poll News API top headlines and publish new articles to Kafka."""

import json
import os
import time
from typing import Any, Dict, Optional, Set

from kafka import KafkaProducer
from newsapi import NewsApiClient


class NewsAPIClient:
    """Poll live top headlines and publish each new article to Kafka.

    The API key comes from the constructor or ``NEWS_API_KEY``.
    Kafka defaults to ``localhost:9092`` and topic ``topic1``.
    ``text`` is the title, description, and truncated content joined together.
    """

    def __init__(
        self,
        topic: str = "topic1",
        bootstrap_servers: str = "localhost:9092",
        api_key: Optional[str] = None,
        country: str = "us",
        category: str = "general",
        poll_interval_seconds: int = 900,
        page_size: int = 100,
    ) -> None:
        self.topic = topic
        self.country = country
        self.category = category
        self.poll_interval_seconds = poll_interval_seconds
        self.page_size = page_size
        self._seen: Set[str] = set()

        api_key = api_key or os.environ.get("NEWS_API_KEY")
        if not api_key:
            raise ValueError("Missing News API credential: NEWS_API_KEY")

        self._newsapi = NewsApiClient(api_key=api_key)
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda key: key.encode("utf-8"),
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        )

    def stream(self) -> None:
        """Block, polling headlines and publishing articles not seen before."""
        try:
            while True:
                self._poll_once()
                time.sleep(self.poll_interval_seconds)
        finally:
            self.close()

    def close(self) -> None:
        """Flush pending records and close the Kafka producer."""
        producer = getattr(self, "_producer", None)
        if producer is None:
            return
        producer.flush()
        producer.close()
        self._producer = None

    def _poll_once(self) -> None:
        response = self._newsapi.get_top_headlines(
            country=self.country,
            category=self.category,
            page_size=self.page_size,
        )
        published = 0
        for article in response.get("articles") or []:
            record = self._to_record(article)
            if record["id"] in self._seen:
                continue
            self._seen.add(record["id"])
            self._producer.send(self.topic, key=record["id"], value=record)
            self._producer.flush()
            published += 1
        print("Wrote {} articles to {}".format(published, self.topic), flush=True)

    def _to_record(self, article: Dict[str, Any]) -> Dict[str, Any]:
        title = article.get("title") or ""
        description = article.get("description") or ""
        content = article.get("content") or ""
        text = "\n\n".join(part for part in (title, description, content) if part)
        source = article.get("source") or {}
        return {
            "id": article.get("url") or title,
            "title": title,
            "description": description,
            "content": content,
            "text": text,
            "url": article.get("url"),
            "author": article.get("author"),
            "published_at": article.get("publishedAt"),
            "source": source.get("name"),
        }

if __name__ == "__main__":
    client = NewsAPIClient()
    client.stream()
    