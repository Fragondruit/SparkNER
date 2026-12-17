"""Consume articles from Kafka, count named entities via spaCy, and publish counts to Kafka."""

import sys
from typing import List, Optional

import spacy
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, explode, from_json, lit, to_json, udf, map_from_entries, collect_list, struct
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

# Global lazy cache, because I am also lazy
# On worker nodes so spacy isn't reloaded per 
# row or serialized from the driver
_NE_MODEL = None

def _extract_entities(text: Optional[str]) -> List[str]:
    """Extract named entity strings from text using spaCy's en_core_web_sm model."""
    if not text:
        return []
    global _NE_MODEL
    if _NE_MODEL is None:
        _NE_MODEL = spacy.load("en_core_web_sm")
    doc = _NE_MODEL(text)
    return [ent.text.strip() for ent in doc.ents if ent.text.strip()]


class NamedEntityResolverApp:
    """PySpark Structured Streaming application to count named entities from Kafka."""

    def __init__(
        self,
        input_topic: str = "topic1",
        output_topic: str = "topic2",
        bootstrap_servers: str = "localhost:9092",
        subscribe_type: str = "subscribe",
        trigger_interval: str = "10 seconds",
        checkpoint_location: str = "/tmp/spark-checkpoint-ner",
    ) -> None:
        self.input_topic = input_topic
        self.output_topic = output_topic
        self.bootstrap_servers = bootstrap_servers
        self.subscribe_type = subscribe_type
        self.trigger_interval = trigger_interval
        self.checkpoint_location = checkpoint_location

        self.spark = (
            SparkSession.builder
            .appName("NamedEntityResolverApp")
            .getOrCreate()
        )
        self.spark.sparkContext.setLogLevel("ERROR")

    @staticmethod
    def _article_schema() -> StructType:
        return StructType([
            StructField("id", StringType(), True),
            StructField("title", StringType(), True),
            StructField("description", StringType(), True),
            StructField("content", StringType(), True),
            StructField("text", StringType(), True),
            StructField("url", StringType(), True),
            StructField("author", StringType(), True),
            StructField("published_at", StringType(), True),
            StructField("source", StringType(), True),
        ])

    # TODO: unused for now
    def _write_counts_to_kafka_summary(self, batch_df: DataFrame, batch_id: int) -> None:
        """Write the running entity counts to the output Kafka topic at trigger time."""
        if batch_df.isEmpty():
            return

        # We will CHOOSE to send a single summary JSON message 
        # per trigger containing all {entity: count} pairs
        summary_df = (
            batch_df.agg(
                to_json(
                    map_from_entries(collect_list(struct(col("entity"), col("count"))))
                ).alias("value")
            )
            .withColumn("key", lit(str(batch_id)))
        )

        (
            summary_df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", self.bootstrap_servers)
            .option("topic", self.output_topic)
            .save()
        )

    def _write_counts_to_kafka(self, batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        (
            batch_df.select(
                col("entity").cast("string").alias("key"),
                to_json(struct(col("entity"), col("count"))).alias("value"),
            )
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", self.bootstrap_servers)
            .option("topic", self.output_topic)
            .save()
        )

    def stream(self) -> None:
        """Start the structured streaming query and await termination."""
        raw_df = (
            self.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", self.bootstrap_servers)
            .option(self.subscribe_type, self.input_topic)
            .option("startingOffsets", "earliest")
            .load()
            .selectExpr("CAST(value AS STRING) as json_payload")
        )

        parsed_df = raw_df.select(
            from_json(col("json_payload"), self._article_schema()).alias("data")
        ).select("data.*")

        extract_entities_udf = udf(_extract_entities, ArrayType(StringType()))

        # TODO: Expand named entity recognition to include additional fields such as
        # 'description', 'content', or 'text' instead of only extracting from 'title'.
        entities_df = parsed_df.select(
            explode(extract_entities_udf(col("title"))).alias("entity")
        )

        # Here, generate running named entity count
        entity_counts = entities_df.groupBy("entity").count()

        query = (
            entity_counts.writeStream
            .outputMode("complete")
            .trigger(processingTime=self.trigger_interval)
            .option("checkpointLocation", self.checkpoint_location)
            .foreachBatch(self._write_counts_to_kafka)
            .start()
        )

        query.awaitTermination()


if __name__ == "__main__":
    # Supports default arguments (`spark-submit named_entity_resolver_app.py`)
    # or CLI args (`spark-submit named_entity_resolver_app.py localhost:9092 subscribe topic1 topic2`)
    bootstrap_servers = sys.argv[1] if len(sys.argv) > 1 else "localhost:9092"
    subscribe_type = sys.argv[2] if len(sys.argv) > 2 else "subscribe"
    input_topic = sys.argv[3] if len(sys.argv) > 3 else "topic1"
    output_topic = sys.argv[4] if len(sys.argv) > 4 else "topic2"

    app = NamedEntityResolverApp(
        input_topic=input_topic,
        output_topic=output_topic,
        bootstrap_servers=bootstrap_servers,
        subscribe_type=subscribe_type,
    )
    app.stream()
