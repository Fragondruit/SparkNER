#!/bin/bash

TOPIC_NAME="$1"
BOOTSTRAP_SERVER="localhost:9092"

./kafka/bin/kafka-console-consumer.sh --topic "$TOPIC_NAME" --from-beginning --bootstrap-server "$BOOTSTRAP_SERVER"
