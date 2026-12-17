set -e

TOPIC_NAME="$1"
BOOTSTRAP_SERVER=${2:-"localhost:9092"}

./kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --delete --topic "$TOPIC_NAME"
echo "Deleted topic '$TOPIC_NAME'."
