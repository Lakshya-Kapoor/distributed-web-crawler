#!/bin/sh
# Idempotently create the crawler topics (ARCHITECTURE.md §5).
# Used by the Compose "kafka-init" service and the Kubernetes "kafka-init" Job.
set -eu
BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
JOB_PARTITIONS="${JOB_PARTITIONS:-8}"
TOPICS=/opt/kafka/bin/kafka-topics.sh

echo "waiting for kafka at ${BOOTSTRAP}"
i=0
until $TOPICS --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1; do
  i=$((i + 1))
  [ "$i" -ge 90 ] && { echo "kafka not reachable"; exit 1; }
  sleep 2
done

create() {
  $TOPICS --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 --config "retention.ms=$3"
}
create crawl.submissions 3 604800000
create crawl.jobs "$JOB_PARTITIONS" 604800000
create crawl.discovered 3 604800000
create crawl.dlq 1 2592000000

# Partitions can only grow; make sure crawl.jobs has at least JOB_PARTITIONS.
current=$($TOPICS --bootstrap-server "$BOOTSTRAP" --describe --topic crawl.jobs | grep -c "Partition: " || true)
if [ "$current" -lt "$JOB_PARTITIONS" ]; then
  $TOPICS --bootstrap-server "$BOOTSTRAP" --alter --topic crawl.jobs --partitions "$JOB_PARTITIONS"
fi
$TOPICS --bootstrap-server "$BOOTSTRAP" --describe | grep -E "^Topic:" || true
echo "topics ready"
