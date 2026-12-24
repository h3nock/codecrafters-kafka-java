#!/bin/bash
#
# Checks a Kafka-Lite broker against real Apache Kafka.
#
#   1. A real Kafka broker creates topics and writes messages, then shuts down.
#   2. Kafka-Lite starts on the files that Kafka left on disk.
#   3. Kafka's own command line tools read everything back through Kafka-Lite.
#
# Usage: test/run.sh <command that starts Kafka-Lite>
#   for example: test/run.sh java -jar /tmp/codecrafters-build-kafka-java/codecrafters-kafka.jar
#
# The path to a server.properties file is added to the end of the command.
# Set KAFKA_HOME to use a Kafka you already have. Otherwise it is downloaded.

set -euo pipefail
[ $# -gt 0 ] || { echo "Usage: $0 <command that starts Kafka-Lite>"; exit 2; }

KAFKA_VERSION=4.1.1
PORT=19092
CONTROLLER_PORT=19093
SERVER=localhost:$PORT
LONG_NAME=$(printf 'long-topic-name-%.0s' {1..12}) # 192 characters, so its length needs a two-byte varint

work=$(mktemp -d)
broker_pid=
stop_broker() {
  if [ -n "$broker_pid" ]; then
    kill "$broker_pid" 2>/dev/null || true
    while kill -0 "$broker_pid" 2>/dev/null; do sleep 0.1; done
    broker_pid=
  fi
}
trap 'stop_broker; rm -rf "$work"' EXIT

if [ -z "${KAFKA_HOME:-}" ]; then
  KAFKA_HOME=${XDG_CACHE_HOME:-$HOME/.cache}/kafka-lite-test/kafka_2.13-$KAFKA_VERSION
  if [ ! -d "$KAFKA_HOME" ]; then
    echo "Downloading Kafka $KAFKA_VERSION"
    mkdir -p "$(dirname "$KAFKA_HOME")"
    curl -sfL "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/kafka_2.13-$KAFKA_VERSION.tgz" -o "$work/kafka.tgz"
    tar xzf "$work/kafka.tgz" -C "$(dirname "$KAFKA_HOME")"
  fi
fi
export LOG_DIR=$work/kafka-logs # where Kafka's scripts put their own debug logs

wait_for_port() {
  for _ in $(seq 100); do
    if (exec 3<>"/dev/tcp/localhost/$PORT") 2>/dev/null; then return; fi
    kill -0 "$broker_pid" 2>/dev/null || break
    sleep 0.3
  done
  echo "Broker did not start:"; cat "$work/broker.log"; exit 1
}

passed=0
failed=0
# check <name> <expected file> <actual file>
check() {
  if cmp -s "$2" "$3"; then
    echo "ok    $1"
    passed=$((passed + 1))
  else
    echo "FAIL  $1"
    diff "$2" "$3" | head -10 || true
    failed=$((failed + 1))
  fi
}

# consume <topic> <partition> <offset> <how many> <output file>
consume() {
  "$KAFKA_HOME/bin/kafka-console-consumer.sh" --bootstrap-server $SERVER --topic "$1" --partition "$2" \
    --offset "$3" --max-messages "$4" --timeout-ms 10000 > "$5" 2> "$5.err" || cat "$5.err"
}

# ---------------------------------------------------------------- 1. Real Kafka writes the data

cat > "$work/server.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:$CONTROLLER_PORT
listeners=PLAINTEXT://localhost:$PORT,CONTROLLER://localhost:$CONTROLLER_PORT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$work/data
offsets.topic.replication.factor=1
EOF

echo "Writing test data with Apache Kafka"
"$KAFKA_HOME/bin/kafka-storage.sh" format -t "$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid 2>/dev/null)" \
  -c "$work/server.properties" > /dev/null 2>&1
"$KAFKA_HOME/bin/kafka-server-start.sh" "$work/server.properties" > "$work/broker.log" 2>&1 &
broker_pid=$!
disown # so that a plain "wait" below waits for the tools, not for the broker
wait_for_port

topics() { "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server $SERVER "$@" 2>/dev/null; }
create() { topics --create --topic "$@" > /dev/null; }
produce() { "$KAFKA_HOME/bin/kafka-console-producer.sh" --bootstrap-server $SERVER --topic "$@" 2>/dev/null; }

create orders --partitions 1 &
create compressed --partitions 1 &
create empty --partitions 1 &
create "$LONG_NAME" --partitions 1 &
create many-partitions --partitions 3 &
create deleted --partitions 1 &
create segments --partitions 1 --config segment.bytes=1048576 &
wait
topics --delete --topic deleted

seq -f 'order %.0f' 1000 > "$work/orders"
seq -f 'a message that compresses well %.0f' 1000 > "$work/compressed"
echo 'hello from the long topic' > "$work/long"
# About 3 MB in a topic with 1 MB segments, so the log is split over several files.
awk 'BEGIN { pad = sprintf("%300s", ""); gsub(/ /, "x", pad); for (i = 1; i <= 10000; i++) print i, pad }' > "$work/segments"

produce orders < "$work/orders" &
produce compressed --compression-codec gzip < "$work/compressed" &
produce "$LONG_NAME" < "$work/long" &
produce segments < "$work/segments" &
wait
stop_broker

segment_count=$(ls "$work"/data/segments-0/*.log | wc -l)
[ "$segment_count" -gt 1 ] || { echo "Test setup problem: expected several segment files"; exit 1; }

# ---------------------------------------------------------------- 2. Kafka-Lite serves it

echo "Starting Kafka-Lite: $*"
"$@" "$work/server.properties" > "$work/broker.log" 2>&1 &
broker_pid=$!
disown
wait_for_port

# ---------------------------------------------------------------- 3. Kafka's tools read it back

consume orders 0 earliest 1000 "$work/out1" &
consume orders 0 500 500 "$work/out2" &
consume compressed 0 earliest 1000 "$work/out3" &
consume segments 0 earliest 10000 "$work/out4" &
wait
tail -n 500 "$work/orders" > "$work/orders-tail"
check "reads 1000 messages in order" "$work/orders" "$work/out1"
check "starts in the middle of a batch (offset 500)" "$work/orders-tail" "$work/out2"
check "reads gzip-compressed batches" "$work/compressed" "$work/out3"
check "reads 10000 messages across $segment_count segment files" "$work/segments" "$work/out4"

consume "$LONG_NAME" 0 earliest 1 "$work/out5" &
topics --list | sort > "$work/out6" &
"$KAFKA_HOME/bin/kafka-get-offsets.sh" --bootstrap-server $SERVER 2>/dev/null | sort > "$work/out7" &
java -cp "$KAFKA_HOME/libs/*" "$(dirname "$0")/DescribeTopics.java" $SERVER many-partitions orders \
  > "$work/out8" 2> "$work/out8.err" &
wait
check "reads from a topic with a 192-character name" "$work/long" "$work/out5"
printf '%s\n' compressed empty "$LONG_NAME" many-partitions orders segments | sort > "$work/topics"
check "lists topics, without the deleted one" "$work/topics" "$work/out6"
printf '%s\n' compressed:0:1000 empty:0:0 "$LONG_NAME:0:1" many-partitions:{0,1,2}:0 orders:0:1000 segments:0:10000 \
  | sort > "$work/offsets"
check "reports the end offset of every partition" "$work/offsets" "$work/out7"
{ printf 'many-partitions partition %d leader 1 replicas 1\n' 0 1 2; echo 'orders partition 0 leader 1 replicas 1'; } \
  > "$work/described"
check "describes the partitions of two topics" "$work/described" "$work/out8"

echo "$passed passed, $failed failed"
[ "$failed" -eq 0 ]
