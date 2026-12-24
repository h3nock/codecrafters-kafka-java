# Kafka-Lite

A small, read-only Kafka broker in plain Java, with no dependencies. Point it at the files a real Kafka broker left on
disk, and Kafka's own command line tools can list the topics and read the messages through it.

I started it with the [CodeCrafters "Build your own Kafka"](https://codecrafters.io/challenges/kafka) challenge to
learn how Kafka's network protocol and storage work.

## Try it

You need Java 21 or later and Maven.

```sh
./your_program.sh path/to/server.properties
```

It reads `node.id`, `listeners` and `log.dirs` from the file. Without a file it uses port 9092 and
`/tmp/kraft-combined-logs`. Stop the real broker first, because both would use the same port. Then:

```sh
kafka-topics.sh --bootstrap-server localhost:9092 --list
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --partition 0 --offset earliest
```

`--partition` is needed because Kafka-Lite doesn't have consumer groups.

## How it works

| Request | Version | What it does |
| --- | --- | --- |
| ApiVersions | 0-4 | Tells the client what the broker supports |
| Metadata | 12 | Lists brokers, topics and partitions |
| DescribeTopicPartitions | 0 | Lists the partitions of some topics |
| ListOffsets | 6 | Gives the first and last offset of a partition |
| Fetch | 16 | Sends messages from disk |

- `ClientConnection` reads requests from a socket and passes each one to the class named after it. Every client gets
  its own thread.
- `LogDirectory` finds out which topics exist by replaying the `__cluster_metadata` log, where Kafka keeps its own
  state as ordinary records.
- `PartitionLog` finds the right segment file for an offset and copies whole record batches out of it. Batches have the
  same bytes on disk and on the network, so messages are never decoded, and compressed ones just work.

## Tests

```sh
mvn -B package -Ddir=/tmp/codecrafters-build-kafka-java
test/run.sh java -jar /tmp/codecrafters-build-kafka-java/codecrafters-kafka.jar
```

The script starts a real Apache Kafka 4.1.1 (downloaded the first time), writes messages with it and stops it. Then it
starts Kafka-Lite on the same files and compares what Kafka's tools read back. It takes any command that starts a
broker, so it can test a version in another language too.

## Limits

- Read-only: no producing, and no creating topics.
- No consumer groups, so consumers have to name a partition.
- Only tested with Kafka's Java client. Clients built on librdkafka (such as `confluent-kafka` for Python) don't work
  yet, because they expect a broker to support producing.
- Can't find offsets by time, and ignores `read_committed`, so messages from aborted transactions are sent too.
- Can't read metadata snapshots. If Kafka has already deleted the start of its metadata log, Kafka-Lite answers with an
  error in its log and closes the connection.
- Scans segment files from the start instead of using Kafka's index files, so large segments are slow.
