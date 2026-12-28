<!--
Copyright 2026 horusdb
SPDX-License-Identifier: Apache-2.0
-->

# Debezium connector for Horus

A Kafka Connect source connector, built on [Debezium](https://debezium.io): it writes every change of a
[Horus](https://github.com/horusdb/horus) cluster's tables to Kafka, in the order they were made to each row. It begins
with a copy of the tables, and goes on with the changes.

## Set up

Horus captures the changes of the tables that ask for it, and serves them on the nodes' change stream port:

```sh
horus -listen-address 10.0.0.1:7000 -change-stream-addr 10.0.0.1:9142 …
```

```sql
CREATE TABLE shop.orders (…) WITH transactional_mode = 'full' AND cdc = true;
```

Build the connector with Java 17 or later and Maven, unpack `target/debezium-connector-horus-*-plugin.zip` into a directory of
Kafka Connect's `plugin.path`, and create a connector:

```sh
mvn package
```

```json
{
  "name": "shop",
  "config": {
    "connector.class": "io.github.horusdb.debezium.HorusConnector",
    "topic.prefix": "prod",
    "database.hostname": "10.0.0.1,10.0.0.2,10.0.0.3",
    "table.include.list": "shop\\..*"
  }
}
```

The changes of `shop.orders` are then in the topic `prod.shop.orders`.

### On Kubernetes

[Strimzi](https://strimzi.io) runs Kafka Connect there. The files in [kind](kind), those of a test, are an example:

- [Dockerfile](kind/Dockerfile): Strimzi's image with the connector, from the folder where its zip is unpacked;
- [horus.yaml](kind/horus.yaml): with [Horus's operator](https://github.com/horusdb/horus-operator), nodes that serve
  their change streams, by `extraArgs: ["-change-stream-addr=:9142"]`;
- [connect.yaml](kind/connect.yaml): the workers, with the image, and the user and password from a secret;
- [connector.yaml](kind/connector.yaml): the connector. `database.hostname` has the names of Horus's pods, which stay when
  their addresses change.

### Without Kafka

[Debezium Server](https://debezium.io/documentation/reference/stable/operations/debezium-server.html) runs the connector
without Kafka Connect, and sends the messages elsewhere: to an HTTP endpoint, Redis, Pub/Sub, Kinesis and others. In its
directory, unpack the zip into `connectors`, and make a directory for the offset (the server does not):

```sh
unzip debezium-connector-horus-*-plugin.zip -d connectors
echo 'EXTRA_CLASS_PATH="$EXTRA_CONNECTOR_DIR/*:"' > connectors/debezium-connector-horus/extra_class_path.sh
mkdir -p data
```

(Its jar alone in `lib` is not enough: the server's Protobuf may be older than the one it needs.) In
`config/application.properties`, the connector's properties come after `debezium.source.`:

```properties
debezium.source.connector.class=io.github.horusdb.debezium.HorusConnector
debezium.source.topic.prefix=prod
debezium.source.database.hostname=10.0.0.1,10.0.0.2,10.0.0.3
debezium.source.table.include.list=shop\\..*
debezium.source.offset.storage.file.filename=data/offsets.dat
debezium.sink.type=http
debezium.sink.http.url=http://my-app/changes
debezium.format.value=json
debezium.format.value.schemas.enable=false
```

```sh
EXTRA_CONNECTOR=horus ./run.sh
```

- The server is one process, with all the tasks: something has to start it again if it fails.
- The offset is in that file: keep it on a disk that stays. Without it, the tables are copied again, and rows deleted
  meanwhile have no `d`.
- Over HTTP, only the messages' values are sent, not their keys and topics: `source` has the table.

## Configuration

| Property | Default | |
|---|---|---|
| `topic.prefix` | | What the names of the topics begin with. The offset is stored by it: do not change it |
| `database.hostname` | | Nodes, separated by commas, as `host` or `host:port`. The connector reads from one, and goes on with another if it fails |
| `database.port` | `9142` | The change stream port, of the nodes given without one |
| `database.user`, `database.password` | | On a cluster with authentication. The user needs `SELECT`, and `UNMASK` if there are masked columns. Tables it may not read are left out |
| `database.tls.enabled` | `false` | |
| `database.tls.ca`, `database.tls.cert`, `database.tls.key` | | PEM files: the CA (those Java trusts if not set), and a client certificate |
| `table.include.list` | all | Regular expressions, separated by commas, of the tables as `keyspace.table` |
| `table.exclude.list` | none | The same, of tables to leave out, instead of `table.include.list`. Horus sends their changes, and the connector drops them |
| `snapshot.mode` | `initial` | `initial`: each table begins with a copy of its rows. `no_data`: only with the changes from now on |
| `provide.transaction.metadata` | `false` | Adds the transaction to each message, and writes the beginning and end of each to `<prefix>.transaction` |
| `skipped.operations` | `t` | `none` to get a message when a table is truncated |
| `heartbeat.interval.ms` | `60000` | How often the position is saved while no table changes. With `0` it may become too old to resume from |
| `decimal.handling.mode` | `precise` | `precise`, `double` or `string`, for `decimal` and `varint` |
| `time.precision.mode` | `adaptive` | `adaptive`, `adaptive_time_microseconds` or `connect` |
| `binary.handling.mode` | `bytes` | `bytes`, `base64`, `base64-url-safe` or `hex`, for `blob` |

Debezium's [common properties](https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-advanced-configuration-properties)
that are not about one database, such as `column.exclude.list`, `tombstones.on.delete` and `max.batch.size`, work too.

A table that the filters let in later begins as a new one does, and the others go on from where they were.

## Tasks

With `tasks.max` greater than 1, the tasks share the tokens, so each reads the changes of a part of the rows of every
table. The tokens are cut in 1, 2, 4 … 64 equal slices, the first number that is enough for the tasks: use one of these
numbers, for all to have as much to do.

`tasks.max` can be changed at any time, and no table is copied again for it. For more tasks, slices are cut in two and
go on from where they were; with fewer, a task reads several.

Two things need all the changes in one stream, and are refused with more than one task, or once there were more:

- `provide.transaction.metadata`: a transaction may change rows that different tasks read;
- the messages of truncated tables (`skipped.operations` without `t`): a task may already send rows from after it when
  another has not sent those from before.

## Messages

They are Debezium's: a key with the primary key, and a value with `before`, `after`, `source`, `op` and `ts_ms`.

| `op` | |
|---|---|
| `r` | A row of a table's copy |
| `c`, `u`, `d` | An insert, update or delete |
| `t` | The table was truncated; see `skipped.operations` |

`before` and `after` are whole rows, but Horus does not read what was there before for two kinds of statements, as they are
faster without:

| Statement | `op` | `before` |
|---|---|---|
| An `INSERT` of all the columns | `u`, also if the row is new | `null` |
| A `DELETE` of a row by its whole primary key | `d`, also if there was no such row | the primary key, with nulls for the others |

A change of static columns has a message of its own, with the partition key and the
static columns only; those of rows do not have them.

`source` has the `keyspace`, the `table`, the `transaction` (with `provide.transaction.metadata`), and the time of the
write, `ts_us`: the same as its `WRITETIME`.

Every change arrives at least once: some come again after a restart, or the failure of a node, with the same `ts_us`.
While a table is copied, changes of rows not yet copied may come too. What holds is the message of a row with the
highest `ts_us`, of those since the table was last truncated: a row written as that happens may have a lower one than it
had before.

If a worker stops while tables are copied, or before Kafka Connect has saved that they are (`offset.flush.interval.ms`, a
minute by default), what is not known to be copied is copied again, as it is then. Changes made in between may be missing:
the last value of each row still comes, but a row that was sent before and is deleted meanwhile may have no `d`. To be sure
after that, delete the topics and the connector's offsets, and begin again.

The message of a truncated table has no key, and as `ts_us` the time the connector heard of it, which may be later than
that of the changes after it: it goes by its place in the topic. With more than one partition, that is not known for the
rows of the others.

No message is sent when a table is dropped, or stops capturing its changes: that is in the log.

If the connector is stopped for longer than Horus keeps the changes, it fails with the message that changes may have been
missed. Delete its offsets to have it begin again with a copy.

### Types

| CQL | Kafka Connect |
|---|---|
| `text`, `ascii`, `inet`, `duration` | `STRING` |
| `boolean`, `tinyint`, `smallint`, `int`, `bigint`, `float`, `double` | `BOOLEAN`, `INT8`, `INT16`, `INT32`, `INT64`, `FLOAT32`, `FLOAT64` |
| `varint` | `Decimal` of scale 0 |
| `decimal` | `io.debezium.data.VariableScaleDecimal` |
| `uuid`, `timeuuid` | `io.debezium.data.Uuid` (`STRING`) |
| `date` | `io.debezium.time.Date` (`INT32`, days) |
| `time` | `io.debezium.time.NanoTime` (`INT64`) |
| `timestamp` | `io.debezium.time.Timestamp` (`INT64`, milliseconds) |
| `blob` | `BYTES` |
| `list`, `set` | `ARRAY` |
| `map` | `MAP` |
| `tuple` | `STRUCT` of `field1`, `field2`, … |
| user-defined type | `STRUCT` named `<prefix>.<keyspace>.<type>` |

## Metrics

Each task has Debezium's [streaming metrics](https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-streaming-metrics)
in JMX, as `debezium.horus:type=connector-metrics,context=streaming,server=<topic.prefix>,task=<task>`, and:

| Attribute | |
|---|---|
| `MilliSecondsBehindEverything` | How long ago everything was read: every change made before then has been received. A few seconds while nothing changes. It grows if nothing is received. `-1` while it is not known: before the first response, and while parts of a table are yet to be copied (see `Copying`) |
| `Copying` | Whether a table is being copied |
| `CopiedPercent` | How much of each table is copied, by its tokens |
| `CopiedRows` | How many rows of each table were copied since the task started |

(Debezium's `MilliSecondsBehindSource` is how late the last change was, and stays the same if none comes.)

If the position of a slice has not moved on for 10 minutes, a warning in the log says "The change stream is stuck". Horus
moves it on every few seconds, also if nothing changes: there may be no quorum of the replicas of some rows. If a node
sends nothing at all for a minute, the connector goes on with another one.

## Limits

- Incremental snapshots (Debezium's signals) are not supported.
- CQL has an "empty" value of every type, such as `blobAsInt(0x)`. It is `null` in the messages. In a primary key it is an
  empty string if the type is one in the messages, and the connector fails if it is not.

## Tests

`mvn verify` runs the unit tests, and those against a cluster of three nodes if `HORUS_BIN` is a `horus` binary:

```sh
(cd ../horus && go build -o /tmp/horus ./cmd/horus)
HORUS_BIN=/tmp/horus mvn verify
```

With `KAFKA_HOME` too, the folder of an unpacked [Kafka](https://kafka.apache.org/downloads), it also runs the plugin's
zip in a Kafka Connect worker, and reads the topics. The logs of Kafka are then in `target/kafka-connect`.

[kind/e2e.sh](kind/e2e.sh) runs the connector on Kubernetes, in a [kind](https://kind.sigs.k8s.io) cluster of its own: it
replaces pods of Horus and of Kafka Connect, and checks that no change is missing.
