/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.ObjectInputStream;
import java.io.StreamCorruptedException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.io.TempDir;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.DriverException;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;

import io.debezium.embedded.Connect;
import io.debezium.engine.DebeziumEngine;

/** The connector, in Debezium's embedded engine, against a cluster. */
class HorusConnectorIT {

    @TempDir
    static Path dir;
    private static HorusCluster cluster;

    private final Map<String, String> options = new HashMap<>();
    private String ks;
    private Connector connector;

    @BeforeAll
    static void startCluster() throws Exception {
        Assumptions.assumeTrue(HorusCluster.binary() != null, "HORUS_BIN is not set");
        cluster = new HorusCluster(dir.resolve("cluster"), 3);
    }

    @AfterAll
    static void stopCluster() throws Exception {
        if (cluster != null) {
            cluster.close();
        }
    }

    @BeforeEach
    void createKeyspace(TestInfo test) {
        ks = test.getTestMethod().orElseThrow().getName().toLowerCase();
        cql("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        options.put("table.include.list", ks + "\\..*");
        options.put("heartbeat.interval.ms", "100");
    }

    @AfterEach
    void stop() throws Exception {
        if (connector != null) {
            connector.close();
        }
        cql("DROP KEYSPACE %s");
    }

    private void cql(String statement) {
        cluster.cql.execute(SimpleStatement.newInstance(statement.replace("%s", ks)).setConsistencyLevel(DefaultConsistencyLevel.QUORUM));
    }

    private void table(String name, String columns) {
        cql("CREATE TABLE %s." + name + " (" + columns + ") WITH transactional_mode = 'full' AND cdc = true");
    }

    /** Starts the connector, from the offset the last one of this test left. */
    private Connector start() throws Exception {
        if (connector != null) {
            connector.close();
        }
        return connector = new Connector(dir.resolve(ks + ".offsets"), options);
    }

    /** A connector and the messages it sent. */
    private static final class Connector implements AutoCloseable {
        private final List<SourceRecord> all = new CopyOnWriteArrayList<>();
        private final ExecutorService executor = Executors.newSingleThreadExecutor();
        private final DebeziumEngine<?> engine;
        private volatile Throwable failure;

        Connector(Path offsets, Map<String, String> options) {
            Properties p = new Properties();
            p.setProperty("name", "test");
            p.setProperty("connector.class", HorusConnector.class.getName());
            p.setProperty("offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore");
            p.setProperty("offset.storage.file.filename", offsets.toString());
            p.setProperty("offset.flush.interval.ms", "0");
            p.setProperty("topic.prefix", "h");
            p.setProperty("database.hostname", cluster.hosts());
            p.setProperty("database.port", String.valueOf(HorusCluster.STREAM_PORT));
            p.putAll(options);
            engine = DebeziumEngine.create(Connect.class).using(p)
                    .notifying(e -> all.add(((io.debezium.engine.ChangeEvent<SourceRecord, SourceRecord>) (Object) e).value()))
                    .using((success, message, error) -> failure = success ? null : error == null ? new RuntimeException(message) : error)
                    .build();
            executor.execute(engine);
        }

        List<SourceRecord> of(String topic) {
            return all.stream().filter(r -> r.topic().equals(topic)).toList();
        }

        /** Waits for a number of messages in a topic, and checks that there are no more. */
        List<SourceRecord> await(String topic, int count) throws Exception {
            until(() -> of(topic).size() >= count);
            Thread.sleep(200);
            assertThat(of(topic)).hasSize(count);
            return of(topic);
        }

        void until(java.util.concurrent.Callable<Boolean> condition) {
            Awaitility.await().atMost(Duration.ofSeconds(40)).pollInterval(Duration.ofMillis(20)).until(() -> {
                assertThat(failure).isNull();
                return condition.call();
            });
        }

        void awaitThat(org.awaitility.core.ThrowingRunnable assertion) {
            Awaitility.await().atMost(Duration.ofSeconds(40)).untilAsserted(assertion);
            assertThat(failure).isNull();
        }

        /** Waits until the stream has begun, and its position is saved. */
        Connector begun() {
            return begun(1);
        }

        Connector begun(int slices) {
            until(() -> of("__debezium-heartbeat.h").stream().map(SourceRecord::sourcePartition).distinct().count() == slices);
            return this;
        }

        @Override
        public void close() throws Exception {
            if (executor.isShutdown()) {
                return;
            }
            if (failure == null) { // (it closes by itself otherwise)
                engine.close();
            }
            executor.shutdown();
            assertThat(executor.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        }
    }

    /** A message as text: its operation, key and rows. */
    private static String text(SourceRecord r) {
        Struct v = (Struct) r.value();
        if (v == null) {
            return "tombstone " + r.key();
        }
        return v.getString("op") + " " + r.key() + " " + v.getStruct("before") + " " + v.getStruct("after");
    }

    private static List<String> texts(List<SourceRecord> records) {
        return records.stream().map(HorusConnectorIT::text).toList();
    }

    @Test
    void copyThenChanges() throws Exception {
        table("t", "p int, c int, v text, PRIMARY KEY (p, c)");
        cql("INSERT INTO %s.t (p, c, v) VALUES (1, 1, 'a')");
        String topic = "h." + ks + ".t";
        start().await(topic, 1);
        cql("INSERT INTO %s.t (p, c, v) VALUES (1, 2, 'b')");
        cql("UPDATE %s.t SET v = 'c' WHERE p = 1 AND c = 1");
        cql("UPDATE %s.t SET v = null WHERE p = 1 AND c = 1");
        cql("DELETE FROM %s.t WHERE p = 1 AND c = 2");
        List<SourceRecord> records = connector.await(topic, 6);
        assertThat(texts(records)).containsExactly(
                "r Struct{p=1,c=1} null Struct{p=1,c=1,v=a}",
                "u Struct{p=1,c=2} null Struct{p=1,c=2,v=b}",
                "u Struct{p=1,c=1} Struct{p=1,c=1,v=a} Struct{p=1,c=1,v=c}",
                "u Struct{p=1,c=1} Struct{p=1,c=1,v=c} Struct{p=1,c=1}",
                "d Struct{p=1,c=2} Struct{p=1,c=2} null",
                "tombstone Struct{p=1,c=2}");
        Struct copied = ((Struct) records.get(0).value()).getStruct("source");
        assertThat(copied.getString("snapshot")).isEqualTo("true");
        Struct source = ((Struct) records.get(1).value()).getStruct("source");
        assertThat(source.getString("connector")).isEqualTo("horus");
        assertThat(source.getString("snapshot")).isNotEqualTo("true");
        assertThat(source.getString("db")).isEqualTo(ks);
        assertThat(source.getString("keyspace")).isEqualTo(ks);
        assertThat(source.getString("table")).isEqualTo("t");
    }

    /** The last message of a response has its position, which is then not only saved by a heartbeat. */
    @Test
    void copiesOnceWithoutHeartbeats() throws Exception {
        options.put("heartbeat.interval.ms", "0");
        table("t", "p int PRIMARY KEY");
        for (int p = 0; p < 50; p++) {
            cql("INSERT INTO %s.t (p) VALUES (" + p + ")");
        }
        String topic = "h." + ks + ".t";
        start().await(topic, 50);
        start();
        cql("INSERT INTO %s.t (p) VALUES (50)");
        assertThat(texts(connector.await(topic, 1))).containsExactly("u Struct{p=50} null Struct{p=50}");
    }

    /** The empty values that CQL allows of any type, where a message cannot leave them out. */
    @Test
    void emptyValues() throws Exception {
        table("t", "p int, c uuid, m map<int, int>, PRIMARY KEY (p, c)");
        cql("INSERT INTO %s.t (p, c, m) VALUES (1, blobAsUuid(0x), {blobAsInt(0x): 2})");
        Struct row = ((Struct) start().await("h." + ks + ".t", 1).get(0).value()).getStruct("after");
        row.validate();
        assertThat(row.get("c")).isEqualTo("");
        assertThat(row.getMap("m")).isEqualTo(java.util.Collections.singletonMap(null, 2));
    }

    /** To the microsecond: it tells a change that comes again from a new one. */
    @Test
    void timestampIsTheWritetime() throws Exception {
        table("t", "p int PRIMARY KEY, v int");
        start().begun();
        cql("INSERT INTO %s.t (p, v) VALUES (1, 1)");
        Struct source = ((Struct) connector.await("h." + ks + ".t", 1).get(0).value()).getStruct("source");
        assertThat(source.getInt64("ts_us"))
                .isEqualTo(cluster.cql.execute("SELECT writetime(v) FROM " + ks + ".t WHERE p = 1").one().getLong(0));
    }

    @Test
    void types() throws Exception {
        cql("CREATE TYPE %s.addr (street text, nos list<int>)");
        table("t", "id uuid, \"Ck\" timestamp, a ascii, b blob, bo boolean, d date, de decimal, dbl double, du duration, f float, i inet, bi bigint, "
                + "s smallint, ti time, tu timeuuid, tiny tinyint, vi varint, l list<text>, m map<int, text>, st set<int>, tp tuple<int, text>, "
                + "u addr, fm map<text, frozen<addr>>, PRIMARY KEY (id, \"Ck\")");
        start().begun();
        cql("INSERT INTO %s.t (id, \"Ck\", a, b, bo, d, de, dbl, du, f, i, bi, s, ti, tu, tiny, vi, l, m, st, tp, u, fm) VALUES ("
                + "11111111-1111-1111-1111-111111111111, 1234, 'x', 0x01ff, true, '1970-01-03', 1.50, 2.5, 1mo2d3h, 1.25, '10.0.0.1', 9007199254740993, "
                + "-3, '00:00:01', 8e14e760-7fa8-11eb-bc66-000000000001, 4, 12345678901234567890, ['a', 'é'], {1: 'one'}, {3, 1}, (7, 'seven'), "
                + "{street: 'S', nos: [1, 2]}, {'home': {street: 'H'}})");
        SourceRecord r = connector.await("h." + ks + ".t", 1).get(0);
        assertThat(r.key().toString()).isEqualTo("Struct{id=11111111-1111-1111-1111-111111111111,Ck=1234}");
        Struct v = ((Struct) r.value()).getStruct("after");
        v.validate();
        assertThat(v.get("a")).isEqualTo("x");
        assertThat(v.get("b")).isEqualTo(ByteBuffer.wrap(new byte[]{ 1, -1 }));
        assertThat(v.get("bo")).isEqualTo(true);
        assertThat(v.get("d")).isEqualTo(2);
        assertThat(v.getStruct("de").getInt32("scale")).isEqualTo(2);
        assertThat(v.get("dbl")).isEqualTo(2.5);
        assertThat(v.get("du")).isEqualTo("1mo2d3h");
        assertThat(v.get("f")).isEqualTo(1.25f);
        assertThat(v.get("i")).isEqualTo("10.0.0.1");
        assertThat(v.get("bi")).isEqualTo(9007199254740993L);
        assertThat(v.get("s")).isEqualTo((short) -3);
        assertThat(v.get("ti")).isEqualTo(1_000_000_000L);
        assertThat(v.get("tu")).isEqualTo("8e14e760-7fa8-11eb-bc66-000000000001");
        assertThat(v.get("tiny")).isEqualTo((byte) 4);
        assertThat(v.get("vi")).isEqualTo(new BigDecimal("12345678901234567890"));
        assertThat(v.get("l")).isEqualTo(List.of("a", "é"));
        assertThat(v.get("m")).isEqualTo(Map.of(1, "one"));
        assertThat(v.get("st")).isEqualTo(List.of(1, 3));
        assertThat(v.get("tp").toString()).isEqualTo("Struct{field1=7,field2=seven}");
        assertThat(v.get("u").toString()).isEqualTo("Struct{street=S,nos=[1, 2]}");
        assertThat(v.getMap("fm").toString()).isEqualTo("{home=Struct{street=H}}");
    }

    @Test
    void staticColumns() throws Exception {
        table("t", "p int, c int, s int static, v int, PRIMARY KEY (p, c)");
        start().begun();
        cql("UPDATE %s.t SET s = 5 WHERE p = 1");
        cql("INSERT INTO %s.t (p, c, v) VALUES (1, 1, 6)");
        assertThat(texts(connector.await("h." + ks + ".t", 2))).containsExactlyInAnyOrder(
                "c Struct{p=1} null Struct{p=1,s=5}",
                "u Struct{p=1,c=1} null Struct{p=1,c=1,v=6}");
    }

    @Test
    void definitionChanges() throws Exception {
        options.put("skipped.operations", "none");
        table("t", "p int PRIMARY KEY, v int");
        start().begun();
        String topic = "h." + ks + ".t";
        cql("INSERT INTO %s.t (p, v) VALUES (1, 1)");
        connector.await(topic, 1);
        cql("ALTER TABLE %s.t ADD w text");
        cql("INSERT INTO %s.t (p, v, w) VALUES (2, 2, 'w')");
        connector.await(topic, 2);
        cql("TRUNCATE %s.t");
        cql("INSERT INTO %s.t (p, v) VALUES (3, 3)");
        connector.await(topic, 4);
        cql("DROP TABLE %s.t");
        table("t", "p text PRIMARY KEY");
        table("later", "p int PRIMARY KEY");
        cql("INSERT INTO %s.t (p) VALUES ('four')");
        cql("INSERT INTO %s.later (p) VALUES (5)");
        assertThat(texts(connector.await(topic, 5))).containsExactly(
                "u Struct{p=1} null Struct{p=1,v=1}",
                "u Struct{p=2} null Struct{p=2,v=2,w=w}",
                "t null null null",
                "c Struct{p=3} null Struct{p=3,v=3}",
                "u Struct{p=four} null Struct{p=four}");
        assertThat(texts(connector.await("h." + ks + ".later", 1))).containsExactly("u Struct{p=5} null Struct{p=5}");
    }

    /** Several streams of a table, each with its definition of it, and what the metrics say of them. */
    @Test
    void manyTasks() throws Exception {
        options.put("tasks.max", "3");
        table("t", "p int PRIMARY KEY, v int");
        for (int p = 0; p < 50; p++) {
            cql("INSERT INTO %s.t (p, v) VALUES (" + p + ", 0)");
        }
        String topic = "h." + ks + ".t";
        start().begun(4).await(topic, 50);
        assertThat(connector.of(topic).stream().map(SourceRecord::sourcePartition).distinct()).hasSize(4);
        ExecutorService writer = Executors.newSingleThreadExecutor();
        AtomicInteger written = new AtomicInteger();
        var writing = writer.submit(() -> {
            for (int p = 0; p < 400; p++) {
                cql("UPDATE %s.t SET v = " + p + " WHERE p = " + p % 50);
                written.incrementAndGet();
            }
        });
        for (int i = 1; i <= 3; i++) {
            int n = i * 100;
            connector.until(() -> written.get() >= n);
            cql(i == 2 ? "ALTER TABLE %s.t DROP w1" : "ALTER TABLE %s.t ADD w" + i + " text");
        }
        writing.get(60, TimeUnit.SECONDS);
        writer.shutdown();
        List<SourceRecord> changes = connector.await(topic, 450).subList(50, 450);
        Map<Object, List<Integer>> perRow = new HashMap<>();
        changes.forEach(r -> perRow.computeIfAbsent(((Struct) r.key()).get("p"), p -> new ArrayList<>()).add(value(r).orElseThrow()));
        perRow.forEach((p, values) -> assertThat(values).isSorted().hasSize(8));

        long rows = 0;
        for (int task = 0; task < 3; task++) {
            assertThat(metric(task, "Copying")).isEqualTo(false);
            assertThat((Long) metric(task, "MilliSecondsBehindEverything")).isBetween(0L, 30_000L);
            assertThat(((javax.management.openmbean.TabularData) metric(task, "CopiedPercent")).get(new Object[]{ ks + ".t" }).get("value")).isEqualTo(100.0);
            rows += (Long) ((javax.management.openmbean.TabularData) metric(task, "CopiedRows")).get(new Object[]{ ks + ".t" }).get("value");
        }
        assertThat(rows).isEqualTo(50);

        // What needs a single stream is refused, also once there is one task again.
        connector.close();
        options.put("skipped.operations", "none");
        Connector refused = start();
        Awaitility.await().until(() -> refused.failure != null);
        assertThat(refused.failure).hasMessageContaining("there can only be one task");
        options.put("tasks.max", "1");
        Connector refusedToo = start();
        Awaitility.await().until(() -> refusedToo.failure != null);
        assertThat(refusedToo.failure).hasStackTraceContaining("delete its offsets");
        connector = null;
    }

    /** Without a quorum, nothing moves on: that is in the log and the metrics, and it goes on once there is one again. */
    @Test
    void stuck() throws Exception {
        options.put("internal.offset.activity.monitor.interval.ms", "8000");
        options.put("database.hostname", HorusCluster.host(0));
        table("t", "p int PRIMARY KEY");
        start().begun().until(() -> !(Boolean) metric(0, "Copying"));
        var logger = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger("io.debezium.pipeline.monitor");
        var log = new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
        log.start();
        logger.addAppender(log);
        cluster.kill(1);
        cluster.kill(2);
        try {
            connector.until(() -> List.copyOf(log.list).stream().anyMatch(e -> e.getFormattedMessage().contains("The change stream is stuck")));
            assertThat((Long) metric(0, "MilliSecondsBehindEverything")).isGreaterThan(7_000);
        }
        finally {
            logger.detachAppender(log);
            cluster.start(1);
            cluster.start(2);
        }
        connector.awaitThat(() -> cql("INSERT INTO %s.t (p) VALUES (1)"));
        connector.until(() -> !connector.of("h." + ks + ".t").isEmpty());
        connector.until(() -> (Long) metric(0, "MilliSecondsBehindEverything") < 7_000);
    }

    private static Object metric(int task, String name) throws Exception {
        return java.lang.management.ManagementFactory.getPlatformMBeanServer().getAttribute(
                new javax.management.ObjectName("debezium.horus:type=connector-metrics,context=streaming,server=h,task=" + task), name);
    }

    /** Without a copy, and nothing sent yet: what changes while the connector is away is not missed. */
    @Test
    void noData() throws Exception {
        options.put("snapshot.mode", "no_data");
        table("t", "p int PRIMARY KEY");
        cql("INSERT INTO %s.t (p) VALUES (1)");
        start().begun().close();
        cql("INSERT INTO %s.t (p) VALUES (2)");
        assertThat(texts(start().await("h." + ks + ".t", 1))).containsExactly("u Struct{p=2} null Struct{p=2}");
    }

    /** Tables that the filters let in later begin with a copy, as new ones; the others go on. */
    @Test
    void tableIsIncludedLater() throws Exception {
        for (String t : List.of("a", "b")) {
            table(t, "p int PRIMARY KEY");
            cql("INSERT INTO %s." + t + " (p) VALUES (1)");
        }
        options.put("table.include.list", ks + ".A,other.x");
        start().begun().await("h." + ks + ".a", 1);
        cql("INSERT INTO %s.b (p) VALUES (2)");
        cql("INSERT INTO %s.a (p) VALUES (2)");
        connector.await("h." + ks + ".a", 2);
        assertThat(connector.of("h." + ks + ".b")).isEmpty();
        options.put("table.include.list", ks + "\\..*");
        start();
        beganWithACopy();
    }

    @Test
    void tableIsNoLongerExcluded() throws Exception {
        for (String t : List.of("a", "b")) {
            table(t, "p int PRIMARY KEY");
            cql("INSERT INTO %s." + t + " (p) VALUES (1)");
        }
        options.remove("table.include.list");
        options.put("table.exclude.list", ks + ".b");
        start().begun().await("h." + ks + ".a", 1);
        cql("INSERT INTO %s.b (p) VALUES (2)");
        cql("INSERT INTO %s.a (p) VALUES (2)");
        connector.await("h." + ks + ".a", 2);
        assertThat(connector.of("h." + ks + ".b")).isEmpty();
        options.remove("table.exclude.list");
        start();
        beganWithACopy();
    }

    private void beganWithACopy() throws Exception {
        assertThat(texts(connector.await("h." + ks + ".b", 2)))
                .containsExactlyInAnyOrder("r Struct{p=1} null Struct{p=1}", "r Struct{p=2} null Struct{p=2}");
        assertThat(connector.of("h." + ks + ".a")).allMatch(r -> !text(r).startsWith("r"));
    }

    @Test
    void transactions() throws Exception {
        options.put("provide.transaction.metadata", "true");
        options.put("snapshot.mode", "no_data");
        table("a", "p int PRIMARY KEY");
        table("b", "p int PRIMARY KEY");
        start().begun();
        cql("BEGIN TRANSACTION INSERT INTO %s.a (p) VALUES (1); INSERT INTO %s.a (p) VALUES (2); INSERT INTO %s.b (p) VALUES (3); COMMIT TRANSACTION");
        List<SourceRecord> ends = connector.await("h.transaction", 2);
        Struct begin = (Struct) ends.get(0).value();
        Struct end = (Struct) ends.get(1).value();
        assertThat(begin.getString("status")).isEqualTo("BEGIN");
        assertThat(end.getString("status")).isEqualTo("END");
        assertThat(end.getInt64("event_count")).isEqualTo(3);
        Set<Object> ids = new HashSet<>(List.of(begin.get("id"), end.get("id")));
        for (String t : List.of("a", "b")) {
            for (SourceRecord r : connector.await("h." + ks + "." + t, t.equals("a") ? 2 : 1)) {
                ids.add(((Struct) r.value()).getStruct("transaction").get("id"));
                ids.add(((Struct) r.value()).getStruct("source").get("transaction"));
            }
        }
        assertThat(ids).hasSize(1);
    }

    /** Every acknowledged write arrives. */
    @Test
    void missesNoChange() throws Exception {
        options.put("snapshot.mode", "no_data");
        missesNothing(true, 1);
    }

    /** (A write from before the copy may have been overwritten by then: only the rows are compared.) */
    @Test
    void missesNoCopiedRow() throws Exception {
        missesNothing(false, 1);
    }

    /** The slices are split when there are more tasks, and shared by fewer. */
    @Test
    void missesNoChangeAsTasksChange() throws Exception {
        options.put("snapshot.mode", "no_data");
        missesNothing(true, 1, 4, 2, 3, 8, 1);
    }

    @Test
    void missesNoCopiedRowAsTasksChange() throws Exception {
        missesNothing(false, 2, 8);
    }

    /**
     * Nodes are killed, and the connector starts again, at times from an older offset (as after a crash), under writes:
     * the messages end up with the table's rows.
     */
    /**
     * Copies the offsets, if the engine is not just writing them: it does so in place, and reads a file that was cut off as
     * no offsets at all, to begin from now on.
     */
    private static boolean copyOffsets(Path from, Path to) throws Exception {
        if (!Files.exists(from)) {
            return false;
        }
        byte[] file = Files.readAllBytes(from);
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(file))) {
            if (((Map<?, ?>) in.readObject()).isEmpty()) {
                return false;
            }
        }
        catch (EOFException | StreamCorruptedException e) {
            return false;
        }
        Files.write(to, file);
        return true;
    }

    private void missesNothing(boolean everyWrite, int... tasks) throws Exception {
        table("t", "p int, c int, v int, PRIMARY KEY (p, c)");
        String topic = "h." + ks + ".t";
        if (everyWrite) {
            options.put("tasks.max", String.valueOf(tasks[0]));
            start().begun(tasks[0]);
        }
        int slices = 1;
        AtomicBoolean done = new AtomicBoolean();
        AtomicInteger value = new AtomicInteger();
        Set<Integer> acknowledged = ConcurrentHashMap.newKeySet();
        ExecutorService writers = Executors.newFixedThreadPool(4);
        for (int w = 0; w < 4; w++) {
            writers.execute(() -> {
                while (!done.get()) {
                    int v = value.incrementAndGet();
                    try {
                        if (v % 7 == 0) {
                            cql("DELETE FROM %s.t WHERE p = " + v % 11);
                        }
                        else {
                            cql("INSERT INTO %s.t (p, c, v) VALUES (" + v % 11 + ", " + v % 5 + ", " + v + ")");
                            acknowledged.add(v);
                        }
                    }
                    catch (DriverException e) {
                        // (a node was killed)
                    }
                }
            });
        }
        List<SourceRecord> received = new ArrayList<>();
        Path offsets = dir.resolve(ks + ".offsets");
        Path older = dir.resolve(ks + ".older");
        for (int round = 0; round < 6; round++) {
            options.put("tasks.max", String.valueOf(tasks[round % tasks.length]));
            while (slices < tasks[round % tasks.length]) {
                slices *= 2;
            }
            start();
            if (round % 2 == 0) {
                cluster.kill(round / 2);
                Thread.sleep(700);
                cluster.start(round / 2);
            }
            connector.begun(slices);
            connector.until(() -> copyOffsets(offsets, older));
            Thread.sleep(700);
            connector.close();
            received.addAll(connector.of(topic));
            if (round % 3 == 1) {
                Files.copy(older, offsets, StandardCopyOption.REPLACE_EXISTING);
            }
        }
        start();
        done.set(true);
        writers.shutdown();
        assertThat(writers.awaitTermination(60, TimeUnit.SECONDS)).isTrue();

        connector.awaitThat(() -> {
            Set<Integer> missing = new HashSet<>(everyWrite ? acknowledged : Set.of());
            received.forEach(r -> value(r).ifPresent(missing::remove));
            connector.of(topic).forEach(r -> value(r).ifPresent(missing::remove));
            assertThat(missing).isEmpty();
        });
        Map<String, Integer> table = new HashMap<>();
        cluster.cql.execute(SimpleStatement.newInstance("SELECT p, c, v FROM " + ks + ".t").setConsistencyLevel(DefaultConsistencyLevel.QUORUM))
                .forEach(r -> table.put(r.getInt(0) + "/" + r.getInt(1), r.getInt(2)));
        connector.awaitThat(() -> {
            // The last change of each row, by its timestamp.
            Map<Object, Struct> last = new HashMap<>();
            for (SourceRecord r : java.util.stream.Stream.concat(received.stream(), connector.of(topic).stream()).toList()) {
                if (r.value() instanceof Struct v) {
                    last.merge(r.key(), v, (a, b) -> time(b) >= time(a) ? b : a);
                }
            }
            Map<String, Integer> rows = new HashMap<>();
            last.forEach((k, v) -> {
                if (v.getStruct("after") != null) {
                    rows.put(((Struct) k).get("p") + "/" + ((Struct) k).get("c"), v.getStruct("after").getInt32("v"));
                }
            });
            assertThat(rows).isEqualTo(table);
        });
        System.out.printf("%d writes acknowledged, %d messages received%n", acknowledged.size(), received.size() + connector.of(topic).size());
        assertThat(acknowledged.size()).isGreaterThan(100);
    }

    private static long time(Struct value) {
        return value.getStruct("source").getInt64("ts_us");
    }

    private static java.util.Optional<Integer> value(SourceRecord r) {
        Struct after = r.value() == null ? null : ((Struct) r.value()).getStruct("after");
        return java.util.Optional.ofNullable(after).map(a -> a.getInt32("v"));
    }
}
