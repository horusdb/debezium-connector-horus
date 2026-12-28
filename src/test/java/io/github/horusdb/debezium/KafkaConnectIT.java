package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.ConsumerRecord;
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
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.fasterxml.jackson.databind.JsonNode;

/** From a cluster to Kafka's topics: the connector's zip in a Kafka Connect worker. */
class KafkaConnectIT {

    @TempDir
    static Path dir;
    private static HorusCluster cluster;
    private static KafkaConnect connect;

    private String name; // of the keyspace, the connector and the topics' prefix

    @BeforeAll
    static void start() throws Exception {
        Assumptions.assumeTrue(HorusCluster.binary() != null, "HORUS_BIN is not set");
        Assumptions.assumeTrue(KafkaConnect.home() != null, "KAFKA_HOME is not set");
        cluster = new HorusCluster(dir.resolve("cluster"), 3);
        connect = new KafkaConnect(dir.resolve("kafka"));
    }

    @AfterAll
    static void stop() throws Exception {
        if (connect != null) {
            connect.close();
        }
        if (cluster != null) {
            cluster.close();
        }
    }

    @BeforeEach
    void createTable(TestInfo test) {
        name = test.getTestMethod().orElseThrow().getName().toLowerCase();
        cql("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        cql("CREATE TABLE %s.t (p int PRIMARY KEY, v int) WITH transactional_mode = 'full' AND cdc = true");
    }

    @AfterEach
    void deleteConnector() throws Exception {
        connect.request("DELETE", "/connectors/" + name, null);
        cql("DROP KEYSPACE %s");
    }

    private void cql(String statement) {
        cluster.cql.execute(SimpleStatement.newInstance(statement.replace("%s", name)).setConsistencyLevel(DefaultConsistencyLevel.QUORUM));
    }

    /** Creates the connector, or changes its configuration. */
    private KafkaConnect.Response configure(int tasks, String... options) throws Exception {
        Map<String, String> config = new HashMap<>(Map.of(
                "connector.class", HorusConnector.class.getName(),
                "tasks.max", String.valueOf(tasks),
                "topic.prefix", name,
                "database.hostname", cluster.hosts(),
                "database.port", String.valueOf(HorusCluster.STREAM_PORT),
                "table.include.list", name + "\\..*",
                "heartbeat.interval.ms", "500"));
        for (int i = 0; i < options.length; i += 2) {
            config.put(options[i], options[i + 1]);
        }
        // (409: the workers are sharing out the tasks, as they do after a start.)
        return Awaitility.await().atMost(Duration.ofSeconds(60))
                .until(() -> connect.request("PUT", "/connectors/" + name + "/config", config), r -> r.status() != 409);
    }

    private void awaitRunning(int tasks) {
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            JsonNode status = connect.request("GET", "/connectors/" + name + "/status", null).body();
            assertThat(status.path("connector").path("state").asText()).as("%s", status).isEqualTo("RUNNING");
            assertThat(status.path("tasks")).as("%s", status).hasSize(tasks).allMatch(t -> t.path("state").asText().equals("RUNNING"));
        });
    }

    private List<ConsumerRecord<String, String>> await(int count) {
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> connect.messages(name + "." + name + ".t").size() >= count);
        return connect.messages(name + "." + name + ".t");
    }

    private static JsonNode payload(String message) {
        return Json.parse(message).get("payload");
    }

    /** A message as text: its operation, key and rows. */
    private static String text(ConsumerRecord<String, String> r) {
        String key = payload(r.key()).toString();
        if (r.value() == null) {
            return "tombstone " + key;
        }
        JsonNode value = payload(r.value());
        return value.get("op").asText() + " " + key + " " + value.get("before") + " " + value.get("after");
    }

    @Test
    void copyThenChanges() throws Exception {
        cql("INSERT INTO %s.t (p, v) VALUES (1, 1)");
        assertThat(configure(1).status()).isEqualTo(201);
        await(1);
        awaitRunning(1);
        cql("UPDATE %s.t SET v = 2 WHERE p = 1");
        cql("DELETE FROM %s.t WHERE p = 1");
        cql("INSERT INTO %s.t (p, v) VALUES (1, 3)");
        assertThat(await(5).stream().map(KafkaConnectIT::text)).containsExactly(
                "r {\"p\":1} null {\"p\":1,\"v\":1}",
                "u {\"p\":1} {\"p\":1,\"v\":1} {\"p\":1,\"v\":2}",
                "d {\"p\":1} {\"p\":1,\"v\":2} null",
                "tombstone {\"p\":1}",
                "c {\"p\":1} null {\"p\":1,\"v\":3}");
    }

    @Test
    void refusesAWrongConfiguration() throws Exception {
        for (String[] wrong : new String[][]{
                { "database.port", "1", "Unable to read the change stream" },
                { "table.include.list", ",", "It has no expression" },
                { "table.include.list", "shop\\", "Unterminated escape sequence" },
                { "provide.transaction.metadata", "true", "there can only be one task" },
        }) {
            KafkaConnect.Response response = configure(2, wrong[0], wrong[1]);
            assertThat(response.status()).as("%s", response).isEqualTo(400);
            assertThat(response.body().get("message").asText()).contains(wrong[2]);
        }
        assertThat(connect.request("GET", "/connectors/" + name, null).status()).isEqualTo(404);
    }

    /** Every change arrives, those of each row in their order, some of them again after a kill. */
    @Test
    void missesNothingAsTheWorkerDiesAndTasksChange() throws Exception {
        configure(1);
        // The first position is saved: without it, the worker would begin again with a copy, which lacks the changes until then.
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> !connect.request("GET", "/connectors/" + name + "/offsets", null)
                .body().path("offsets").path(0).path("offset").path("position").isMissingNode());

        Map<Integer, List<Integer>> written = new ConcurrentHashMap<>();
        AtomicInteger count = new AtomicInteger();
        AtomicBoolean done = new AtomicBoolean();
        ExecutorService writer = Executors.newSingleThreadExecutor();
        try {
            Future<?> writing = writer.submit(() -> {
                for (int v = 0; !done.get(); v++) {
                    cql("UPDATE %s.t SET v = " + v + " WHERE p = " + v % 40);
                    written.computeIfAbsent(v % 40, p -> new ArrayList<>()).add(v);
                    count.incrementAndGet();
                }
            });
            for (int tasks : new int[]{ 4, 2 }) {
                awaitWritten(writing, count, 200);
                connect.killWorker();
                awaitWritten(writing, count, 200); // while nothing reads
                connect.startWorker();
                awaitWritten(writing, count, 200);
                assertThat(configure(tasks).status()).isEqualTo(200);
                awaitRunning(tasks);
            }
            awaitWritten(writing, count, 200);
            done.set(true);
            writing.get(60, TimeUnit.SECONDS);
        }
        finally {
            done.set(true);
            writer.shutdown();
        }

        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Map<Integer, LinkedHashSet<Integer>> received = new HashMap<>();
            for (var r : connect.messages(name + "." + name + ".t")) {
                received.computeIfAbsent(payload(r.key()).get("p").asInt(), p -> new LinkedHashSet<>())
                        .add(payload(r.value()).get("after").get("v").asInt());
            }
            written.forEach((p, values) -> assertThat(received.getOrDefault(p, new LinkedHashSet<>())).as("row " + p).containsExactlyElementsOf(values));
        });
        System.out.println(count + " changes written, " + connect.messages(name + "." + name + ".t").size() + " messages in the topic");
    }

    private static void awaitWritten(Future<?> writing, AtomicInteger count, int more) {
        int enough = count.get() + more;
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> writing.isDone() || count.get() >= enough);
        assertThat(writing.isDone()).as("the writer failed").isFalse();
    }
}
