/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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

    /** A message as text: its operation, key and rows. */
    private static String text(ConsumerRecord<String, String> r) {
        String key = Writer.payload(r.key()).toString();
        if (r.value() == null) {
            return "tombstone " + key;
        }
        JsonNode value = Writer.payload(r.value());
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
                "d {\"p\":1} {\"p\":1,\"v\":null} null",
                "tombstone {\"p\":1}",
                "u {\"p\":1} null {\"p\":1,\"v\":3}");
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
        // A position from after the copy is saved: with an earlier one, or none, the worker would copy the table again, which
        // lacks the changes until then.
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> connect.request("GET", "/connectors/" + name + "/offsets", null)
                .body().path("offsets").path(0).path("offset").path("position").asText(), p -> !p.isEmpty() && !p.contains("\"copying\""));

        try (Writer writer = new Writer(name + ".t", this::cql)) {
            for (int tasks : new int[]{ 4, 2 }) {
                writer.await(200);
                connect.killWorker();
                writer.await(200); // while nothing reads
                connect.startWorker();
                writer.await(200);
                assertThat(configure(tasks).status()).isEqualTo(200);
                awaitRunning(tasks);
            }
            writer.await(200);
            writer.awaitIn(() -> connect.messages(name + "." + name + ".t"));
        }
    }
}
