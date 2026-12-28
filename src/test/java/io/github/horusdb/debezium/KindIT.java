/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.StreamSupport;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.loadbalancing.NodeDistance;
import com.fasterxml.jackson.databind.JsonNode;

/** The connector on Kubernetes, in Strimzi's Kafka Connect: kind/e2e.sh runs it. */
class KindIT {

    private static final InetSocketAddress NODE = new InetSocketAddress("127.0.0.1", 30042);
    private static final String KAFKA = "localhost:30092";
    private static CqlSession cql;

    @BeforeAll
    static void connect() throws Exception {
        Assumptions.assumeTrue(System.getenv("KIND_E2E") != null, "KIND_E2E is not set");
        JsonNode user = get("secret", "horus-superuser").get("data");
        cql = CqlSession.builder()
                .withAuthCredentials(new String(user.get("username").binaryValue()), new String(user.get("password").binaryValue()))
                .addContactPoint(NODE)
                .withLocalDatacenter("dc1")
                // The other nodes' addresses are only reached from the pods.
                .withNodeDistanceEvaluator((node, dc) -> node.getEndPoint().resolve().equals(NODE) ? null : NodeDistance.IGNORED)
                .withConfigLoader(DriverConfigLoader.programmaticBuilder()
                        .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofSeconds(20)).build())
                .build();
        cql("CREATE KEYSPACE shop WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        cql("CREATE TABLE shop.orders (p int PRIMARY KEY, v int) WITH transactional_mode = 'full' AND cdc = true");
        cql("CREATE TABLE shop.stock (p int PRIMARY KEY, v int) WITH transactional_mode = 'full' AND cdc = true");
    }

    @AfterAll
    static void disconnect() {
        if (cql != null) {
            cql.close();
        }
    }

    private static void cql(String statement) {
        cql.execute(SimpleStatement.newInstance(statement).setConsistencyLevel(DefaultConsistencyLevel.QUORUM));
    }

    private static String kubectl(String input, String... args) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>(List.of("kubectl"));
        command.addAll(List.of(args));
        Process process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try (var in = process.getOutputStream()) {
            in.write(input.getBytes(StandardCharsets.UTF_8));
        }
        String out = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(process.waitFor()).as("%s", command).isZero();
        return out;
    }

    private static JsonNode get(String kind, String name) throws IOException, InterruptedException {
        return Json.parse(kubectl("", "get", kind, name, "-o", "json"));
    }

    /** Waits for the connector's tasks to run, in that many workers at least, and returns the pods they are in. */
    private static List<String> awaitTasks(int workers) {
        // (A worker may go away, or not answer yet, as it is asked.)
        return Awaitility.await().atMost(Duration.ofSeconds(180)).pollInterval(Duration.ofSeconds(1)).ignoreExceptions().until(() -> {
            // (The resource's status is only renewed now and then.)
            JsonNode status = Json.parse(kubectl("", "exec", readyWorker(), "--", "curl", "-s", "localhost:8083/connectors/shop/status"));
            return StreamSupport.stream(status.path("tasks").spliterator(), false).filter(t -> t.path("state").asText().equals("RUNNING"))
                    .map(t -> t.path("worker_id").asText().split("[.:]")[0]).toList();
        }, pods -> pods.size() == 4 && Set.copyOf(pods).size() >= workers);
    }

    private static String readyWorker() throws IOException, InterruptedException {
        String pods = kubectl("", "get", "pods", "-l", "strimzi.io/name=connect-connect", "--field-selector", "status.phase=Running",
                "-o", "jsonpath={.items[?(@.status.containerStatuses[0].ready==true)].metadata.name}");
        assertThat(pods).as("the workers that are ready").isNotBlank();
        return pods.split(" ")[0];
    }

    private static List<ConsumerRecord<String, String>> messages(String table) {
        return KafkaConnect.messages(KAFKA, "prod.shop." + table);
    }

    @Test
    void missesNothingAsPodsAreReplaced() throws Exception {
        String connector = Files.readString(Path.of("kind", "connector.yaml"));

        // The resource says what is wrong with a configuration.
        kubectl(connector.replace("shop\\..*", "shop\\"), "apply", "-f", "-");
        Awaitility.await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofSeconds(1))
                .untilAsserted(() -> assertThat(get("kafkaconnector", "shop").path("status").path("conditions").toString())
                        .contains("NotReady", "Unterminated escape sequence"));

        // A copy of a table.
        cql("INSERT INTO shop.stock (p, v) VALUES (1, 1)");
        kubectl(connector, "apply", "-f", "-");
        kubectl("", "wait", "kafkaconnector/shop", "--for", "condition=Ready", "--timeout", "120s");
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> messages("stock").size() == 1);
        assertThat(Writer.payload(messages("stock").get(0).value()).get("op").asText()).isEqualTo("r");
        // (They may all begin in one worker, before the other has its share.)
        List<String> pods = awaitTasks(2);

        try (Writer writer = new Writer("shop.orders", KindIT::cql)) {
            writer.await(200);
            // The nodes the connector reads from come back with other addresses, one after the other: it has to find each again.
            for (String node : new String[]{ "horus-dc1-a-1", "horus-dc1-a-2", "horus-dc1-a-1" }) {
                String address = get("pod", node).path("status").path("podIP").asText();
                kubectl("", "delete", "pod", node);
                kubectl("", "rollout", "status", "statefulset/horus-dc1-a", "--timeout", "120s");
                assertThat(get("pod", node).path("status").path("podIP").asText()).isNotEqualTo(address);
                writer.await(200);
            }
            // A worker's tasks go to the other.
            kubectl("", "delete", "pod", pods.get(0), "--grace-period", "0", "--force");
            writer.await(200);
            awaitTasks(1);
            writer.await(200);
            writer.awaitIn(() -> messages("orders"));
        }
    }
}
