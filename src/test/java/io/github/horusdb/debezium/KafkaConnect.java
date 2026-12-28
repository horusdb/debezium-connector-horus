/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.awaitility.Awaitility;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A Kafka broker and a Kafka Connect worker, of the Kafka that KAFKA_HOME has, with the connector's zip as a plugin. Their
 * logs are in target/kafka-connect.
 */
final class KafkaConnect implements AutoCloseable {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int BROKER_PORT = 29092;
    private static final int CONTROLLER_PORT = 29093;
    private static final int REST_PORT = 28083;
    private static final Path LOGS = Path.of("target", "kafka-connect");

    record Response(int status, JsonNode body) {
    }

    private final Path home;
    private final Path dir;
    private final HttpClient http = HttpClient.newHttpClient();
    private Process broker;
    private Process worker;

    KafkaConnect(Path dir) throws Exception {
        this.home = Path.of(home());
        this.dir = Files.createDirectories(dir);
        Files.createDirectories(LOGS);
        unzipPlugin(dir.resolve("plugins"));
        Files.writeString(dir.resolve("broker.properties"), """
                process.roles=broker,controller
                node.id=1
                controller.quorum.bootstrap.servers=localhost:%2$d
                controller.listener.names=CONTROLLER
                listeners=PLAINTEXT://localhost:%1$d,CONTROLLER://localhost:%2$d
                listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
                log.dirs=%3$s
                num.partitions=3
                offsets.topic.replication.factor=1
                transaction.state.log.replication.factor=1
                transaction.state.log.min.isr=1
                """.formatted(BROKER_PORT, CONTROLLER_PORT, dir.resolve("data")));
        // (With the default converters' schemas, which check that each value fits its own.)
        Files.writeString(dir.resolve("worker.properties"), """
                bootstrap.servers=localhost:%d
                listeners=http://localhost:%d
                group.id=e2e
                key.converter=org.apache.kafka.connect.json.JsonConverter
                value.converter=org.apache.kafka.connect.json.JsonConverter
                offset.storage.topic=connect-offsets
                offset.storage.replication.factor=1
                config.storage.topic=connect-configs
                config.storage.replication.factor=1
                status.storage.topic=connect-status
                status.storage.replication.factor=1
                offset.flush.interval.ms=500
                scheduled.rebalance.max.delay.ms=0
                plugin.path=%s
                """.formatted(BROKER_PORT, REST_PORT, dir.resolve("plugins")));
        try {
            Process format = run("format", "kafka-storage.sh", "format", "--standalone", "-t", "AAAAAAAAAAAAAAAAAAAAAQ",
                    "-c", dir.resolve("broker.properties").toString());
            if (!format.waitFor(60, TimeUnit.SECONDS) || format.exitValue() != 0) {
                format.destroyForcibly();
                throw new IllegalStateException("Kafka's storage was not formatted: see " + LOGS);
            }
            broker = run("broker", "kafka-server-start.sh", dir.resolve("broker.properties").toString());
            await(broker, () -> {
                try (Socket s = new Socket("localhost", BROKER_PORT)) {
                    return true;
                }
            });
            startWorker();
        }
        catch (Throwable e) {
            close();
            throw e;
        }
    }

    static String home() {
        return System.getenv("KAFKA_HOME");
    }

    private static void unzipPlugin(Path to) throws IOException {
        Path zip = Path.of("target", "debezium-connector-horus-" + Module.version() + "-plugin.zip");
        try (InputStream in = Files.newInputStream(zip); ZipInputStream entries = new ZipInputStream(in)) {
            for (ZipEntry e = entries.getNextEntry(); e != null; e = entries.getNextEntry()) {
                if (!e.isDirectory()) {
                    Path file = to.resolve(e.getName());
                    Files.createDirectories(file.getParent());
                    Files.copy(entries, file);
                }
            }
        }
    }

    private Process run(String name, String script, String... args) throws IOException {
        List<String> command = new ArrayList<>(List.of(home.resolve("bin").resolve(script).toString()));
        command.addAll(List.of(args));
        ProcessBuilder builder = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(LOGS.resolve(name + ".log").toFile()));
        builder.environment().put("KAFKA_HEAP_OPTS", "-Xmx512m");
        builder.environment().put("LOG_DIR", dir.resolve("logs").toString());
        return builder.start();
    }

    private static void await(Process process, java.util.concurrent.Callable<Boolean> ready) {
        Awaitility.await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofMillis(200)).ignoreExceptionsMatching(e -> process.isAlive())
                .until(() -> {
                    if (!process.isAlive()) {
                        throw new IllegalStateException("A Kafka process ended: see " + LOGS);
                    }
                    return ready.call();
                });
    }

    void startWorker() throws IOException {
        worker = run("worker", "connect-distributed.sh", dir.resolve("worker.properties").toString());
        await(worker, () -> request("GET", "/connectors", null).status() == 200);
    }

    /** Kills the worker, as a power cut would. */
    void killWorker() throws InterruptedException {
        worker.destroyForcibly().waitFor();
    }

    /** A request to the worker, with what it answers. */
    Response request(String method, String path, Object body) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + REST_PORT + path))
                .timeout(Duration.ofSeconds(60))
                .header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        return new Response(response.statusCode(), response.body().isEmpty() ? null : JSON.readTree(response.body()));
    }

    /** All messages of a topic, those of each key in their order. */
    List<ConsumerRecord<String, String>> messages(String topic) {
        return messages("localhost:" + BROKER_PORT, topic);
    }

    static List<ConsumerRecord<String, String>> messages(String broker, String topic) {
        List<ConsumerRecord<String, String>> out = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker,
                ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false), new StringDeserializer(), new StringDeserializer())) {
            var partitions = consumer.listTopics().getOrDefault(topic, List.of()).stream().map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
            while (partitions.stream().anyMatch(p -> consumer.position(p) < ends.get(p))) {
                consumer.poll(Duration.ofMillis(100)).forEach(out::add);
            }
        }
        return out;
    }

    @Override
    public void close() throws InterruptedException {
        for (Process p : new Process[]{ worker, broker }) {
            if (p != null) {
                p.destroyForcibly().waitFor();
            }
        }
    }
}
