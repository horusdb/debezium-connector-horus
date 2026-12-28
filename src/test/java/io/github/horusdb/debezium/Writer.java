/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;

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
import java.util.function.Consumer;
import java.util.function.Supplier;

import com.fasterxml.jackson.databind.JsonNode;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.awaitility.Awaitility;

/** Writes to a table (p int PRIMARY KEY, v int) all the while, to 40 rows in turn, a greater v each time. */
final class Writer implements AutoCloseable {

    private final Map<Integer, List<Integer>> written = new ConcurrentHashMap<>();
    private final AtomicInteger count = new AtomicInteger();
    private final AtomicBoolean done = new AtomicBoolean();
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private final Future<?> writing;

    Writer(String table, Consumer<String> cql) {
        writing = executor.submit(() -> {
            for (int v = 0; !done.get(); v++) {
                cql.accept("UPDATE " + table + " SET v = " + v + " WHERE p = " + v % 40);
                written.computeIfAbsent(v % 40, p -> new ArrayList<>()).add(v);
                count.incrementAndGet();
            }
        });
    }

    /** Waits until that many more are written. */
    void await(int more) throws Exception {
        int enough = count.get() + more;
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> writing.isDone() || count.get() >= enough);
        if (writing.isDone()) {
            writing.get(); // throws why
        }
    }

    /** Stops, and waits until the messages have each change, those of each row in their order (some of them again after a kill). */
    void awaitIn(Supplier<List<ConsumerRecord<String, String>>> messages) throws Exception {
        done.set(true);
        writing.get(60, TimeUnit.SECONDS);
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Map<Integer, LinkedHashSet<Integer>> received = new HashMap<>();
            for (var r : messages.get()) {
                received.computeIfAbsent(payload(r.key()).get("p").asInt(), p -> new LinkedHashSet<>())
                        .add(payload(r.value()).get("after").get("v").asInt());
            }
            written.forEach((p, values) -> assertThat(received.getOrDefault(p, new LinkedHashSet<>())).as("row " + p).containsExactlyElementsOf(values));
        });
        System.out.println(count + " changes written, " + messages.get().size() + " messages in the topic");
    }

    static JsonNode payload(String message) {
        return Json.parse(message).get("payload");
    }

    @Override
    public void close() {
        done.set(true);
        executor.shutdown();
    }
}
