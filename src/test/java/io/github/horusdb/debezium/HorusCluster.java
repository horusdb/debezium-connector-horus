/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;

import org.awaitility.Awaitility;

/**
 * Horus nodes on 127.0.0.1, 127.0.0.2 and so on, of the binary that HORUS_BIN names. (Not on ports of one address: in
 * system.peers a node is its address. On macOS, first: sudo ifconfig lo0 alias 127.0.0.2, and 127.0.0.3.)
 */
final class HorusCluster implements AutoCloseable {

    static final int CQL_PORT = 19042;
    static final int STREAM_PORT = 19142;
    private static final int PEER_PORT = 17000;

    private final Path dir;
    private final Process[] nodes;
    final CqlSession cql;

    HorusCluster(Path dir, int count) throws IOException {
        this.dir = dir;
        this.nodes = new Process[count];
        for (int i = 0; i < count; i++) {
            start(i);
        }
        cql = CqlSession.builder()
                .addContactPoint(new InetSocketAddress(host(0), CQL_PORT))
                .withLocalDatacenter("datacenter1")
                .withConfigLoader(DriverConfigLoader.programmaticBuilder()
                        .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofSeconds(20)).build())
                .build();
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> cql.execute("SELECT peer FROM system.peers").all().size() == count - 1);
    }

    static String binary() {
        return System.getenv("HORUS_BIN");
    }

    static String host(int node) {
        return "127.0.0." + (node + 1);
    }

    String hosts() {
        return String.join(",", java.util.stream.IntStream.range(0, nodes.length).mapToObj(HorusCluster::host).toList());
    }

    void start(int node) throws IOException {
        String host = host(node);
        nodes[node] = new ProcessBuilder(List.of(binary(), "-addr", host + ":" + CQL_PORT, "-listen-address", host + ":" + PEER_PORT,
                "-seeds", host(0) + ":" + PEER_PORT, "-change-stream-addr", host + ":" + STREAM_PORT, "-data-dir", dir.resolve("n" + node).toString()))
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(new File(Files.createDirectories(dir).toFile(), "n" + node + ".log")))
                .start();
        Awaitility.await().atMost(Duration.ofSeconds(60)).ignoreExceptions().until(() -> {
            try (Socket s = new Socket(host, CQL_PORT); Socket t = new Socket(host, STREAM_PORT)) {
                return true;
            }
        });
    }

    /** Kills a node, as a power cut would. */
    void kill(int node) throws InterruptedException {
        nodes[node].destroyForcibly().waitFor();
    }

    @Override
    public void close() throws InterruptedException {
        if (cql != null) {
            cql.close();
        }
        for (int i = 0; i < nodes.length; i++) {
            kill(i);
        }
    }
}
