package io.github.horusdb.debezium;

import java.util.Map;

import io.debezium.pipeline.spi.Partition;

/** What the offset is stored by: the connector's topic.prefix. */
record HorusPartition(String server) implements Partition {

    @Override
    public Map<String, String> getSourcePartition() {
        return Map.of("server", server);
    }
}
