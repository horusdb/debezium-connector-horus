/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.debezium.pipeline.spi.Partition;
import io.github.horusdb.horus.changestream.v1.TokenRange;

/**
 * A slice of the tokens, which has a stream and an offset of its own: one of 1, 2, 4 … equal ones. More tasks need more
 * slices: each is then split in two, which go on from its offset.
 *
 * @param server the connector's topic.prefix
 * @param slice which of the slices it is, from 0
 * @param slices how many there are
 */
record HorusPartition(String server, int slice, int slices) implements Partition {

    static final int MAX_SLICES = 64;

    /** Every partition that may have an offset. */
    static List<HorusPartition> all(String server) {
        List<HorusPartition> out = new ArrayList<>();
        for (int slices = 1; slices <= MAX_SLICES; slices *= 2) {
            for (int i = 0; i < slices; i++) {
                out.add(new HorusPartition(server, i, slices));
            }
        }
        return out;
    }

    /** The slice that this one is a half of; {@code null} if it has all tokens. */
    HorusPartition parent() {
        return slices == 1 ? null : new HorusPartition(server, slice / 2, slices / 2);
    }

    /** Its tokens; {@code null} if it has all. */
    TokenRange tokens() {
        if (slices == 1) {
            return null;
        }
        long size = Long.MIN_VALUE / slices * -2; // 2^64 / slices
        long first = Long.MIN_VALUE + slice * size;
        return TokenRange.newBuilder().setFirst(first).setLast(first + size - 1).build();
    }

    /** In one order always (Map.of has another in each JVM): Kafka Connect finds an offset by the bytes of its partition's JSON. */
    @Override
    public Map<String, String> getSourcePartition() {
        Map<String, String> out = new LinkedHashMap<>();
        out.put("server", server);
        if (slices > 1) {
            out.put("slice", (slice + 1) + "/" + slices);
        }
        return out;
    }
}
