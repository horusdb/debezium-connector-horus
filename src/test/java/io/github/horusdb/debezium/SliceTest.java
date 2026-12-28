/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.github.horusdb.horus.changestream.v1.Position;
import io.github.horusdb.horus.changestream.v1.TokenRange;

class SliceTest {

    private static HorusConnectorConfig config(int task, int tasks) {
        return new HorusConnectorConfig(Configuration.create().with("topic.prefix", "h").with("database.hostname", "a")
                .with(HorusConnectorConfig.TASK, task).with(HorusConnectorConfig.TASKS, tasks).build());
    }

    private static HorusOffsetContext at(long epoch) {
        return new HorusOffsetContext(config(0, 1), Position.newBuilder().setMatchEpoch(epoch).build());
    }

    @Test
    void slicesHaveAllTokensOnce() {
        assertThat(new HorusPartition("h", 0, 1).tokens()).isNull();
        for (int slices = 2; slices <= HorusPartition.MAX_SLICES; slices *= 2) {
            long next = Long.MIN_VALUE;
            for (int i = 0; i < slices; i++) {
                TokenRange tokens = new HorusPartition("h", i, slices).tokens();
                assertThat(tokens.getFirst()).isEqualTo(next);
                assertThat(tokens.getLast()).isGreaterThan(next);
                next = tokens.getLast() + 1;
            }
            assertThat(next).isEqualTo(Long.MIN_VALUE); // (after the last token)
        }
    }

    /** Kafka Connect finds an offset by the bytes of its partition, which other JVMs wrote. */
    @Test
    void partitionsHaveTheirKeysInOneOrder() {
        assertThat(new HorusPartition("h", 1, 4).getSourcePartition().toString()).isEqualTo("{server=h, slice=2/4}");
        assertThat(new HorusPartition("h", 0, 1).getSourcePartition().toString()).isEqualTo("{server=h}");
    }

    @Test
    void tasksShareTheSlices() {
        for (int tasks = 1; tasks <= HorusPartition.MAX_SLICES; tasks++) {
            Set<HorusPartition> all = new HashSet<>();
            int count = 0;
            for (int task = 0; task < tasks; task++) {
                List<Slice> slices = Slice.of(config(task, tasks), p -> null);
                assertThat(slices).isNotEmpty();
                slices.forEach(s -> all.add(s.partition));
                count += slices.size();
            }
            assertThat(all).hasSize(count).hasSize(all.iterator().next().slices());
        }
    }

    /** Also if some of the tasks have saved an offset of their own already, and others have not. */
    @Test
    void slicesGoOnFromTheOneTheyArePartOf() {
        Map<HorusPartition, HorusOffsetContext> stored = new HashMap<>();
        stored.put(new HorusPartition("h", 0, 1), at(1));
        stored.put(new HorusPartition("h", 1, 2), at(2));
        stored.put(new HorusPartition("h", 1, 4), at(3));
        for (int tasks : new int[]{ 1, 4 }) {
            Map<Integer, Long> epochs = new HashMap<>();
            for (int task = 0; task < tasks; task++) {
                for (Slice s : Slice.of(config(task, tasks), stored::get)) {
                    assertThat(s.partition.slices()).isEqualTo(4);
                    epochs.put(s.partition.slice(), s.offset.position().getMatchEpoch());
                }
            }
            assertThat(epochs).isEqualTo(Map.of(0, 1L, 1, 3L, 2, 2L, 3, 2L));
        }
    }
}
