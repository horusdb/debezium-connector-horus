/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import io.debezium.relational.TableId;
import io.github.horusdb.horus.changestream.v1.Position;
import io.github.horusdb.horus.changestream.v1.Schema;

/** A slice of the tokens that a task reads, and how far. */
final class Slice {

    final HorusPartition partition;
    final HorusOffsetContext offset;

    /** The tables' definitions, as its stream last sent them: those of another slice may be ahead or behind. */
    final Map<TableId, Schema> schemas = new HashMap<>();
    /** How many rows of each table were copied, since the task started. */
    final Map<TableId, Long> copied = new ConcurrentHashMap<>();
    /** By how much the clock of the node it reads from is ahead of this one, in microseconds. */
    volatile long ahead;

    ChangeStream stream; // null: none at the moment
    int failures; // since something was last received
    long retryAt; // (as System.nanoTime)
    long heartbeatAt;

    Slice(HorusPartition partition, HorusOffsetContext offset) {
        this.partition = partition;
        this.offset = offset;
    }

    /** The slices that a task reads, which go on from the stored offsets. */
    static List<Slice> of(HorusConnectorConfig config, Function<HorusPartition, HorusOffsetContext> stored) {
        String server = config.getLogicalName();
        int slices = 1;
        while (slices < config.tasks()) {
            slices *= 2;
        }
        // Slices are not joined again when there are fewer tasks: their positions may differ in more than the time.
        for (HorusPartition p : HorusPartition.all(server)) {
            if (position(stored, p) != null) {
                slices = Math.max(slices, p.slices());
            }
        }
        List<Slice> out = new ArrayList<>();
        for (int i = config.task(); i < slices; i += config.tasks()) {
            HorusPartition partition = new HorusPartition(server, i, slices);
            Position position = null;
            for (HorusPartition p = partition; p != null && position == null; p = p.parent()) {
                position = position(stored, p);
            }
            out.add(new Slice(partition, new HorusOffsetContext(config, position)));
        }
        return out;
    }

    private static Position position(Function<HorusPartition, HorusOffsetContext> stored, HorusPartition partition) {
        HorusOffsetContext offset = stored.apply(partition);
        return offset == null ? null : offset.position();
    }
}
