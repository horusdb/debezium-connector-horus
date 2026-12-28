/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.github.horusdb.horus.changestream.v1.Position;

class HorusOffsetContextTest {

    private static HorusConnectorConfig config(String exclude) {
        return new HorusConnectorConfig(Configuration.create().with("topic.prefix", "h").with("database.hostname", "a")
                .with("table.exclude.list", exclude).build());
    }

    private static Position.Builder position(String... tables) {
        Position.Part.Builder part = Position.Part.newBuilder().addRanges(Position.Range.newBuilder().setTimestamp(7).setEpoch(3));
        for (String t : tables) {
            part.addTables(Position.Table.newBuilder().setKeyspace("ks").setTable(t).setLog(5));
        }
        return Position.newBuilder().setMatchEpoch(9).addParts(part);
    }

    @Test
    void comesBackAsItWas() {
        Position position = position("a", "b").build();
        Map<String, ?> offset = new HorusOffsetContext(config("ks.x"), position).getOffset();
        assertThat(new HorusOffsetContext.Loader(config("ks.x")).load(offset).position()).isEqualTo(position);
        assertThat(new HorusOffsetContext.Loader(config("ks.x")).load(Map.of()).position()).isNull();
    }

    /** The changes of an excluded table were passed over: once it is not excluded any more, it begins again. */
    @Test
    void tableNoLongerExcludedBeginsAgain() {
        Map<String, ?> offset = new HorusOffsetContext(config("ks.b,ks.c"), position("a", "b", "c").build()).getOffset();
        assertThat(new HorusOffsetContext.Loader(config("ks.c,ks.a")).load(offset).position()).isEqualTo(position("a", "c")
                .addParts(0, Position.Part.newBuilder().addTables(Position.Table.newBuilder().setKeyspace("ks").setTable("b"))).build());
    }
}
