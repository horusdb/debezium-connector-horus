/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.pipeline.monitor.StaleOffsetsResult;
import io.github.horusdb.horus.changestream.v1.Position;
import io.github.horusdb.horus.changestream.v1.TokenRange;

class ProgressTest {

    private static final HorusConnectorConfig CONFIG = new HorusConnectorConfig(
            Configuration.create().with("topic.prefix", "h").with("database.hostname", "a").build());

    private final Slice a = new Slice(new HorusPartition("h", 0, 2), new HorusOffsetContext(CONFIG, null));
    private final Slice b = new Slice(new HorusPartition("h", 1, 2), new HorusOffsetContext(CONFIG, null));
    private final Progress progress = new Progress(List.of(a, b));

    private static Position.Range range(long first, long last, long timestamp, boolean copying, String copied) {
        return Position.Range.newBuilder().setTokens(TokenRange.newBuilder().setFirst(first).setLast(last))
                .setTimestamp(timestamp).setCopying(copying).setCopied(copied).build();
    }

    private static Position.Part part(String table, long endEpoch, Position.Range... ranges) {
        return Position.Part.newBuilder().addTables(Position.Table.newBuilder().setKeyspace("ks").setTable(table).setEndEpoch(endEpoch))
                .addAllRanges(List.of(ranges)).build();
    }

    private static Position position(Position.Part... parts) {
        return Position.newBuilder().addAllParts(List.of(parts)).build();
    }

    private String stale() {
        return progress.checkForStaleOffsets(null, null) instanceof StaleOffsetsResult.Stale s ? s.message() : "";
    }

    @Test
    void measures() {
        assertThat(progress.behindMillis(1)).isEqualTo(-1);
        assertThat(progress.copiedPercent()).isEmpty();
        long min = Long.MIN_VALUE;
        a.offset.position(position(
                part("t", 0, range(min, min / 2 - 1, 5_000_000, false, ""), range(min / 2, -1, 0, true, "")),
                part("gone", 7, range(min, -1, 1_000, false, "")),
                Position.Part.newBuilder().addTables(Position.Table.newBuilder().setKeyspace("ks").setTable("new")).build()));
        b.offset.position(position(part("t", 0, range(0, Long.MAX_VALUE, 4_000_000, false, ""))));
        b.ahead = 500_000;
        assertThat(progress.isCopying()).isTrue();
        assertThat(progress.copiedPercent()).isEqualTo(Map.of("ks.t", 75.0, "ks.gone", 100.0));
        assertThat(progress.behindMillis(6_000_000)).isEqualTo(-1); // a part has yet to be copied, and a table to begin
        Position.Part gone = part("gone", 7, range(min, -1, 1_000, false, ""));
        a.offset.position(position(part("t", 0, range(min, -1, 5_000_000, true, "")), gone));
        assertThat(progress.behindMillis(6_000_000)).isEqualTo(2_500);
        b.offset.position(null);
        assertThat(progress.behindMillis(6_000_000)).isEqualTo(-1); // one received nothing
        b.offset.position(position(part("t", 0, Position.Range.newBuilder().setCopying(true).build())));
        a.offset.position(position());
        assertThat(progress.copiedPercent()).isEqualTo(Map.of("ks.t", 0.0));
    }

    @Test
    void noticesWhatDoesNotMoveOn() {
        assertThat(stale()).isEmpty(); // the first time
        assertThat(stale()).contains("slice 1/2 has received nothing").contains("slice 2/2");

        a.offset.position(position(part("t", 0, range(0, 9, 1, false, ""))));
        b.offset.position(position(part("t", 0, range(10, 19, 1, true, "")), part("gone", 7, range(0, 9, 1, false, ""))));
        assertThat(stale()).isEmpty();
        a.offset.position(position(part("t", 0, range(0, 9, 2, false, ""))));
        assertThat(stale()).contains("slice 2/2 has not copied any row").doesNotContain("slice 1/2");
        b.offset.position(position(part("t", 0, range(10, 19, 1, true, "{\"p\": 1}"))));
        assertThat(stale()).contains("slice 1/2 has not moved on from the time 2").doesNotContain("slice 2/2");
    }
}
