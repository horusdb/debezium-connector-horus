package io.github.horusdb.debezium;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Predicate;

import io.debezium.pipeline.monitor.OffsetActivityMonitor;
import io.debezium.pipeline.monitor.StaleOffsetsResult;
import io.github.horusdb.horus.changestream.v1.Position;

/** How far a task is with its slices: for its metrics, and to notice one that does not move on. */
final class Progress implements OffsetActivityMonitor<HorusPartition, HorusOffsetContext> {

    private static final BigDecimal TOKENS = BigDecimal.valueOf(2).pow(64);

    private final List<Slice> slices;
    private final Map<Slice, Reached> last = new HashMap<>(); // at the last check

    /** The time up to which every change was read, and how far the copies are. */
    private record Reached(long timestamp, List<Position.Range> copying) {
    }

    Progress(List<Slice> slices) {
        this.slices = slices;
    }

    /**
     * How long ago everything was read, in milliseconds: every change made before has been. It grows if nothing is
     * received, and while a table is copied. -1 if nothing was read yet.
     */
    long behindMillis(long nowMicros) {
        long out = -1;
        for (Slice s : slices) {
            long timestamp = lowest(s.offset.position(), r -> true);
            if (timestamp > 0) {
                out = Math.max(out, Math.max(0, nowMicros + s.ahead - timestamp) / 1_000);
            }
        }
        return out;
    }

    boolean isCopying() {
        return slices.stream().anyMatch(s -> !copying(s.offset.position()).isEmpty());
    }

    /** How much of each table is copied, by the tokens of the parts that are done: 100 once all are, or if it is not copied. */
    Map<String, Double> copiedPercent() {
        Map<String, BigDecimal> all = new TreeMap<>();
        Map<String, BigDecimal> left = new HashMap<>();
        for (Slice s : slices) {
            Position position = s.offset.position();
            if (position == null) {
                continue;
            }
            for (Position.Part part : position.getPartsList()) {
                BigDecimal size = BigDecimal.ZERO;
                BigDecimal copying = BigDecimal.ZERO;
                for (Position.Range r : part.getRangesList()) {
                    size = size.add(size(r));
                    copying = r.getCopying() ? copying.add(size(r)) : copying;
                }
                for (Position.Table t : part.getTablesList()) {
                    String name = t.getKeyspace() + "." + t.getTable();
                    all.merge(name, size, BigDecimal::add);
                    left.merge(name, copying, BigDecimal::add);
                }
            }
        }
        Map<String, Double> out = new TreeMap<>();
        all.forEach((name, size) -> {
            if (size.signum() > 0) {
                out.put(name, 100 - 100 * left.get(name).doubleValue() / size.doubleValue());
            }
        });
        return out;
    }

    /** How many rows of each table were copied since the task started. */
    Map<String, Long> copiedRows() {
        Map<String, Long> out = new TreeMap<>();
        slices.forEach(s -> s.copied.forEach((id, rows) -> out.merge(id.schema() + "." + id.table(), rows, Long::sum)));
        return out;
    }

    /** Checks all the slices, whichever it is called for: whether one has not moved on since the last time. */
    @Override
    public StaleOffsetsResult checkForStaleOffsets(HorusPartition partition, HorusOffsetContext offset) {
        List<String> stuck = new ArrayList<>();
        for (Slice s : slices) {
            Position position = s.offset.position();
            Reached now = new Reached(lowest(position, r -> !r.getCopying()), copying(position));
            Reached before = last.put(s, now);
            if (before == null) {
                continue;
            }
            if (position == null) {
                stuck.add(name(s) + " has received nothing yet");
            }
            else if (now.timestamp > 0 && now.timestamp == before.timestamp) {
                stuck.add(name(s) + " has not moved on from the time " + now.timestamp);
            }
            else if (!now.copying.isEmpty() && now.copying.equals(before.copying)) {
                stuck.add(name(s) + " has not copied any row");
            }
        }
        // Also without changes, Horus moves a position on every few seconds.
        return stuck.isEmpty() ? StaleOffsetsResult.fresh()
                : StaleOffsetsResult.stale("The change stream is stuck: since the last check, " + String.join(", ", stuck)
                        + ". Horus may have no quorum of the replicas of some rows, or be overloaded");
    }

    private static String name(Slice s) {
        return "slice " + (s.partition.slice() + 1) + "/" + s.partition.slices();
    }

    /** The lowest timestamp of the ranges, 0 if there is none. */
    private static long lowest(Position position, Predicate<Position.Range> which) {
        long out = 0;
        if (position == null) {
            return out;
        }
        for (Position.Part part : position.getPartsList()) {
            // (A table that was dropped stays where its changes ended.)
            if (part.getTablesCount() > 0 && part.getTablesList().stream().allMatch(t -> t.getEndEpoch() > 0)) {
                continue;
            }
            for (Position.Range r : part.getRangesList()) {
                if (r.getTimestamp() > 0 && which.test(r)) {
                    out = out == 0 ? r.getTimestamp() : Math.min(out, r.getTimestamp());
                }
            }
        }
        return out;
    }

    private static List<Position.Range> copying(Position position) {
        return position == null ? List.of()
                : position.getPartsList().stream().flatMap(p -> p.getRangesList().stream()).filter(Position.Range::getCopying).toList();
    }

    private static BigDecimal size(Position.Range r) {
        return r.hasTokens() ? BigDecimal.valueOf(r.getTokens().getLast()).subtract(BigDecimal.valueOf(r.getTokens().getFirst())).add(BigDecimal.ONE)
                : TOKENS;
    }
}
