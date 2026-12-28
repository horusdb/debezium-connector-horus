/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.util.List;
import java.util.Map;

import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.signal.actions.snapshotting.SnapshotConfiguration;
import io.debezium.pipeline.source.SnapshottingTask;
import io.debezium.pipeline.source.spi.ChangeEventSourceFactory;
import io.debezium.pipeline.source.spi.SnapshotChangeEventSource;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.pipeline.spi.SnapshotResult;

/** The sources of the messages: only the stream, which has the copies of the tables too. */
record HorusChangeEventSourceFactory(HorusStreamingChangeEventSource stream) implements ChangeEventSourceFactory<HorusPartition, HorusOffsetContext> {

    @Override
    public SnapshotChangeEventSource<HorusPartition, HorusOffsetContext> getSnapshotChangeEventSource(
                                                                                                      SnapshotProgressListener<HorusPartition> listener,
                                                                                                      NotificationService<HorusPartition, HorusOffsetContext> notifications) {
        return new NoSnapshot();
    }

    @Override
    public StreamingChangeEventSource<HorusPartition, HorusOffsetContext> getStreamingChangeEventSource() {
        return stream;
    }

    private static final class NoSnapshot implements SnapshotChangeEventSource<HorusPartition, HorusOffsetContext> {

        private static final SnapshottingTask NOTHING = new SnapshottingTask(false, false, List.of(), Map.of(), false);

        @Override
        public SnapshotResult<HorusOffsetContext> execute(ChangeEventSourceContext context, HorusPartition partition, HorusOffsetContext previous,
                                                          SnapshottingTask task) {
            return SnapshotResult.skipped(previous);
        }

        @Override
        public SnapshottingTask getSnapshottingTask(HorusPartition partition, HorusOffsetContext previous) {
            return NOTHING;
        }

        @Override
        public SnapshottingTask getBlockingSnapshottingTask(HorusPartition partition, HorusOffsetContext previous, SnapshotConfiguration configuration) {
            return NOTHING;
        }
    }
}
