/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;

import io.debezium.connector.base.ChangeEventQueueMetrics;
import io.debezium.connector.common.CdcSourceTaskContext;
import io.debezium.pipeline.metrics.CapturedTablesSupplier;
import io.debezium.pipeline.metrics.DefaultSnapshotChangeEventSourceMetrics;
import io.debezium.pipeline.metrics.DefaultStreamingChangeEventSourceMetrics;
import io.debezium.pipeline.metrics.SnapshotChangeEventSourceMetrics;
import io.debezium.pipeline.metrics.StreamingChangeEventSourceMetrics;
import io.debezium.pipeline.metrics.spi.ChangeEventSourceMetricsFactory;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.util.Collect;

/** Makes the metrics, with the task in their names: a worker may run several. */
record HorusMetricsFactory(Progress progress) implements ChangeEventSourceMetricsFactory<HorusPartition> {

    @Override
    public <T extends CdcSourceTaskContext> SnapshotChangeEventSourceMetrics<HorusPartition> getSnapshotMetrics(
                                                                                                                T context, ChangeEventQueueMetrics queue,
                                                                                                                EventMetadataProvider metadata) {
        return new DefaultSnapshotChangeEventSourceMetrics<>(context, queue, metadata, tags(context, "snapshot"));
    }

    @Override
    public <T extends CdcSourceTaskContext> StreamingChangeEventSourceMetrics<HorusPartition> getStreamingMetrics(
                                                                                                                  T context, ChangeEventQueueMetrics queue,
                                                                                                                  EventMetadataProvider metadata,
                                                                                                                  CapturedTablesSupplier tables) {
        return new Streaming(context, queue, metadata, tables, progress);
    }

    private static Map<String, String> tags(CdcSourceTaskContext<?> context, String name) {
        return Collect.linkMapOf("context", name, "server", context.getConnectorLogicalName(), "task", context.getTaskId());
    }

    private static final class Streaming extends DefaultStreamingChangeEventSourceMetrics<HorusPartition> implements HorusStreamingMetricsMXBean {

        private final Progress progress;

        Streaming(CdcSourceTaskContext<?> context, ChangeEventQueueMetrics queue, EventMetadataProvider metadata, CapturedTablesSupplier tables,
                  Progress progress) {
            super(context, queue, metadata, tags(context, "streaming"), tables);
            this.progress = progress;
        }

        @Override
        public long getMilliSecondsBehindEverything() {
            return progress.behindMillis(ChronoUnit.MICROS.between(Instant.EPOCH, Instant.now()));
        }

        @Override
        public boolean isCopying() {
            return progress.isCopying();
        }

        @Override
        public Map<String, Double> getCopiedPercent() {
            return progress.copiedPercent();
        }

        @Override
        public Map<String, Long> getCopiedRows() {
            return progress.copiedRows();
        }
    }
}
