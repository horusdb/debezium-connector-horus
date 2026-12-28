/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.util.Map;

import io.debezium.pipeline.metrics.StreamingChangeEventSourceMetricsMXBean;

/** The metrics of a task: Debezium's, and how far it is. */
public interface HorusStreamingMetricsMXBean extends StreamingChangeEventSourceMetricsMXBean {

    /**
     * How long ago everything was read: every change made before then was received. A few seconds if nothing changes; it
     * grows if nothing is received. -1 while it is not known: before the first response, and until all parts of a copy began.
     */
    long getMilliSecondsBehindEverything();

    /** Whether a table is being copied. */
    boolean isCopying();

    /** How much of each table is copied, 0 to 100. */
    Map<String, Double> getCopiedPercent();

    /** How many rows of each table were copied, since the task started. */
    Map<String, Long> getCopiedRows();
}
