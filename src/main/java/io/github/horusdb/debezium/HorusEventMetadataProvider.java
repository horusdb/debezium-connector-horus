/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.time.Instant;
import java.util.Map;

import org.apache.kafka.connect.data.Struct;

import io.debezium.connector.AbstractSourceInfo;
import io.debezium.data.Envelope;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.spi.schema.DataCollectionId;

/** Tells Debezium's metrics and transaction messages about a change, from its source. */
final class HorusEventMetadataProvider implements EventMetadataProvider {

    @Override
    public Instant getEventTimestamp(DataCollectionId table, OffsetContext offset, Object key, Struct value) {
        Struct source = source(value);
        return source == null ? null : Instant.ofEpochMilli(source.getInt64(AbstractSourceInfo.TIMESTAMP_KEY));
    }

    @Override
    public Map<String, String> getEventSourcePosition(DataCollectionId table, OffsetContext offset, Object key, Struct value) {
        Struct source = source(value);
        return source == null ? null : Map.of(AbstractSourceInfo.TIMESTAMP_US_KEY, String.valueOf(source.getInt64(AbstractSourceInfo.TIMESTAMP_US_KEY)));
    }

    @Override
    public String getTransactionId(DataCollectionId table, OffsetContext offset, Object key, Struct value) {
        Struct source = source(value);
        return source == null ? null : source.getString(HorusSourceInfo.TRANSACTION);
    }

    private static Struct source(Struct value) {
        return value == null ? null : value.getStruct(Envelope.FieldName.SOURCE);
    }
}
