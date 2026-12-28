/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import io.debezium.data.Envelope.Operation;
import io.debezium.relational.RelationalChangeRecordEmitter;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.util.Clock;
import io.github.horusdb.horus.changestream.v1.Change;

/** Makes the messages of a change, or of a table that was truncated. */
final class HorusChangeRecordEmitter extends RelationalChangeRecordEmitter<HorusPartition> {

    private final HorusDatabaseSchema schema;
    private final TableId table;
    private final Change change;

    /** @param change the change, {@code null} for a TRUNCATE */
    HorusChangeRecordEmitter(HorusPartition partition, HorusOffsetContext offset, Clock clock, HorusConnectorConfig config, HorusDatabaseSchema schema,
                             TableId table, Change change) {
        super(partition, offset, clock, config);
        this.schema = schema;
        this.table = table;
        this.change = change;
    }

    @Override
    public Operation getOperation() {
        if (change == null) {
            return Operation.TRUNCATE;
        }
        return switch (change.getOperation()) {
            case INSERT -> Operation.CREATE;
            // (WRITE: an insert or an update. As one without what was before, a consumer writes the row either way.)
            case UPDATE, WRITE -> Operation.UPDATE;
            case DELETE -> Operation.DELETE;
            case COPY -> Operation.READ;
            default -> throw new IllegalArgumentException("Unknown operation: " + change.getOperationValue());
        };
    }

    @Override
    protected Object[] getOldColumnValues() {
        return schema.row(table, change.getBefore());
    }

    @Override
    protected Object[] getNewColumnValues() {
        return schema.row(table, change.getAfter());
    }

    @Override
    protected void emitTruncateRecord(Receiver<HorusPartition> receiver, TableSchema schema) throws InterruptedException {
        receiver.changeRecord(getPartition(), schema, Operation.TRUNCATE, null,
                schema.getEnvelopeSchema().truncate(getOffset().getSourceInfo(), getClock().currentTimeAsInstant()), getOffset(), null);
    }
}
