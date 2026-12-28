/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import org.apache.kafka.connect.data.Schema;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;

import io.debezium.DebeziumException;
import io.debezium.pipeline.CommonOffsetContext;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.txmetadata.TransactionContext;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables.TableFilter;
import io.debezium.spi.schema.DataCollectionId;
import io.github.horusdb.horus.changestream.v1.Position;

/**
 * How far the stream is read: the position of the last response all of whose changes were sent on. The changes of the
 * next one have it as their offset, so that a connector that starts again receives again the response it was in. (The last
 * of them has the new position, if nothing follows it.)
 */
final class HorusOffsetContext extends CommonOffsetContext<HorusSourceInfo> {

    static final String POSITION = "position";
    static final String EXCLUDED = "excluded";

    private final String excluded;
    private final TransactionContext transactions = new TransactionContext();
    private volatile Position position; // (read by the metrics)
    private Map<String, ?> offset; // of position, once asked for

    HorusOffsetContext(HorusConnectorConfig config, Position position) {
        super(new HorusSourceInfo(config));
        this.excluded = Objects.requireNonNullElse(config.tableExcludeList(), "");
        this.position = position;
    }

    /** The position, {@code null} if the stream has not begun. */
    Position position() {
        return position;
    }

    void position(Position position) {
        this.position = position;
        this.offset = null;
    }

    /** The next change, or what happened to a table. */
    void change(TableId table, Instant timestamp, String transaction, boolean copied) {
        sourceInfo.change(table, timestamp, transaction, copied);
    }

    @Override
    public Map<String, ?> getOffset() {
        if (offset == null) {
            Map<String, String> out = new HashMap<>();
            if (position != null) {
                out.put(POSITION, print(position));
                out.put(EXCLUDED, excluded);
            }
            // (Not the transaction being sent: all of it is received again.)
            offset = out;
        }
        return offset;
    }

    @Override
    public Schema getSourceInfoSchema() {
        return sourceInfo.schema();
    }

    @Override
    public void event(DataCollectionId table, Instant timestamp) {
        change((TableId) table, timestamp, null, false);
    }

    @Override
    public TransactionContext getTransactionContext() {
        return transactions;
    }

    private static String print(Position position) {
        try {
            return JsonFormat.printer().omittingInsignificantWhitespace().print(position);
        }
        catch (InvalidProtocolBufferException e) {
            throw new DebeziumException(e);
        }
    }

    /** Reads a stored offset. */
    record Loader(HorusConnectorConfig config) implements OffsetContext.Loader<HorusOffsetContext> {

        @Override
        public HorusOffsetContext load(Map<String, ?> offset) {
            String text = (String) offset.get(POSITION);
            if (text == null) {
                return new HorusOffsetContext(config, null);
            }
            Position.Builder position = Position.newBuilder();
            try {
                JsonFormat.parser().merge(text, position);
            }
            catch (InvalidProtocolBufferException e) {
                throw new DebeziumException("The stored offset is not a position: " + text, e);
            }
            beginAgain(position, (String) offset.get(EXCLUDED));
            return new HorusOffsetContext(config, position.build());
        }

        /**
         * Has the tables that were excluded, and are not any more, begin again: their changes were received, which moved
         * the position on, but not sent on.
         */
        private void beginAgain(Position.Builder position, String wasExcluded) {
            if (wasExcluded == null || wasExcluded.isEmpty()) {
                return;
            }
            TableFilter was = HorusConnectorConfig.tableFilter(null, wasExcluded);
            Position.Builder out = position.clone().clearParts();
            for (Position.Part part : position.getPartsList()) {
                Position.Part.Builder kept = part.toBuilder().clearTables();
                for (Position.Table table : part.getTablesList()) {
                    TableId id = new TableId(null, table.getKeyspace(), table.getTable());
                    if (was.isIncluded(id) || !config.tables().isIncluded(id)) {
                        kept.addTables(table);
                    }
                    else {
                        out.addParts(Position.Part.newBuilder().addTables(
                                Position.Table.newBuilder().setKeyspace(table.getKeyspace()).setTable(table.getTable())));
                    }
                }
                if (kept.getTablesCount() > 0) {
                    out.addParts(kept);
                }
            }
            position.clear().mergeFrom(out.build());
        }
    }
}
