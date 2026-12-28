/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.time.Instant;

import io.debezium.connector.SnapshotRecord;
import io.debezium.connector.common.BaseSourceInfo;
import io.debezium.relational.TableId;

/** Where a change comes from: the source of its message. */
final class HorusSourceInfo extends BaseSourceInfo {

    static final String KEYSPACE = "keyspace";
    static final String TRANSACTION = "transaction";

    private TableId table;
    private Instant timestamp;
    private String transaction;

    HorusSourceInfo(HorusConnectorConfig config) {
        super(config);
    }

    void change(TableId table, Instant timestamp, String transaction, boolean copied) {
        this.table = table;
        this.timestamp = timestamp;
        this.transaction = transaction;
        setSnapshot(copied ? SnapshotRecord.TRUE : SnapshotRecord.FALSE);
    }

    TableId table() {
        return table;
    }

    String transaction() {
        return transaction;
    }

    @Override
    protected Instant timestamp() {
        return timestamp;
    }

    @Override
    protected String database() {
        return table.schema();
    }
}
