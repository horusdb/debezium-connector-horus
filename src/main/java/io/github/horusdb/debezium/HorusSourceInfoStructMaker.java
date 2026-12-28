/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.AbstractSourceInfo;
import io.debezium.connector.AbstractSourceInfoStructMaker;

/** Writes the source of a message. */
public final class HorusSourceInfoStructMaker extends AbstractSourceInfoStructMaker<HorusSourceInfo> {

    private Schema schema;

    @Override
    public void init(String connector, String version, CommonConnectorConfig config) {
        super.init(connector, version, config);
        schema = commonSchemaBuilder()
                .name("io.github.horusdb.debezium.Source")
                .field(HorusSourceInfo.KEYSPACE, Schema.STRING_SCHEMA)
                .field(AbstractSourceInfo.TABLE_NAME_KEY, Schema.STRING_SCHEMA)
                .field(HorusSourceInfo.TRANSACTION, Schema.OPTIONAL_STRING_SCHEMA)
                .build();
    }

    @Override
    public Schema schema() {
        return schema;
    }

    @Override
    public Struct struct(HorusSourceInfo source) {
        return commonStruct(source)
                .put(HorusSourceInfo.KEYSPACE, source.table().schema())
                .put(AbstractSourceInfo.TABLE_NAME_KEY, source.table().table())
                .put(HorusSourceInfo.TRANSACTION, source.transaction());
    }
}
