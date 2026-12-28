/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;

import io.debezium.DebeziumException;
import io.debezium.connector.common.CdcSourceTaskContext;
import io.debezium.relational.Column;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchemaBuilder;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.github.horusdb.horus.changestream.v1.Column.Kind;
import io.github.horusdb.horus.changestream.v1.Schema;
import io.github.horusdb.horus.changestream.v1.UserType;

/** The tables as the streams describe them. */
final class HorusDatabaseSchema extends RelationalDatabaseSchema {

    private final HorusValueConverter converter;
    /** The definitions in use. */
    private final Map<TableId, Schema> definitions = new HashMap<>();
    /** The place of each column in a row, by table and name. */
    private final Map<TableId, Map<String, Integer>> places = new HashMap<>();

    HorusDatabaseSchema(HorusConnectorConfig config, SchemaNameAdjuster names, TopicNamingStrategy<TableId> topics,
                        CustomConverterRegistry customConverters, CdcSourceTaskContext<HorusConnectorConfig> context) {
        this(config, new HorusValueConverter(config), names, topics, customConverters, context);
    }

    private HorusDatabaseSchema(HorusConnectorConfig config, HorusValueConverter converter, SchemaNameAdjuster names, TopicNamingStrategy<TableId> topics,
                                CustomConverterRegistry customConverters, CdcSourceTaskContext<HorusConnectorConfig> context) {
        super(config, topics, config.tables(), config.getColumnFilter(),
                new TableSchemaBuilder(converter, names, customConverters, config.getSourceInfoStructMaker().schema(),
                        config.getTransactionMetadataFactory().getTransactionStructMaker().getTransactionBlockSchema(),
                        config.getFieldNamer(), false, config.getEventConvertingFailureHandlingMode()),
                false, config.getKeyMapper(), context);
        this.converter = converter;
    }

    /** Has the next rows of a table be read by a definition. */
    void use(TableId id, Schema schema) {
        if (!schema.equals(definitions.get(id))) {
            apply(id, schema);
            definitions.put(id, schema);
        }
    }

    private void apply(TableId id, Schema schema) {
        Map<String, CqlType> userTypes = new HashMap<>();
        for (UserType t : schema.getUserTypesList()) { // (each after those it uses)
            List<CqlType> types = t.getFieldsList().stream().map(f -> CqlType.parse(f.getType(), userTypes)).toList();
            userTypes.put(t.getName(), new CqlType(t.getName(), types, t.getFieldsList().stream().map(UserType.Field::getName).toList()));
        }
        // A change of static columns is of no row in particular: its key has no clustering columns.
        boolean statics = schema.getColumnsList().stream().anyMatch(c -> c.getKind() == Kind.STATIC);
        List<Column> columns = new ArrayList<>();
        List<String> key = new ArrayList<>();
        Map<String, Integer> place = new HashMap<>();
        for (var c : schema.getColumnsList()) {
            boolean required = c.getKind() == Kind.PARTITION_KEY || c.getKind() == Kind.CLUSTERING && !statics;
            boolean isKey = c.getKind() == Kind.PARTITION_KEY || c.getKind() == Kind.CLUSTERING;
            if (isKey) {
                key.add(c.getName());
            }
            place.put(c.getName(), columns.size());
            columns.add(Column.editor()
                    .name(c.getName())
                    .position(columns.size() + 1)
                    .jdbcType(Types.OTHER)
                    .type(c.getType(), converter.expressionOf(id.schema(), CqlType.parse(c.getType(), userTypes), isKey))
                    .optional(!required)
                    .create());
        }
        Table table = Table.editor().tableId(id).addColumns(columns).setPrimaryKeyNames(key).create();
        if (table.columns().size() != columns.size()) {
            throw new DebeziumException("Table " + id + " has columns whose names differ in their case only, which Debezium does not support");
        }
        places.put(id, place);
        refresh(table);
    }

    /** The values of a row, in the order of the table's columns; {@code null} if there is no row. */
    Object[] row(TableId id, String json) {
        if (json.isEmpty()) {
            return null;
        }
        Map<String, Integer> place = places.get(id);
        Object[] out = new Object[place.size()];
        for (Map.Entry<String, JsonNode> e : Json.parse(json).properties()) {
            Integer i = place.get(Json.unquote(e.getKey()));
            if (i == null) {
                throw new DebeziumException("A row of table " + id + " has a column that its definition lacks: " + e.getKey());
            }
            out[i] = e.getValue();
        }
        return out;
    }
}
