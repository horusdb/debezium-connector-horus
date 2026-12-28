/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.common.CdcSourceTaskContext;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.github.horusdb.horus.changestream.v1.Column;
import io.github.horusdb.horus.changestream.v1.Schema;

class HorusDatabaseSchemaTest {

    private static final TableId ID = new TableId(null, "ks", "t");

    private final HorusConnectorConfig config = new HorusConnectorConfig(
            Configuration.create().with("topic.prefix", "h").with("database.hostname", "a").build());
    private final HorusDatabaseSchema schema = new HorusDatabaseSchema(config, config.schemaNameAdjuster(),
            config.getTopicNamingStrategy(CommonConnectorConfig.TOPIC_NAMING_STRATEGY), new CustomConverterRegistry(null),
            new CdcSourceTaskContext<>(Configuration.empty(), config, config.getCustomMetricTags()));

    /** A definition of columns, each "name type KIND". */
    private static Schema definition(String... columns) {
        Schema.Builder out = Schema.newBuilder();
        for (String column : columns) {
            String[] c = column.split(" ");
            out.addColumns(Column.newBuilder().setName(c[0]).setType(c[1]).setKind(Column.Kind.valueOf(c[2])));
        }
        return out.build();
    }

    private Struct key(String row) {
        Struct key = schema.schemaFor(ID).keyFromColumnData(schema.row(ID, row));
        key.validate();
        return key;
    }

    @Test
    void readsRowsByTheDefinitionInUse() {
        Schema before = definition("p int PARTITION_KEY", "V text REGULAR");
        Schema after = definition("p int PARTITION_KEY", "a int REGULAR", "V text REGULAR");
        schema.use(ID, before);
        TableSchema built = schema.schemaFor(ID);
        assertThat(schema.row(ID, "")).isNull();
        assertThat(built.valueFromColumnData(schema.row(ID, "{\"\\\"V\\\"\": \"x\", \"p\": 1}")).toString()).isEqualTo("Struct{p=1,V=x}");
        assertThatThrownBy(() -> schema.row(ID, "{\"p\": 1, \"a\": 2}")).isInstanceOf(DebeziumException.class).hasMessageContaining("lacks: a");
        schema.use(ID, definition("p int PARTITION_KEY", "V text REGULAR"));
        assertThat(schema.schemaFor(ID)).isSameAs(built); // the same: not built again
        schema.use(ID, after);
        assertThat(schema.schemaFor(ID).valueFromColumnData(schema.row(ID, "{\"p\": 1, \"a\": 2}")).toString()).isEqualTo("Struct{p=1,a=2}");
        schema.use(ID, before);
        assertThat(schema.schemaFor(ID).valueSchema().field("a")).isNull();
    }

    @Test
    void staticRowsHaveNoClusteringColumns() {
        schema.use(ID, definition("p int PARTITION_KEY", "c int CLUSTERING", "s int STATIC"));
        assertThat(key("{\"p\": 1, \"s\": 2}").toString()).isEqualTo("Struct{p=1}");
    }

    @Test
    void emptyValuesInKeys() {
        schema.use(ID, definition("p int PARTITION_KEY", "c uuid CLUSTERING"));
        assertThat(key("{\"p\": 1, \"c\": \"\"}").get("c")).isEqualTo("");
        assertThatThrownBy(() -> key("{\"p\": \"\", \"c\": \"\"}")).isInstanceOf(DebeziumException.class)
                .hasMessageContaining("empty value of type int in the key column p");
        // Nor are they taken for the static columns' row.
        schema.use(ID, definition("p int PARTITION_KEY", "c uuid CLUSTERING", "s int STATIC"));
        assertThat(key("{\"p\": 1, \"c\": \"\"}").get("c")).isEqualTo("");
        assertThat(key("{\"p\": 1, \"s\": 2}").get("c")).isNull();
        for (String type : new String[]{ "int", "frozen<tuple<int,int>>" }) {
            schema.use(ID, definition("p int PARTITION_KEY", "c " + type + " CLUSTERING", "s int STATIC"));
            assertThatThrownBy(() -> key("{\"p\": 1, \"c\": \"\"}")).isInstanceOf(DebeziumException.class).hasMessageContaining("key column c");
        }
    }
}
