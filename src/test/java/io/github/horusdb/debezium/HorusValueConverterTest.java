/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.data.ConnectSchema;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.relational.Column;

class HorusValueConverterTest {

    private static final CqlType USER = new CqlType("addr", List.of(CqlType.parse("text", Map.of()), CqlType.parse("list<int>", Map.of())),
            List.of("Street", "nos"));

    private Schema schema;

    private Object convert(String type, String json, String... options) {
        Configuration.Builder config = Configuration.create().with("topic.prefix", "h").with("database.hostname", "a");
        for (int i = 0; i < options.length; i += 2) {
            config.with(options[i], options[i + 1]);
        }
        HorusValueConverter converter = new HorusValueConverter(new HorusConnectorConfig(config.build()));
        Column column = Column.editor().name("c").type(type, converter.expressionOf("ks", CqlType.parse(type, Map.of("addr", USER)), false)).create();
        schema = converter.schemaBuilder(column).optional().build();
        Object value = converter.converter(column, new Field("c", 0, schema)).convert(Json.parse(json));
        ConnectSchema.validateValue(schema, value);
        return value;
    }

    @Test
    void numbers() {
        assertThat(convert("tinyint", "-128")).isEqualTo((byte) -128);
        assertThat(convert("smallint", "32767")).isEqualTo((short) 32767);
        assertThat(convert("bigint", "9223372036854775807")).isEqualTo(Long.MAX_VALUE);
        assertThat(convert("float", "1.5E10")).isEqualTo(1.5e10f);
        assertThat(convert("double", "\"-Infinity\"")).isEqualTo(Double.NEGATIVE_INFINITY);
        assertThat(convert("double", "\"NaN\"")).isEqualTo(Double.NaN);
        assertThat(convert("varint", "123456789012345678901234567890")).isEqualTo(new BigDecimal("123456789012345678901234567890"));
        assertThat(convert("varint", "12", "decimal.handling.mode", "string")).isEqualTo("12");
        Struct decimal = (Struct) convert("decimal", "-1.500");
        assertThat(decimal.getInt32("scale")).isEqualTo(3);
        assertThat(decimal.getBytes("value")).isEqualTo(new byte[]{ (byte) 0xfa, 0x24 });
        assertThat(convert("decimal", "1.500", "decimal.handling.mode", "string")).isEqualTo("1.500");
        assertThat(convert("decimal", "1.5", "decimal.handling.mode", "double")).isEqualTo(1.5);
        assertThat(convert("int", "\"\"")).isNull(); // empty, not null, to CQL
    }

    @Test
    void times() {
        assertThat(convert("date", "\"1970-01-03\"")).isEqualTo(2);
        assertThat(convert("date", "\"1969-12-31\"")).isEqualTo(-1);
        assertThat(convert("date", "0")).isEqualTo(Integer.MIN_VALUE);
        assertThat(convert("time", "\"00:00:01.000002003\"")).isEqualTo(1_000_002_003L);
        assertThat(convert("time", "\"00:00:01.000002003\"", "time.precision.mode", "adaptive_time_microseconds")).isEqualTo(1_000_002L);
        assertThat(convert("timestamp", "\"1970-01-01 00:00:01.234Z\"")).isEqualTo(1234L);
        assertThat(convert("timestamp", "-99999999999999")).isEqualTo(-99999999999999L);
        String[] connect = { "time.precision.mode", "connect" };
        assertThat(convert("date", "\"1970-01-03\"", connect)).isEqualTo(new Date(2 * 86_400_000L));
        assertThat(convert("time", "\"00:00:01.000002003\"", connect)).isEqualTo(new Date(1000));
        assertThat(convert("timestamp", "\"1970-01-01 00:00:01.234Z\"", connect)).isEqualTo(new Date(1234));
        assertThat(convert("duration", "\"1mo2d3h\"")).isEqualTo("1mo2d3h");
    }

    @Test
    void blobs() {
        assertThat(convert("blob", "\"0x00ff\"")).isEqualTo(ByteBuffer.wrap(new byte[]{ 0, (byte) 0xff }));
        assertThat(convert("blob", "\"0x00ff\"", "binary.handling.mode", "hex")).isEqualTo("00ff");
        assertThat(convert("blob", "\"0x00ff\"", "binary.handling.mode", "base64")).isEqualTo("AP8=");
        assertThat(convert("blob", "\"0x\"")).isEqualTo(ByteBuffer.wrap(new byte[0]));
    }

    @Test
    void nested() {
        assertThat(convert("list<text>", "[\"a\", null, \"\"]")).isEqualTo(Arrays.asList("a", null, ""));
        assertThat(convert("map<int, boolean>", "{\"1\": true, \"-2\": false}")).isEqualTo(Map.of(1, true, -2, false));
        assertThat(convert("map<timestamp, int>", "{\"1970-01-01 00:00:00.001Z\": 1}")).isEqualTo(Map.of(1L, 1));
        assertThat(convert("map<frozen<list<int>>, text>", "{\"[1, 2]\": \"x\"}")).isEqualTo(Map.of(List.of(1, 2), "x"));
        // Empty keys, which are not null to CQL.
        assertThat(convert("map<int, int>", "{\"\": 1}")).isEqualTo(java.util.Collections.singletonMap(null, 1));
        assertThat(convert("map<uuid, int>", "{\"\": 1}")).isEqualTo(Map.of("", 1));
        assertThat(schema.keySchema().isOptional()).isFalse();
        assertThat(convert("map<frozen<tuple<int, int>>, int>", "{\"\": 1}")).isEqualTo(java.util.Collections.singletonMap(null, 1));
        assertThat(convert("map<frozen<addr>, int>", "{\"\": 1}")).isEqualTo(java.util.Collections.singletonMap(null, 1));
        assertThat(convert("tuple<int, int>", "\"\"")).isNull();
        assertThatThrownBy(() -> convert("addr", "{\"zip\": 1}")).isInstanceOf(DebeziumException.class).hasMessageContaining("zip");
        assertThat(convert("tuple<int, text>", "[1, null]")).isEqualTo(new Struct(schema).put("field1", 1));
        assertThat(convert("set<frozen<addr>>", "[{\"\\\"Street\\\"\": \"s\", \"nos\": [1]}]"))
                .isEqualTo(List.of(new Struct(schema.valueSchema()).put("Street", "s").put("nos", List.of(1))));
        assertThat(schema.valueSchema().name()).isEqualTo("h.ks.addr");
        assertThat(convert("addr", "{\"\\\"Street\\\"\": null, \"nos\": null}")).isEqualTo(new Struct(schema));
    }
}
