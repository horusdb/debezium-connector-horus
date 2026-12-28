/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.TextNode;

import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig.BinaryHandlingMode;
import io.debezium.data.Uuid;
import io.debezium.data.VariableScaleDecimal;
import io.debezium.jdbc.JdbcValueConverters.DecimalMode;
import io.debezium.jdbc.TemporalPrecisionMode;
import io.debezium.relational.Column;
import io.debezium.relational.ValueConverter;
import io.debezium.relational.ValueConverterProvider;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.time.Date;
import io.debezium.time.MicroTime;
import io.debezium.time.NanoTime;
import io.debezium.time.Timestamp;

/** The Kafka Connect schema of each CQL type, and its values from the JSON of the change stream. */
final class HorusValueConverter implements ValueConverterProvider {

    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSX", Locale.ROOT);
    private static final long DATE_EPOCH = 1L << 31;

    private final DecimalMode decimals;
    private final TemporalPrecisionMode times;
    private final BinaryHandlingMode blobs;
    private final SchemaNameAdjuster names;
    private final SchemaNameAdjuster fieldNames;
    private final String prefix;
    // Debezium asks for the converter of a Column, whose type is a text: these are the types by it.
    private final Map<String, ColumnType> types = new ConcurrentHashMap<>();

    /** The type of a column, of a table in the keyspace, and whether it is of the primary key. */
    private record ColumnType(String keyspace, CqlType type, boolean isKey) {
    }

    HorusValueConverter(HorusConnectorConfig config) {
        this.decimals = config.getDecimalMode();
        this.times = config.getTemporalPrecisionMode();
        this.blobs = config.binaryHandlingMode();
        this.names = config.schemaNameAdjuster();
        this.fieldNames = config.fieldNameAdjuster();
        this.prefix = config.getLogicalName();
    }

    /** The text that stands for the type of a column, of a table in the keyspace, as its type expression. */
    String expressionOf(String keyspace, CqlType type, boolean isKey) {
        String expression = (isKey ? "key " : "") + keyspace + "." + type;
        types.put(expression, new ColumnType(keyspace, type, isKey));
        return expression;
    }

    @Override
    public SchemaBuilder schemaBuilder(Column column) {
        ColumnType type = types.get(column.typeExpression());
        return schemaOf(type.type, type.keyspace);
    }

    @Override
    public ValueConverter converter(Column column, Field field) {
        ColumnType type = types.get(column.typeExpression());
        return value -> {
            JsonNode node = (JsonNode) value;
            Object out = convert(type.type, node, field.schema());
            if (out != null || !type.isKey || node == null || node.isNull()) {
                return out; // (a change of static columns has no clustering columns)
            }
            // Not null: it would be the key of another row, or of the static columns.
            if (field.schema().type() == Schema.Type.STRING) {
                return "";
            }
            throw new DebeziumException("A row has an empty value of type " + type.type + " in the key column " + column.name()
                    + ", which a message cannot have");
        };
    }

    private SchemaBuilder schemaOf(CqlType type, String keyspace) {
        if (type.isUserType()) {
            SchemaBuilder struct = SchemaBuilder.struct().name(names.adjust(prefix + "." + keyspace + "." + type.name()));
            for (int i = 0; i < type.fields().size(); i++) {
                struct.field(fieldNames.adjust(type.fields().get(i)), schemaOf(type.args().get(i), keyspace).optional().build());
            }
            return struct;
        }
        return switch (type.name()) {
            case "boolean" -> SchemaBuilder.bool();
            case "tinyint" -> SchemaBuilder.int8();
            case "smallint" -> SchemaBuilder.int16();
            case "int" -> SchemaBuilder.int32();
            case "bigint", "counter" -> SchemaBuilder.int64();
            case "float" -> SchemaBuilder.float32();
            case "double" -> SchemaBuilder.float64();
            case "varint" -> switch (decimals) {
                case PRECISE -> Decimal.builder(0);
                case DOUBLE -> SchemaBuilder.float64();
                case STRING -> SchemaBuilder.string();
            };
            case "decimal" -> switch (decimals) {
                case PRECISE -> VariableScaleDecimal.builder();
                case DOUBLE -> SchemaBuilder.float64();
                case STRING -> SchemaBuilder.string();
            };
            case "date" -> times == TemporalPrecisionMode.CONNECT ? org.apache.kafka.connect.data.Date.builder() : Date.builder();
            case "time" -> switch (times) {
                case CONNECT -> org.apache.kafka.connect.data.Time.builder();
                case ADAPTIVE_TIME_MICROSECONDS -> MicroTime.builder();
                default -> NanoTime.builder();
            };
            case "timestamp" -> times == TemporalPrecisionMode.CONNECT ? org.apache.kafka.connect.data.Timestamp.builder() : Timestamp.builder();
            case "uuid", "timeuuid" -> Uuid.builder();
            case "blob" -> blobs == BinaryHandlingMode.BYTES ? SchemaBuilder.bytes() : SchemaBuilder.string();
            case "list", "set" -> SchemaBuilder.array(schemaOf(type.args().get(0), keyspace).optional().build());
            case "map" -> SchemaBuilder.map(keySchemaOf(type.args().get(0), keyspace), schemaOf(type.args().get(1), keyspace).optional().build());
            case "tuple" -> {
                SchemaBuilder struct = SchemaBuilder.struct();
                for (int i = 0; i < type.args().size(); i++) {
                    struct.field("field" + (i + 1), schemaOf(type.args().get(i), keyspace).optional().build());
                }
                yield struct;
            }
            // text, ascii, inet and duration, as CQL writes them; and any type a newer Horus may have.
            default -> SchemaBuilder.string();
        };
    }

    /** The schema of a map's keys: optional if an empty one, which CQL allows of any type, is no value of the schema. */
    private Schema keySchemaOf(CqlType type, String keyspace) {
        SchemaBuilder schema = schemaOf(type, keyspace);
        boolean hasEmpty = schema.type() == Schema.Type.STRING || !type.isNested() && type.name().equals("blob");
        return hasEmpty ? schema.build() : schema.optional().build();
    }

    private Object convert(CqlType type, JsonNode value, Schema schema) {
        if (value == null || value.isNull() || type.isNested() && value.isTextual()) {
            return null; // (a text for a nested one is "", an empty value)
        }
        if (type.isUserType()) {
            Struct struct = new Struct(schema);
            for (Map.Entry<String, JsonNode> e : value.properties()) {
                int i = type.fields().indexOf(Json.unquote(e.getKey()));
                if (i < 0) {
                    throw new DebeziumException("A value of type " + type.name() + " has a field that its definition lacks: " + e.getKey());
                }
                Field field = schema.fields().get(i);
                struct.put(field, convert(type.args().get(i), e.getValue(), field.schema()));
            }
            return struct;
        }
        if (!type.isNested()) {
            return scalar(type.name(), value, schema);
        }
        switch (type.name()) {
            case "map":
                Map<Object, Object> map = new LinkedHashMap<>();
                CqlType keys = type.args().get(0);
                for (Map.Entry<String, JsonNode> e : value.properties()) {
                    // Keys are strings in JSON: one that is not a string in itself has its JSON there.
                    JsonNode key = keys.isNested() && !e.getKey().isEmpty() ? Json.parse(e.getKey()) : TextNode.valueOf(e.getKey());
                    map.put(convert(keys, key, schema.keySchema()), convert(type.args().get(1), e.getValue(), schema.valueSchema()));
                }
                return map;
            case "tuple":
                Struct struct = new Struct(schema);
                for (int i = 0; i < value.size(); i++) {
                    Field field = schema.fields().get(i);
                    struct.put(field, convert(type.args().get(i), value.get(i), field.schema()));
                }
                return struct;
            case "list", "set":
                List<Object> list = new ArrayList<>(value.size());
                for (JsonNode e : value) {
                    list.add(convert(type.args().get(0), e, schema.valueSchema()));
                }
                return list;
            default:
                return value.toString();
        }
    }

    private Object scalar(String type, JsonNode node, Schema schema) {
        String value = node.asText();
        switch (type) {
            case "text", "ascii":
                return value;
            case "blob":
                return blob(value);
        }
        if (value.isEmpty()) {
            // An empty value, which CQL allows of any type.
            return schema.type() == Schema.Type.STRING && !schema.isOptional() ? "" : null;
        }
        return switch (type) {
            case "boolean" -> Boolean.valueOf(value);
            case "tinyint" -> Byte.valueOf(value);
            case "smallint" -> Short.valueOf(value);
            case "int" -> Integer.valueOf(value);
            case "bigint", "counter" -> Long.valueOf(value);
            case "float" -> Float.valueOf(value);
            case "double" -> Double.valueOf(value);
            case "varint" -> switch (decimals) {
                case PRECISE -> new BigDecimal(new BigInteger(value));
                case DOUBLE -> Double.valueOf(value);
                case STRING -> value;
            };
            case "decimal" -> switch (decimals) {
                case PRECISE -> VariableScaleDecimal.fromLogical(schema, new BigDecimal(value));
                case DOUBLE -> Double.valueOf(value);
                case STRING -> value;
            };
            case "date" -> {
                // (Those of years without four digits are numbers.)
                long days = isNumber(value) ? Long.parseLong(value) - DATE_EPOCH : LocalDate.parse(value).toEpochDay();
                yield times == TemporalPrecisionMode.CONNECT ? new java.util.Date(days * 86_400_000) : (Object) (int) days;
            }
            case "time" -> {
                long nanos = LocalTime.parse(value).toNanoOfDay();
                yield switch (times) {
                    case CONNECT -> new java.util.Date(nanos / 1_000_000);
                    case ADAPTIVE_TIME_MICROSECONDS -> nanos / 1_000;
                    default -> (Object) nanos;
                };
            }
            case "timestamp" -> {
                long millis = isNumber(value) ? Long.parseLong(value) : TIMESTAMP.parse(value, Instant::from).toEpochMilli();
                yield times == TemporalPrecisionMode.CONNECT ? new java.util.Date(millis) : (Object) millis;
            }
            default -> value;
        };
    }

    private Object blob(String value) {
        byte[] bytes = HexFormat.of().parseHex(value, 2, value.length());
        return switch (blobs) {
            case BYTES -> ByteBuffer.wrap(bytes);
            case HEX -> value.substring(2);
            case BASE64 -> Base64.getEncoder().encodeToString(bytes);
            case BASE64_URL_SAFE -> Base64.getUrlEncoder().encodeToString(bytes);
        };
    }

    private static boolean isNumber(String s) {
        return s.indexOf('-', 1) < 0;
    }
}
