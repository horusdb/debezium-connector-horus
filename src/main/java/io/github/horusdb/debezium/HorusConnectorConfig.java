/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Width;

import com.google.common.net.HostAndPort;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.ConfigDefinition;
import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.config.Field;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.data.Envelope.Operation;
import io.debezium.heartbeat.DatabaseHeartbeatImpl;
import io.debezium.heartbeat.Heartbeat;
import io.debezium.jdbc.TemporalPrecisionMode;
import io.debezium.relational.ColumnFilterMode;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Selectors;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables.TableFilter;
import io.debezium.util.Strings;

/** The connector's configuration. A keyspace is a schema to Debezium. */
public final class HorusConnectorConfig extends RelationalDatabaseConnectorConfig {

    /** Whether the stream begins with a copy of the tables. */
    public enum SnapshotMode implements EnumeratedValue {
        INITIAL("initial"),
        NO_DATA("no_data");

        private final String value;

        SnapshotMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    // Which task it is, of how many: HorusConnector sets them.
    static final String TASK = "horus.task";
    static final String TASKS = "horus.tasks";

    static final int DEFAULT_PORT = 9142;
    static final int DEFAULT_HEARTBEAT_INTERVAL_MS = 60_000;

    public static final Field HOSTNAME = Field.create("database.hostname")
            .withDisplayName("Hostnames")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION, 0))
            .withWidth(Width.LONG)
            .withImportance(Importance.HIGH)
            .required()
            .withValidation(HorusConnectorConfig::validateHosts)
            .withDescription("The hostnames or IP addresses of nodes, separated by commas, with a port (host:port) if it is not database.port. The connector reads from one, and goes on with another if it fails.");

    public static final Field PORT = Field.create("database.port")
            .withDisplayName("Port")
            .withType(Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION, 1))
            .withWidth(Width.SHORT)
            .withImportance(Importance.HIGH)
            .withDefault(DEFAULT_PORT)
            .withValidation(Field::isPositiveInteger)
            .withDescription("The nodes' change stream port (their -change-stream-addr).");

    public static final Field USER = Field.create("database.user")
            .withDisplayName("User")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION, 2))
            .withWidth(Width.SHORT)
            .withImportance(Importance.HIGH)
            .withDescription("The user to log in as, on a cluster with authentication. It needs SELECT on the tables, and UNMASK if they have masked columns.");

    public static final Field TLS_ENABLED = Field.create("database.tls.enabled")
            .withDisplayName("Use TLS")
            .withType(Type.BOOLEAN)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL, 0))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDefault(false)
            .withDescription("Whether to connect with TLS. Without it, the password and the rows are not encrypted.");

    public static final Field TLS_CA = tlsFile("database.tls.ca", "CA", 1,
            "PEM file of the CAs the nodes' certificates come from. Those Java trusts if not set.");
    public static final Field TLS_CERT = tlsFile("database.tls.cert", "Client certificate", 2,
            "PEM file of the certificate to present, for nodes with -client-ca. With database.tls.key.");
    public static final Field TLS_KEY = tlsFile("database.tls.key", "Client key", 3,
            "PEM file of the private key of database.tls.cert (PKCS #8, not encrypted).");

    public static final Field SNAPSHOT_MODE = Field.create("snapshot.mode")
            .withDisplayName("Snapshot mode")
            .withEnum(SnapshotMode.class, SnapshotMode.INITIAL)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_SNAPSHOT, 0))
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("What a table begins with: 'initial' (the default), a copy of its rows, then every change since; 'no_data', only the changes from now on.");

    public static final Field HEARTBEAT_INTERVAL = Heartbeat.HEARTBEAT_INTERVAL
            .withDefault(DEFAULT_HEARTBEAT_INTERVAL_MS)
            .withDescription("How often, in milliseconds, the position is saved with a message to the heartbeat topic. 0 turns it off: "
                    + "the position is then only saved with the changes that follow it, and may become too old to resume from while there are none.");

    public static final Field TIME_PRECISION_MODE = RelationalDatabaseConnectorConfig.TIME_PRECISION_MODE
            .withEnum(TemporalPrecisionMode.class, TemporalPrecisionMode.ADAPTIVE)
            .withValidation(HorusConnectorConfig::validateTimePrecisionMode)
            .withDescription("How date, time and timestamp values are represented: 'adaptive' (the default), time in nanoseconds; "
                    + "'adaptive_time_microseconds', time in microseconds; 'connect', as Kafka Connect's Date, Time and Timestamp, in milliseconds.");

    public static final Field SOURCE_INFO_STRUCT_MAKER = CommonConnectorConfig.SOURCE_INFO_STRUCT_MAKER
            .withDefault(HorusSourceInfoStructMaker.class.getName());

    private static final ConfigDefinition CONFIG_DEFINITION = RelationalDatabaseConnectorConfig.CONFIG_DEFINITION.edit()
            .name("Horus")
            .excluding(
                    RelationalDatabaseConnectorConfig.HOSTNAME,
                    RelationalDatabaseConnectorConfig.PORT,
                    RelationalDatabaseConnectorConfig.USER,
                    RelationalDatabaseConnectorConfig.TIME_PRECISION_MODE,
                    CommonConnectorConfig.SOURCE_INFO_STRUCT_MAKER,
                    Heartbeat.HEARTBEAT_INTERVAL,
                    // Those that do not apply.
                    DATABASE_NAME, QUERY_TIMEOUT_MS, TABLE_IGNORE_BUILTIN, SCHEMA_INCLUDE_LIST, SCHEMA_EXCLUDE_LIST, DATABASE_INCLUDE_LIST,
                    DATABASE_EXCLUDE_LIST, INCLUDE_SCHEMA_CHANGES, INCLUDE_SCHEMA_COMMENTS, SNAPSHOT_LOCK_TIMEOUT_MS,
                    SNAPSHOT_SELECT_STATEMENT_OVERRIDES_BY_TABLE, SNAPSHOT_FULL_COLUMN_SCAN_FORCE, SNAPSHOT_TABLES_ORDER_BY_ROW_COUNT,
                    SNAPSHOT_MODE_TABLES, DatabaseHeartbeatImpl.HEARTBEAT_ACTION_QUERY)
            .group(Field.Group.CONNECTION, HOSTNAME, PORT, USER, TLS_ENABLED, TLS_CA, TLS_CERT, TLS_KEY)
            .group(Field.Group.CONNECTOR_SNAPSHOT, SNAPSHOT_MODE)
            .group(Field.Group.CONNECTOR, TIME_PRECISION_MODE, SOURCE_INFO_STRUCT_MAKER)
            .group(Field.Group.ADVANCED_HEARTBEAT, HEARTBEAT_INTERVAL)
            .create();

    static final Field.Set ALL_FIELDS = Field.setOf(CONFIG_DEFINITION.all());

    private final Configuration config;
    private final TableFilter tables;

    public HorusConnectorConfig(Configuration config) {
        super(config, null, HorusConnectorConfig::nameOf, -1, ColumnFilterMode.SCHEMA, false);
        this.config = config;
        this.tables = tableFilter(tableIncludeList(), tableExcludeList());
    }

    static ConfigDef configDef() {
        return CONFIG_DEFINITION.configDef();
    }

    private static Field tlsFile(String name, String displayName, int position, String description) {
        return Field.create(name)
                .withDisplayName(displayName)
                .withType(Type.STRING)
                .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL, position))
                .withWidth(Width.LONG)
                .withImportance(Importance.MEDIUM)
                .withDescription(description);
    }

    private static int validateHosts(Configuration config, Field field, Field.ValidationOutput problems) {
        String value = config.getString(field);
        try {
            if (value == null || !hosts(value, DEFAULT_PORT).isEmpty()) {
                return 0; // (required() is about none)
            }
            problems.accept(field, value, "It has no hostname");
        }
        catch (IllegalArgumentException e) {
            problems.accept(field, value, "It must be hostnames or IP addresses, each with or without a port: " + e.getMessage());
        }
        return 1;
    }

    private static List<HostAndPort> hosts(String value, int port) {
        return Arrays.stream(value.split(",")).map(String::trim).filter(h -> !h.isEmpty()).map(h -> {
            HostAndPort host = HostAndPort.fromString(h).withDefaultPort(port);
            if (host.getHost().isEmpty() || host.getPort() == 0) {
                throw new IllegalArgumentException(h);
            }
            return host;
        }).toList();
    }

    private static int validateTimePrecisionMode(Configuration config, Field field, Field.ValidationOutput problems) {
        TemporalPrecisionMode mode = TemporalPrecisionMode.parse(config.getString(field));
        if (mode == TemporalPrecisionMode.ADAPTIVE || mode == TemporalPrecisionMode.ADAPTIVE_TIME_MICROSECONDS || mode == TemporalPrecisionMode.CONNECT) {
            return 0;
        }
        problems.accept(field, config.getString(field), "It must be 'adaptive', 'adaptive_time_microseconds' or 'connect'");
        return 1;
    }

    private static String nameOf(TableId table) {
        return table.schema() + "." + table.table();
    }

    static TableFilter tableFilter(String include, String exclude) {
        return TableFilter.fromPredicate(Selectors.tableSelector()
                .includeTables(include, HorusConnectorConfig::nameOf)
                .excludeTables(exclude, HorusConnectorConfig::nameOf)
                .build());
    }

    /** Which tables the topics have the changes of. */
    TableFilter tables() {
        return tables;
    }

    /**
     * The regular expression for Horus of the tables that table.include.list has. Those that table.exclude.list has are
     * streamed too, and left out here: there is no expression for "all but these".
     */
    String match() {
        List<String> include = expressions(tableIncludeList());
        return include.isEmpty() ? ".*" : include.stream().collect(Collectors.joining(")|(?:", "(?i)(?:(?:", "))"));
    }

    private static List<String> expressions(String list) {
        return list == null ? List.of()
                // (As Debezium splits it for tables().)
                : Arrays.stream(Strings.RegExSplitter.split(list)).filter(e -> !e.isBlank()).toList();
    }

    /** Whether table.include.list is set, but to nothing, such as a comma: neither all tables nor none may be meant. */
    static boolean includesNothing(Configuration config) {
        String include = config.getString(TABLE_INCLUDE_LIST);
        return include != null && !include.isEmpty() && expressions(include).isEmpty();
    }

    int task() {
        return config.getInteger(TASK, 0);
    }

    int tasks() {
        return config.getInteger(TASKS, 1);
    }

    /** Why there can only be one task, reading one stream; {@code null} if there can be more. */
    String onlyOneTask() {
        if (shouldProvideTransactionMetadata()) {
            return "With provide.transaction.metadata there can only be one task: a transaction may change rows that others would read";
        }
        if (!getSkippedOperations().contains(Operation.TRUNCATE)) {
            return "To get a message when a table is truncated (skipped.operations) there can only be one task: "
                    + "another could already be sending the rows from after it";
        }
        return null;
    }

    List<HostAndPort> hosts() {
        return hosts(config.getString(HOSTNAME), config.getInteger(PORT));
    }

    String user() {
        return config.getString(USER);
    }

    String password() {
        return config.getString(PASSWORD, "");
    }

    boolean tlsEnabled() {
        return config.getBoolean(TLS_ENABLED);
    }

    String tlsCa() {
        return config.getString(TLS_CA);
    }

    String tlsCert() {
        return config.getString(TLS_CERT);
    }

    String tlsKey() {
        return config.getString(TLS_KEY);
    }

    @Override
    public SnapshotMode getSnapshotMode() {
        String value = config.getString(SNAPSHOT_MODE);
        return SnapshotMode.NO_DATA.getValue().equalsIgnoreCase(value) ? SnapshotMode.NO_DATA : SnapshotMode.INITIAL;
    }

    @Override
    public Optional<EnumeratedValue> getSnapshotLockingMode() {
        return Optional.empty();
    }

    @Override
    public Duration getHeartbeatInterval() {
        return Duration.ofMillis(config.getLong(HEARTBEAT_INTERVAL.name(), DEFAULT_HEARTBEAT_INTERVAL_MS));
    }

    @Override
    public boolean isSchemaChangesHistoryEnabled() {
        return false;
    }

    @Override
    public String getContextName() {
        return Module.contextName();
    }

    @Override
    public String getConnectorName() {
        return Module.name();
    }

    @Override
    protected SourceInfoStructMaker<?> getSourceInfoStructMaker(Version version) {
        return getSourceInfoStructMaker(SOURCE_INFO_STRUCT_MAKER, Module.name(), Module.version(), this);
    }
}
