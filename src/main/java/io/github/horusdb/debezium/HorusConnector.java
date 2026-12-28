/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.Task;

import com.google.common.net.HostAndPort;

import io.debezium.config.Configuration;
import io.debezium.config.Field;
import io.debezium.connector.common.RelationalBaseSourceConnector;
import io.debezium.text.ParsingException;
import io.github.horusdb.horus.changestream.v1.Start;
import io.github.horusdb.horus.changestream.v1.StreamRequest;
import io.grpc.StatusRuntimeException;

/** Writes the changes of a Horus cluster's tables to Kafka. */
public final class HorusConnector extends RelationalBaseSourceConnector {

    private static final String TASKS_MAX = "tasks.max";

    private Map<String, String> properties;

    @Override
    public String version() {
        return Module.version();
    }

    @Override
    public void start(Map<String, String> properties) {
        this.properties = Map.copyOf(properties);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return HorusConnectorTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        int tasks = Math.min(maxTasks, HorusPartition.MAX_SLICES);
        List<Map<String, String>> out = new ArrayList<>();
        for (int i = 0; i < tasks; i++) {
            Map<String, String> task = new HashMap<>(properties);
            task.put(HorusConnectorConfig.TASK, String.valueOf(i));
            task.put(HorusConnectorConfig.TASKS, String.valueOf(tasks));
            out.add(task);
        }
        return out;
    }

    @Override
    public void stop() {
    }

    @Override
    public ConfigDef config() {
        return HorusConnectorConfig.configDef();
    }

    @Override
    protected Map<String, ConfigValue> validateAllFields(Configuration config) {
        Map<String, ConfigValue> results = validateEach(config);
        boolean cert = config.getString(HorusConnectorConfig.TLS_CERT) != null;
        if (cert != (config.getString(HorusConnectorConfig.TLS_KEY) != null)) {
            results.get(cert ? HorusConnectorConfig.TLS_KEY.name() : HorusConnectorConfig.TLS_CERT.name())
                    .addErrorMessage("The client certificate and its key are needed both, or neither");
        }
        ConfigValue include = results.get(HorusConnectorConfig.TABLE_INCLUDE_LIST.name());
        if (include.errorMessages().isEmpty() && HorusConnectorConfig.includesNothing(config)) {
            include.addErrorMessage("It has no expression: leave it out to have all tables");
        }
        if (severalTasks(config) && results.values().stream().allMatch(v -> v.errorMessages().isEmpty())) {
            String reason = new HorusConnectorConfig(config).onlyOneTask();
            if (reason != null) {
                results.computeIfAbsent(TASKS_MAX, ConfigValue::new).addErrorMessage(reason);
            }
        }
        return results;
    }

    private static Map<String, ConfigValue> validateEach(Configuration config) {
        // Debezium does not expect that a list of regular expressions cannot be split, as with a backslash at its end.
        List<Field> fields = new ArrayList<>();
        Map<String, ConfigValue> unreadable = new HashMap<>();
        for (Field field : HorusConnectorConfig.ALL_FIELDS) {
            try {
                field.validate(config, (f, value, problem) -> {
                });
                fields.add(field);
            }
            catch (ParsingException e) {
                // (Without its value: Kafka Connect wants that of a list as one.)
                ConfigValue result = new ConfigValue(field.name());
                result.addErrorMessage(e.getMessage());
                unreadable.put(field.name(), result);
            }
        }
        Map<String, ConfigValue> results = new HashMap<>(config.validate(Field.setOf(fields)));
        results.putAll(unreadable);
        return results;
    }

    private static boolean severalTasks(Configuration config) {
        try {
            return config.getInteger(TASKS_MAX, 1) > 1;
        }
        catch (NumberFormatException e) {
            return false; // (Kafka Connect refuses it)
        }
    }

    /** Asks a node for the stream, which it refuses if the user or the tables are wrong. */
    @Override
    protected void validateConnection(Map<String, ConfigValue> results, Configuration configuration) {
        ConfigValue hostname = results.get(HorusConnectorConfig.HOSTNAME.name());
        try {
            HorusConnectorConfig config = new HorusConnectorConfig(configuration);
            ChangeStream.Channels channels = ChangeStream.channels(config);
            StreamRequest request = ChangeStream.request(config, null, null).toBuilder()
                    .setStart(Start.START_LATEST).build();
            Duration wait = config.getConnectionValidationTimeout().dividedBy(config.hosts().size());
            String problem = "";
            for (HostAndPort host : config.hosts()) {
                BlockingQueue<ChangeStream.Received> received = new LinkedBlockingQueue<>();
                ChangeStream.Received first;
                try (ChangeStream stream = new ChangeStream(channels.to(host), config, request, received)) {
                    first = received.poll(wait.toMillis(), TimeUnit.MILLISECONDS);
                }
                if (first == null) {
                    problem = host + " did not answer";
                }
                else if (first.response() != null) {
                    return;
                }
                else {
                    StatusRuntimeException e = first.error();
                    problem = host + ": " + ChangeStream.describe(e);
                    if (ChangeStream.isRefusal(e)) {
                        break;
                    }
                }
            }
            hostname.addErrorMessage("Unable to read the change stream: " + problem);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            hostname.addErrorMessage("Interrupted");
        }
        catch (RuntimeException e) {
            hostname.addErrorMessage("Unable to connect: " + e.getMessage());
        }
    }
}
