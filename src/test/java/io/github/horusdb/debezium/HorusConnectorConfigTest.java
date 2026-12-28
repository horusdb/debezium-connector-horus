/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.common.net.HostAndPort;

import io.debezium.config.Configuration;

class HorusConnectorConfigTest {

    private static Configuration configuration(String... options) {
        Configuration.Builder config = Configuration.create().with("topic.prefix", "h").with("database.hostname", "a");
        for (int i = 0; i < options.length; i += 2) {
            config.with(options[i], options[i + 1]);
        }
        return config.build();
    }

    private static List<String> errors(String field, String... options) {
        var results = new HorusConnector().validateAllFields(configuration(options));
        results.forEach((name, value) -> {
            if (!name.equals(field)) {
                assertThat(value.errorMessages()).as(name).isEmpty();
            }
        });
        return results.containsKey(field) ? results.get(field).errorMessages() : List.of();
    }

    @Test
    void validatesHosts() {
        String field = "database.hostname";
        for (String good : List.of("a", "a, b:1 ,", "10.0.0.1:9142", "::1", "[::1]:9142")) {
            assertThat(errors(field, field, good)).as(good).isEmpty();
        }
        for (String bad : List.of("", ",", " , ", ":9142", "a:x", "a:0", "a:99999", "[::1")) {
            assertThat(errors(field, field, bad)).as(bad).isNotEmpty();
        }
    }

    @Test
    void hostsHaveAPort() {
        assertThat(new HorusConnectorConfig(configuration("database.hostname", "a, b:1,::1,[::2]:3", "database.port", "5")).hosts())
                .containsExactly(HostAndPort.fromParts("a", 5), HostAndPort.fromParts("b", 1), HostAndPort.fromParts("::1", 5),
                        HostAndPort.fromParts("::2", 3));
    }

    @Test
    void validatesTables() {
        String field = "table.include.list";
        assertThat(errors(field, field, "ks\\..*,ks2.t")).isEmpty();
        assertThat(errors(field, field, "")).isEmpty();
        assertThat(errors(field, field, ",")).isNotEmpty();
        assertThat(errors(field, field, " , ")).isNotEmpty();
        for (String list : List.of(field, "table.exclude.list", "column.exclude.list")) {
            assertThat(errors(list, list, "ks\\", "tasks.max", "4")).as(list).isNotEmpty(); // the escape of nothing
            assertThat(errors(list, list, "ks(")).as(list).isNotEmpty();
        }
    }

    @Test
    void validatesTasks() {
        assertThat(errors("tasks.max", "tasks.max", "4")).isEmpty();
        assertThat(errors("tasks.max", "tasks.max", "many")).isEmpty(); // Kafka Connect refuses it
        assertThat(errors("tasks.max", "tasks.max", "4", "provide.transaction.metadata", "true")).hasSize(1);
        assertThat(errors("tasks.max", "tasks.max", "4", "skipped.operations", "none")).hasSize(1);
        assertThat(errors("tasks.max", "tasks.max", "1", "skipped.operations", "none")).isEmpty();
    }

    @Test
    void validatesTheClientCertificate() {
        assertThat(errors("database.tls.key", "database.tls.cert", "c")).hasSize(1);
        assertThat(errors("database.tls.cert", "database.tls.key", "k")).hasSize(1);
        assertThat(errors("", "database.tls.cert", "c", "database.tls.key", "k")).isEmpty();
    }

    @Test
    void matchesTheTables() {
        assertThat(new HorusConnectorConfig(configuration()).match()).isEqualTo(".*");
        Map.of("ks.t", true, "KS.T", true, "ks2.u1", true, "ks2.u,1", false, "ks.t2", false).forEach((table, matches) -> assertThat(
                table.matches(new HorusConnectorConfig(configuration("table.include.list", "ks\\.t , ks2\\.u[0-9]{1\\,2},")).match()))
                .as(table).isEqualTo(matches));
        // Split as Debezium does: here at a comma after an escaped backslash.
        HorusConnectorConfig config = new HorusConnectorConfig(configuration("table.include.list", "ks\\.a\\\\,ks\\.b"));
        assertThat("ks.b".matches(config.match())).isTrue();
        assertThat(config.tables().isIncluded(new io.debezium.relational.TableId(null, "ks", "b"))).isTrue();
    }
}
