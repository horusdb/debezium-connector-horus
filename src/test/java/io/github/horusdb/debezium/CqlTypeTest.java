/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

class CqlTypeTest {

    private static final CqlType INT = new CqlType("int", List.of(), null);
    private static final CqlType ADDRESS = new CqlType("Address \"x\"", List.of(INT), List.of("no"));

    private static CqlType parse(String type) {
        return CqlType.parse(type, Map.of(ADDRESS.name(), ADDRESS, "plain", ADDRESS));
    }

    @Test
    void parses() {
        assertThat(parse("int")).isEqualTo(INT);
        assertThat(parse("frozen<list<int>>").toString()).isEqualTo("list<int>");
        assertThat(parse("map<text, frozen<set<tuple<int, plain>>>>").toString())
                .isEqualTo("map<text, set<tuple<int, \"Address \"\"x\"\"\"{\"no\" int}>>>");
        assertThat(parse("frozen<\"Address \"\"x\"\"\">")).isEqualTo(ADDRESS);
    }

    @Test
    void refusesWhatIsNoType() {
        for (String bad : List.of("", "list<int", "list<int>>", "\"Unknown\"", "\"open", "map<int, >")) {
            assertThatThrownBy(() -> parse(bad)).as(bad).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(bad);
        }
    }
}
