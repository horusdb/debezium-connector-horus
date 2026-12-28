/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.util.Properties;

import io.debezium.util.IoUtil;

/** The connector's name and version. */
final class Module {

    private static final Properties INFO = IoUtil.loadProperties(Module.class, "io/github/horusdb/debezium/build.version");

    private Module() {
    }

    static String version() {
        return INFO.getProperty("version");
    }

    static String name() {
        return "horus";
    }

    /** The name in logs and JMX metrics. */
    static String contextName() {
        return "Horus";
    }
}
