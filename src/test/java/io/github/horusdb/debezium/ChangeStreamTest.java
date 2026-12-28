/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.grpc.Status;

class ChangeStreamTest {

    @Test
    void describesErrors() {
        Status status = Status.UNAVAILABLE;
        assertThat(ChangeStream.describe(status.asRuntimeException())).isEqualTo("UNAVAILABLE");
        assertThat(ChangeStream.describe(status.withDescription("gone").asRuntimeException())).isEqualTo("UNAVAILABLE: gone");
        assertThat(ChangeStream.describe(status.withCause(new Exception("refused")).asRuntimeException())).isEqualTo("UNAVAILABLE: refused");
    }
}
