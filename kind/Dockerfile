# Copyright 2026 horusdb
# SPDX-License-Identifier: Apache-2.0

# Strimzi's image of Kafka with the connector, for a KafkaConnect resource.
# The context is a folder where the plugin's zip is unpacked.
ARG KAFKA_IMAGE
FROM ${KAFKA_IMAGE}
COPY . /opt/kafka/plugins/
