/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;

import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.DebeziumException;
import io.debezium.bean.StandardBeanNames;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.Field;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.base.QueueProviderService;
import io.debezium.connector.base.QueueProviderServiceProvider;
import io.debezium.connector.common.BaseSourceTask;
import io.debezium.connector.common.CdcSourceTaskContext;
import io.debezium.connector.common.DebeziumHeaderProducer;
import io.debezium.connector.common.DebeziumHeaderProducerProvider;
import io.debezium.converters.custom.CustomConverterServiceProvider;
import io.debezium.heartbeat.HeartbeatFactory;
import io.debezium.pipeline.ChangeEventSourceCoordinator;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.monitor.OffsetActivityMonitorServiceProvider;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.spi.Offsets;
import io.debezium.processors.PostProcessorRegistryServiceProvider;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaFactory;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.service.spi.ServiceRegistry;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.debezium.util.Clock;

/** One of the connector's tasks: it puts Debezium's parts together around the streams of its slices. */
public final class HorusConnectorTask extends BaseSourceTask<HorusPartition, HorusOffsetContext> {

    private static final String CONTEXT_NAME = "horus-connector-task";

    private HorusConnectorConfig config;
    private CdcSourceTaskContext<HorusConnectorConfig> context;
    private volatile ChangeEventQueue<DataChangeEvent> queue;
    private volatile ErrorHandler errorHandler;
    private volatile HorusDatabaseSchema schema;

    @Override
    public String version() {
        return Module.version();
    }

    @Override
    public CdcSourceTaskContext<? extends CommonConnectorConfig> preStart(Configuration configuration) {
        config = new HorusConnectorConfig(configuration);
        context = new CdcSourceTaskContext<>(configuration, config, String.valueOf(config.task()), config.getCustomMetricTags());
        return context;
    }

    @Override
    protected ChangeEventSourceCoordinator<HorusPartition, HorusOffsetContext> start(Configuration configuration) {
        TopicNamingStrategy<TableId> topics = config.getTopicNamingStrategy(CommonConnectorConfig.TOPIC_NAMING_STRATEGY);
        SchemaNameAdjuster names = config.schemaNameAdjuster();
        ServiceRegistry services = config.getServiceRegistry();
        registerServiceProviders(services);

        schema = new HorusDatabaseSchema(config, names, topics, services.tryGetService(CustomConverterRegistry.class), context);
        config.getBeanRegistry().add(StandardBeanNames.CONFIGURATION, configuration);
        config.getBeanRegistry().add(StandardBeanNames.CONNECTOR_CONFIG, config);
        config.getBeanRegistry().add(StandardBeanNames.DATABASE_SCHEMA, schema);
        config.getBeanRegistry().add(StandardBeanNames.CDC_SOURCE_TASK_CONTEXT, context);

        Offsets<HorusPartition, HorusOffsetContext> offsets = getPreviousOffsets(
                () -> new HashSet<>(HorusPartition.all(config.getLogicalName())), new HorusOffsetContext.Loader(config));
        List<Slice> slices = Slice.of(config, offsets.getOffsets()::get);
        if (slices.get(0).partition.slices() > 1 && config.onlyOneTask() != null) {
            throw new DebeziumException(config.onlyOneTask() + ". This connector had more: delete its offsets, for it to begin again with one");
        }
        Progress progress = new Progress(slices);

        queue = new ChangeEventQueue.Builder<DataChangeEvent>()
                .pollInterval(config.getPollInterval())
                .pollDispatchInterval(config.getPollDispatchInterval())
                .maxBatchSize(config.getMaxBatchSize())
                .maxQueueSize(config.getMaxQueueSize())
                .maxQueueSizeInBytes(config.getMaxQueueSizeInBytes())
                .queueProvider(services.tryGetService(QueueProviderService.class).getQueueProvider())
                .loggingContextSupplier(() -> context.configureLoggingContext(CONTEXT_NAME))
                .build();
        errorHandler = new ErrorHandler(HorusConnector.class, config, queue, errorHandler);
        HorusEventMetadataProvider metadata = new HorusEventMetadataProvider();
        EventDispatcher<HorusPartition, TableId> dispatcher = new EventDispatcher<>(
                config, topics, schema, queue, config.tables(), DataChangeEvent::new, metadata,
                new HeartbeatFactory<>().getScheduledHeartbeat(config, null, null, queue),
                names, services.tryGetService(DebeziumHeaderProducer.class));
        NotificationService<HorusPartition, HorusOffsetContext> notifications = new NotificationService<>(
                getNotificationChannels(), config, SchemaFactory.get(), dispatcher::enqueueNotification);
        HorusStreamingChangeEventSource stream = new HorusStreamingChangeEventSource(
                config, ChangeStream.channels(config), dispatcher, errorHandler, Clock.system(), schema, slices, progress);

        ChangeEventSourceCoordinator<HorusPartition, HorusOffsetContext> coordinator = new ChangeEventSourceCoordinator<>(
                // (It only passes one on to the stream, which has all of them.)
                Offsets.of(slices.get(0).partition, slices.get(0).offset), errorHandler, HorusConnector.class, config, new HorusChangeEventSourceFactory(stream),
                new HorusMetricsFactory(progress), dispatcher, schema, null, notifications, services.tryGetService(SnapshotterService.class));
        coordinator.start(context, queue, metadata);
        return coordinator;
    }

    @Override
    protected String connectorName() {
        return Module.name();
    }

    @Override
    protected List<SourceRecord> doPoll() throws InterruptedException {
        return queue.poll().stream().map(DataChangeEvent::getRecord).toList();
    }

    @Override
    protected Optional<ErrorHandler> getErrorHandler() {
        return Optional.ofNullable(errorHandler);
    }

    @Override
    protected void doStop() {
        if (schema != null) {
            schema.close();
        }
    }

    @Override
    protected Iterable<Field> getAllConfigurationFields() {
        return HorusConnectorConfig.ALL_FIELDS;
    }

    // All but the snapshotter: the stream has the copies of the tables.
    @Override
    protected void registerServiceProviders(ServiceRegistry services) {
        services.registerServiceProvider(new PostProcessorRegistryServiceProvider());
        services.registerServiceProvider(new DebeziumHeaderProducerProvider());
        services.registerServiceProvider(new CustomConverterServiceProvider());
        services.registerServiceProvider(new QueueProviderServiceProvider());
        services.registerServiceProvider(new OffsetActivityMonitorServiceProvider());
    }
}
