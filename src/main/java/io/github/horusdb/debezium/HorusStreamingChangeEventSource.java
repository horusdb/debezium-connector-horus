package io.github.horusdb.debezium;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;
import io.github.horusdb.horus.changestream.v1.Change;
import io.github.horusdb.horus.changestream.v1.Event;
import io.github.horusdb.horus.changestream.v1.Operation;
import io.github.horusdb.horus.changestream.v1.StreamResponse;
import io.github.horusdb.horus.changestream.v1.TableChanges;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * Reads the change stream, the copies of the tables that it begins with too, and sends the changes on. When a node fails,
 * it goes on from the same position on another one.
 */
final class HorusStreamingChangeEventSource implements StreamingChangeEventSource<HorusPartition, HorusOffsetContext> {

    private static final Logger LOGGER = LoggerFactory.getLogger(HorusStreamingChangeEventSource.class);

    private static final Duration POLL = Duration.ofMillis(200);
    private static final long MIN_WAIT_MS = 50;
    private static final long MAX_WAIT_MS = 5_000;

    private final HorusConnectorConfig config;
    private final ChangeStream.Channels channels;
    private final EventDispatcher<HorusPartition, TableId> dispatcher;
    private final ErrorHandler errorHandler;
    private final Clock clock;
    private final HorusDatabaseSchema schema;

    HorusStreamingChangeEventSource(HorusConnectorConfig config, ChangeStream.Channels channels, EventDispatcher<HorusPartition, TableId> dispatcher,
                                    ErrorHandler errorHandler, Clock clock, HorusDatabaseSchema schema) {
        this.config = config;
        this.channels = channels;
        this.dispatcher = dispatcher;
        this.errorHandler = errorHandler;
        this.clock = clock;
        this.schema = schema;
    }

    @Override
    public void execute(ChangeEventSourceContext context, HorusPartition partition, HorusOffsetContext previous) throws InterruptedException {
        HorusOffsetContext offset = previous != null ? previous : new HorusOffsetContext(config, null);
        try {
            List<String> hosts = config.hosts();
            int host = ThreadLocalRandom.current().nextInt(hosts.size());
            int failures = 0; // since something was last received
            while (context.isRunning()) {
                String name = hosts.get(host++ % hosts.size());
                try (ChangeStream stream = new ChangeStream(channels.to(name), config, ChangeStream.request(config, offset.position()))) {
                    LOGGER.info("Reading the changes from {}", name);
                    while (context.isRunning()) {
                        StreamResponse response = stream.next(POLL);
                        if (response != null) {
                            failures = 0;
                            handle(partition, offset, response);
                        }
                    }
                }
                catch (StatusRuntimeException e) {
                    if (ChangeStream.isRefusal(e)) {
                        throw refused(e);
                    }
                    LOGGER.warn("The change stream from {} broke, going on with the next node: {}", name, e.getStatus());
                    sleep(context, waitAfter(++failures, hosts.size()));
                }
            }
        }
        catch (InterruptedException e) {
            throw e;
        }
        catch (Exception e) {
            errorHandler.setProducerThrowable(e);
        }
    }

    /** Twice as long each time every node was tried, and none sent anything. */
    private static long waitAfter(int failures, int hosts) {
        return Math.min(MAX_WAIT_MS, MIN_WAIT_MS << Math.min(10, (failures - 1) / hosts));
    }

    private static void sleep(ChangeEventSourceContext context, long millis) throws InterruptedException {
        for (long left = millis; left > 0 && context.isRunning(); left -= POLL.toMillis()) {
            Thread.sleep(Math.min(left, POLL.toMillis()));
        }
    }

    private static DebeziumException refused(StatusRuntimeException e) {
        String message = "Horus refuses the change stream: " + e.getStatus().getDescription();
        if (e.getStatus().getCode() == Status.Code.OUT_OF_RANGE) {
            message += ". Changes may have been missed: delete the connector's offset, for it to begin with a copy of the tables again (snapshot.mode = initial)";
        }
        return new DebeziumException(message, e);
    }

    private void handle(HorusPartition partition, HorusOffsetContext offset, StreamResponse response) throws InterruptedException {
        boolean first = offset.position() == null;
        for (TableChanges table : response.getTablesList()) {
            TableId id = new TableId(null, table.getKeyspace(), table.getTable());
            if (!config.tables().isIncluded(id)) {
                continue;
            }
            if (table.hasSchema()) {
                schema.apply(id, table.getSchema());
            }
            for (Change change : table.getChangesList()) {
                offset.change(id, micros(change.getTimestamp()), table.getTransaction().isEmpty() ? null : table.getTransaction(),
                        change.getOperation() == Operation.COPY);
                dispatcher.dispatchDataChangeEvent(partition, id, new HorusChangeRecordEmitter(partition, offset, clock, config, schema, id, change));
            }
            if (table.getEvent() != Event.NONE) {
                happened(partition, offset, id, table.getEvent(), micros(response.getCurrentTime()));
            }
        }
        // All of it was sent on: what follows has the new position.
        offset.position(response.getPosition());
        if (offset.getTransactionContext().isTransactionInProgress()) {
            dispatcher.dispatchTransactionCommittedEvent(partition, offset, micros(response.getCurrentTime()));
        }
        if (first) {
            // Kept at once: one that starts again without it would miss what changed until then (snapshot.mode = no_data).
            dispatcher.alwaysDispatchHeartbeatEvent(partition, offset);
        }
        else {
            dispatcher.dispatchHeartbeatEvent(partition, offset);
        }
    }

    private void happened(HorusPartition partition, HorusOffsetContext offset, TableId id, Event event, Instant at) throws InterruptedException {
        switch (event) {
            case TRUNCATED -> {
                LOGGER.info("Table {} was truncated", id);
                offset.change(id, at, null, false);
                dispatcher.dispatchDataChangeEvent(partition, id, new HorusChangeRecordEmitter(partition, offset, clock, config, schema, id, null));
            }
            case DROPPED -> LOGGER.warn("Table {} was dropped. No message is sent for its rows", id);
            case CAPTURE_STOPPED -> LOGGER.warn("Table {} does not capture its changes any more (cdc = false): they are missed until it does again", id);
            default -> LOGGER.warn("Unknown event of table {}: {}", id, event);
        }
    }

    private static Instant micros(long micros) {
        return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1_000);
    }
}
