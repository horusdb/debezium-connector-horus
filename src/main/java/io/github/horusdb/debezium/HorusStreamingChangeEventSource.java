/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.net.HostAndPort;

import io.debezium.DebeziumException;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.monitor.OffsetActivityMonitor;
import io.debezium.pipeline.monitor.OffsetActivityMonitorService;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;
import io.github.horusdb.horus.changestream.v1.Change;
import io.github.horusdb.horus.changestream.v1.Event;
import io.github.horusdb.horus.changestream.v1.Operation;
import io.github.horusdb.horus.changestream.v1.Schema;
import io.github.horusdb.horus.changestream.v1.StreamResponse;
import io.github.horusdb.horus.changestream.v1.TableChanges;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * Reads the change streams of a task's slices, the copies of the tables that they begin with too, and sends the changes on.
 * When a node fails, it goes on from the same position on another one.
 */
final class HorusStreamingChangeEventSource implements StreamingChangeEventSource<HorusPartition, HorusOffsetContext> {

    private static final Logger LOGGER = LoggerFactory.getLogger(HorusStreamingChangeEventSource.class);

    private static final Duration POLL = Duration.ofMillis(200);
    private static final long MIN_WAIT_MS = 50;
    private static final long MAX_WAIT_MS = 5_000;
    private static final Duration SILENCE = Duration.ofMinutes(1);

    private final HorusConnectorConfig config;
    private final ChangeStream.Channels channels;
    private final EventDispatcher<HorusPartition, TableId> dispatcher;
    private final ErrorHandler errorHandler;
    private final Clock clock;
    private final HorusDatabaseSchema schema;
    private final List<Slice> slices;
    private final Progress progress;
    private final List<HostAndPort> hosts;
    private int nextHost;

    HorusStreamingChangeEventSource(HorusConnectorConfig config, ChangeStream.Channels channels, EventDispatcher<HorusPartition, TableId> dispatcher,
                                    ErrorHandler errorHandler, Clock clock, HorusDatabaseSchema schema, List<Slice> slices, Progress progress) {
        this.config = config;
        this.channels = channels;
        this.dispatcher = dispatcher;
        this.errorHandler = errorHandler;
        this.clock = clock;
        this.schema = schema;
        this.slices = slices;
        this.progress = progress;
        this.hosts = config.hosts();
        this.nextHost = ThreadLocalRandom.current().nextInt(hosts.size());
    }

    @Override
    public Optional<OffsetActivityMonitor<HorusPartition, HorusOffsetContext>> getOffsetActivityMonitor() {
        return Optional.of(progress);
    }

    @Override
    public void execute(ChangeEventSourceContext context, HorusPartition partition, HorusOffsetContext offset) throws InterruptedException {
        OffsetActivityMonitorService monitor = OffsetActivityMonitorService.lookup(config.getServiceRegistry());
        BlockingQueue<ChangeStream.Received> received = new LinkedBlockingQueue<>(); // (streams do not send more than a few ahead)
        try {
            while (context.isRunning()) {
                for (Slice s : slices) {
                    if (s.stream == null && System.nanoTime() - s.retryAt >= 0) {
                        open(s, received);
                    }
                }
                ChangeStream.Received next = received.poll(POLL.toMillis(), TimeUnit.MILLISECONDS);
                if (next != null) {
                    handle(next);
                }
                closeSilent();
                monitor.pulse(partition, offset);
            }
        }
        catch (InterruptedException e) {
            throw e;
        }
        catch (Exception e) {
            errorHandler.setProducerThrowable(e);
        }
        finally {
            slices.stream().filter(s -> s.stream != null).forEach(s -> s.stream.close());
        }
    }

    private void open(Slice s, BlockingQueue<ChangeStream.Received> received) {
        HostAndPort host = hosts.get(Math.floorMod(nextHost++, hosts.size()));
        LOGGER.info("Reading the changes of slice {}/{} from {}", s.partition.slice() + 1, s.partition.slices(), host);
        s.stream = new ChangeStream(channels.to(host), config, ChangeStream.request(config, s.partition.tokens(), s.offset.position()), received);
    }

    private void handle(ChangeStream.Received received) throws InterruptedException {
        Slice s = slices.stream().filter(o -> o.stream == received.stream()).findFirst().orElse(null);
        if (s == null) {
            return; // (of a stream that was closed)
        }
        if (received.error() != null) {
            if (ChangeStream.isRefusal(received.error())) {
                throw refused(received.error());
            }
            close(s, ChangeStream.describe(received.error()));
            return;
        }
        handle(s, received.response());
        s.failures = 0;
        s.stream.handled();
    }

    /** Closes the streams that nothing comes from any more, though Horus sends the position every few seconds. */
    private void closeSilent() {
        for (Slice s : slices) {
            if (s.stream != null && s.stream.isSilent(SILENCE)) {
                close(s, "nothing was received for " + SILENCE.toSeconds() + " s");
            }
        }
    }

    /** Closes a stream that broke, to go on with the next node. */
    private void close(Slice s, String reason) {
        long wait = waitAfter(++s.failures, hosts.size());
        LOGGER.warn("The change stream of slice {}/{} broke, going on with the next node in {} ms: {}",
                s.partition.slice() + 1, s.partition.slices(), wait, reason);
        s.stream.close();
        s.stream = null;
        s.retryAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(wait);
    }

    /** Twice as long each time every node was tried, and none sent anything. */
    private static long waitAfter(int failures, int hosts) {
        return Math.min(MAX_WAIT_MS, MIN_WAIT_MS << Math.min(10, (failures - 1) / hosts));
    }

    private static DebeziumException refused(StatusRuntimeException e) {
        String message = "Horus refuses the change stream: " + ChangeStream.describe(e);
        if (e.getStatus().getCode() == Status.Code.OUT_OF_RANGE) {
            message += ". Changes may have been missed: delete the connector's offsets, for it to begin with a copy of the tables again (snapshot.mode = initial)";
        }
        return new DebeziumException(message, e);
    }

    private void handle(Slice s, StreamResponse response) throws InterruptedException {
        HorusPartition partition = s.partition;
        HorusOffsetContext offset = s.offset;
        boolean first = offset.position() == null;
        Change last = lastAlone(response);
        for (TableChanges table : response.getTablesList()) {
            TableId id = new TableId(null, table.getKeyspace(), table.getTable());
            if (!config.tables().isIncluded(id)) {
                continue;
            }
            if (table.hasSchema()) {
                s.schemas.put(id, table.getSchema());
            }
            if (table.getChangesCount() > 0 || table.getEvent() == Event.TRUNCATED) {
                Schema definition = s.schemas.get(id);
                if (definition == null) {
                    throw new DebeziumException("Horus sent changes of table " + id + " without its definition");
                }
                schema.use(id, definition);
            }
            for (Change change : table.getChangesList()) {
                if (change == last) {
                    offset.position(response.getPosition());
                }
                offset.change(id, micros(change.getTimestamp()), table.getTransaction().isEmpty() ? null : table.getTransaction(),
                        change.getOperation() == Operation.COPY);
                dispatcher.dispatchDataChangeEvent(partition, id, new HorusChangeRecordEmitter(partition, offset, clock, config, schema, id, change));
                if (change.getOperation() == Operation.COPY) {
                    s.copied.merge(id, 1L, Long::sum);
                }
            }
            if (table.getEvent() != Event.NONE) {
                happened(partition, offset, id, table.getEvent(), micros(response.getCurrentTime()));
            }
            if (table.getEvent() == Event.DROPPED) {
                s.schemas.remove(id);
            }
        }
        // All of it was sent on: what follows has the new position.
        offset.position(response.getPosition());
        if (offset.getTransactionContext().isTransactionInProgress()) {
            dispatcher.dispatchTransactionCommittedEvent(partition, offset, micros(response.getCurrentTime()));
        }
        s.ahead = response.getCurrentTime() - ChronoUnit.MICROS.between(Instant.EPOCH, Instant.now());
        // The first position is kept at once: one that starts again without it would miss what changed until then
        // (snapshot.mode = no_data). (Debezium's own timer is one for all the slices.)
        if (!config.getHeartbeatInterval().isZero() && (first || System.nanoTime() - s.heartbeatAt >= config.getHeartbeatInterval().toNanos())) {
            dispatcher.alwaysDispatchHeartbeatEvent(partition, offset);
            s.heartbeatAt = System.nanoTime();
        }
    }

    /**
     * The last change of a response if its message can have the new position, as nothing of the response follows it; else
     * {@code null}. Those of deletes, which may be several messages, such as a tombstone, and of updates are left out.
     */
    private Change lastAlone(StreamResponse response) {
        if (config.shouldProvideTransactionMetadata()) {
            return null; // (the end of the transaction follows)
        }
        Change last = null;
        for (TableChanges table : response.getTablesList()) {
            if (!config.tables().isIncluded(new TableId(null, table.getKeyspace(), table.getTable()))) {
                continue;
            }
            if (table.getEvent() == Event.TRUNCATED) {
                return null;
            }
            if (table.getChangesCount() > 0) {
                last = table.getChanges(table.getChangesCount() - 1);
            }
        }
        return last != null && switch (last.getOperation()) {
            case COPY, INSERT, WRITE -> true;
            default -> false;
        } ? last : null;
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
