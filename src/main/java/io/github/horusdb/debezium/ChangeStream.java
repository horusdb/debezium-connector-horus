/*
 * Copyright 2026 horusdb
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.horusdb.debezium;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.net.HostAndPort;

import io.debezium.DebeziumException;
import io.github.horusdb.horus.changestream.v1.ChangeStreamGrpc;
import io.github.horusdb.horus.changestream.v1.Position;
import io.github.horusdb.horus.changestream.v1.Start;
import io.github.horusdb.horus.changestream.v1.StreamRequest;
import io.github.horusdb.horus.changestream.v1.StreamResponse;
import io.github.horusdb.horus.changestream.v1.TableRequest;
import io.github.horusdb.horus.changestream.v1.TokenRange;
import io.grpc.ChannelCredentials;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsChannelCredentials;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.MetadataUtils;

/** A change stream from one node, until it breaks. What it receives goes to a queue, which several may share. */
final class ChangeStream implements AutoCloseable {

    /** Makes the connection to a host. */
    interface Channels {
        ManagedChannelBuilder<?> to(HostAndPort host);
    }

    /** The next response of a stream, or the error that ended it. */
    record Received(ChangeStream stream, StreamResponse response, StatusRuntimeException error) {
    }

    private static final Metadata.Key<String> AUTHORIZATION = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    // How many responses wait here at most: the node sends more once they are handled.
    private static final int AHEAD = 2;

    private final ManagedChannel channel;
    private volatile ClientCallStreamObserver<StreamRequest> call;
    private final AtomicInteger waiting = new AtomicInteger(); // responses not handled yet
    private volatile long active = System.nanoTime(); // when one was last received, or handled

    ChangeStream(ManagedChannelBuilder<?> connection, HorusConnectorConfig config, StreamRequest request, BlockingQueue<Received> received) {
        this.channel = connection
                // A node that vanished without closing the connection is found out.
                .keepAliveTime(15, TimeUnit.SECONDS)
                .keepAliveTimeout(10, TimeUnit.SECONDS)
                // A response may hold one huge row, before and after.
                .maxInboundMessageSize(256 << 20)
                .build();
        ChangeStreamGrpc.ChangeStreamStub stub = ChangeStreamGrpc.newStub(channel);
        if (config.user() != null && !config.user().isEmpty()) {
            Metadata login = new Metadata();
            login.put(AUTHORIZATION, "Basic " + Base64.getEncoder().encodeToString((config.user() + ":" + config.password()).getBytes(StandardCharsets.UTF_8)));
            stub = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(login));
        }
        stub.stream(request, new ClientResponseObserver<StreamRequest, StreamResponse>() {
            @Override
            public void beforeStart(ClientCallStreamObserver<StreamRequest> requests) {
                requests.disableAutoRequestWithInitial(AHEAD);
                call = requests;
            }

            @Override
            public void onNext(StreamResponse response) {
                waiting.incrementAndGet();
                active = System.nanoTime();
                received.add(new Received(ChangeStream.this, response, null));
            }

            @Override
            public void onError(Throwable error) {
                received.add(new Received(ChangeStream.this, null, Status.fromThrowable(error).asRuntimeException()));
            }

            @Override
            public void onCompleted() {
                onError(Status.UNAVAILABLE.withDescription("the node ended the stream").asRuntimeException());
            }
        });
    }

    /** The connections the configuration describes. */
    static Channels channels(HorusConnectorConfig config) {
        ChannelCredentials credentials = credentials(config);
        return host -> Grpc.newChannelBuilderForAddress(host.getHost(), host.getPort(), credentials);
    }

    private static ChannelCredentials credentials(HorusConnectorConfig config) {
        if (!config.tlsEnabled()) {
            return InsecureChannelCredentials.create();
        }
        try {
            TlsChannelCredentials.Builder tls = TlsChannelCredentials.newBuilder();
            String ca = config.tlsCa();
            if (ca != null) {
                tls.trustManager(new File(ca));
            }
            String cert = config.tlsCert();
            if (cert != null) {
                tls.keyManager(new File(cert), new File(config.tlsKey()));
            }
            return tls.build();
        }
        catch (IOException e) {
            throw new DebeziumException("The TLS files cannot be read", e);
        }
    }

    /**
     * The request for the changes the configuration asks for.
     *
     * @param tokens those of the rows, {@code null} for all
     * @param position where to go on from, {@code null} to begin
     */
    static StreamRequest request(HorusConnectorConfig config, TokenRange tokens, Position position) {
        StreamRequest.Builder request = StreamRequest.newBuilder()
                .addTables(TableRequest.newBuilder().setMatch(config.match()))
                .setStart(config.getSnapshotMode() == HorusConnectorConfig.SnapshotMode.NO_DATA ? Start.START_LATEST : Start.START_COPY)
                .setTransactions(config.shouldProvideTransactionMetadata());
        if (tokens != null) {
            request.addRanges(tokens);
        }
        if (position != null) {
            request.setPosition(position);
        }
        return request.build();
    }

    /**
     * Whether a node would refuse the same request again: the position is too old, or the tables or the user are wrong.
     */
    static boolean isRefusal(StatusRuntimeException e) {
        return switch (e.getStatus().getCode()) {
            case INVALID_ARGUMENT, NOT_FOUND, FAILED_PRECONDITION, OUT_OF_RANGE, UNAUTHENTICATED, PERMISSION_DENIED -> true;
            default -> false;
        };
    }

    /** What went wrong. */
    static String describe(StatusRuntimeException e) {
        Status status = e.getStatus();
        return status.getCode() + (status.getDescription() == null ? "" : ": " + status.getDescription())
                + (status.getCause() == null ? "" : ": " + status.getCause().getMessage());
    }

    /** Has the node send another response, for one that was handled. */
    void handled() {
        active = System.nanoTime();
        waiting.decrementAndGet();
        call.request(1);
    }

    /** Whether the node has sent nothing for so long, though it could have. */
    boolean isSilent(Duration time) {
        return waiting.get() == 0 && System.nanoTime() - active > time.toNanos();
    }

    @Override
    public void close() {
        channel.shutdownNow();
    }
}
