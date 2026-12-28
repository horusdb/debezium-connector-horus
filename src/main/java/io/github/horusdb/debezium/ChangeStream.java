package io.github.horusdb.debezium;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import io.debezium.DebeziumException;
import io.github.horusdb.horus.changestream.v1.ChangeStreamGrpc;
import io.github.horusdb.horus.changestream.v1.Position;
import io.github.horusdb.horus.changestream.v1.Start;
import io.github.horusdb.horus.changestream.v1.StreamRequest;
import io.github.horusdb.horus.changestream.v1.StreamResponse;
import io.github.horusdb.horus.changestream.v1.TableRequest;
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

/** A change stream from one node, until it breaks. */
final class ChangeStream implements AutoCloseable {

    /** Makes the connection to a host. */
    interface Channels {
        ManagedChannelBuilder<?> to(String host);
    }

    private static final Metadata.Key<String> AUTHORIZATION = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    // How many responses wait here at most: the node sends more once they are handled.
    private static final int AHEAD = 2;

    private final ManagedChannel channel;
    private final BlockingQueue<Object> received = new LinkedBlockingQueue<>(); // responses, then the Throwable that ended them
    private volatile ClientCallStreamObserver<StreamRequest> call;

    ChangeStream(ManagedChannelBuilder<?> connection, HorusConnectorConfig config, StreamRequest request) {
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
                received.add(response);
            }

            @Override
            public void onError(Throwable error) {
                received.add(error);
            }

            @Override
            public void onCompleted() {
                received.add(Status.UNAVAILABLE.withDescription("the node ended the stream").asRuntimeException());
            }
        });
    }

    /** The connections the configuration describes. */
    static Channels channels(HorusConnectorConfig config) {
        ChannelCredentials credentials = credentials(config);
        return host -> Grpc.newChannelBuilderForAddress(host, config.port(), credentials);
    }

    private static ChannelCredentials credentials(HorusConnectorConfig config) {
        if (!config.tlsEnabled()) {
            return InsecureChannelCredentials.create();
        }
        try {
            TlsChannelCredentials.Builder tls = TlsChannelCredentials.newBuilder();
            String ca = config.getConfig().getString(HorusConnectorConfig.TLS_CA);
            if (ca != null) {
                tls.trustManager(new File(ca));
            }
            String cert = config.getConfig().getString(HorusConnectorConfig.TLS_CERT);
            if (cert != null) {
                tls.keyManager(new File(cert), new File(config.getConfig().getString(HorusConnectorConfig.TLS_KEY)));
            }
            return tls.build();
        }
        catch (IOException e) {
            throw new DebeziumException("The TLS files cannot be read", e);
        }
    }

    /** The request for the changes the configuration asks for, from a position, or from the beginning if it is {@code null}. */
    static StreamRequest request(HorusConnectorConfig config, Position position) {
        StreamRequest.Builder request = StreamRequest.newBuilder()
                .addTables(TableRequest.newBuilder().setMatch(config.match()))
                .setStart(config.getSnapshotMode() == HorusConnectorConfig.SnapshotMode.NO_DATA ? Start.START_LATEST : Start.START_COPY)
                .setTransactions(config.shouldProvideTransactionMetadata());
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

    /**
     * The next response, {@code null} if there is none for that long.
     *
     * @throws StatusRuntimeException if the stream broke
     */
    StreamResponse next(Duration wait) throws InterruptedException {
        Object next = received.poll(wait.toMillis(), TimeUnit.MILLISECONDS);
        if (next instanceof Throwable error) {
            received.add(next); // (it stays broken)
            throw Status.fromThrowable(error).asRuntimeException();
        }
        if (next != null) {
            call.request(1);
        }
        return (StreamResponse) next;
    }

    @Override
    public void close() {
        channel.shutdownNow();
    }
}
