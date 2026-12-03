package io.factry.historian.gateway;

import com.google.protobuf.Struct;
import io.factry.historian.proto.Assets;
import io.factry.historian.proto.Collectors;
import io.factry.historian.proto.GetAssetsRequest;
import io.factry.historian.proto.GetCollectorsRequest;
import io.factry.historian.proto.GetMeasurementsByFilterRequest;
import io.factry.historian.proto.HistorianGrpc;
import io.factry.historian.proto.Measurement;
import io.factry.historian.proto.Measurements;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * An in-process stand-in for Factry Historian's gRPC service, enough for the measurement cache:
 * it lists measurements (paged, filtered by collector and keyword). The module talks to it
 * through a real {@link FactryGrpcClient}.
 */
final class FakeFactryServer extends HistorianGrpc.HistorianImplBase implements AutoCloseable {

    private final Map<String, Measurement> measurements = new ConcurrentHashMap<>();
    /** The authorization header of every call, in order. */
    final List<String> authorizations = new CopyOnWriteArrayList<>();
    /** When set, calls with another token fail UNAUTHENTICATED, as Factry answers a revoked token. */
    volatile String acceptedToken = null;

    private final Server server;

    FakeFactryServer() throws Exception {
        this(null);
    }

    /**
     * @param certificate null for plain text, else the name of a server certificate in
     *                    {@link TestTls}
     */
    FakeFactryServer(String certificate) throws Exception {
        // Loopback only: forPort(0) binds the wildcard address, and macOS can hand out a port that
        // another process already holds on 127.0.0.1, so the client would talk to that process.
        NettyServerBuilder builder = NettyServerBuilder
                .forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                .addService(io.grpc.ServerInterceptors.intercept(this, recordAuthorization()));
        if (certificate != null) {
            builder.sslContext(TestTls.server(certificate));
        }
        server = builder.build().start();
    }

    private io.grpc.ServerInterceptor recordAuthorization() {
        io.grpc.Metadata.Key<String> key =
                io.grpc.Metadata.Key.of("authorization", io.grpc.Metadata.ASCII_STRING_MARSHALLER);
        return new io.grpc.ServerInterceptor() {
            @Override
            public <Q, A> io.grpc.ServerCall.Listener<Q> interceptCall(io.grpc.ServerCall<Q, A> call,
                    io.grpc.Metadata headers, io.grpc.ServerCallHandler<Q, A> next) {
                String authorization = String.valueOf(headers.get(key));
                authorizations.add(authorization);
                String accepted = acceptedToken;
                if (accepted != null && !authorization.equals("Bearer " + accepted)) {
                    call.close(io.grpc.Status.UNAUTHENTICATED.withDescription("invalid auth token"),
                            new io.grpc.Metadata());
                    return new io.grpc.ServerCall.Listener<>() {};
                }
                return next.startCall(call, headers);
            }
        };
    }

    int port() {
        return server.getPort();
    }

    FactryGrpcClient client() {
        return new FactryGrpcClient(InetAddress.getLoopbackAddress().getHostAddress(), server.getPort(),
                "collector", "token", false, false, null);
    }

    /** Adds an Active measurement of {@code collector} with these settings and returns its UUID. */
    String addMeasurement(String name, String datatype, String collector, Struct settings) {
        String uuid = "uuid-" + (measurements.size() + 1);
        measurements.put(uuid, Measurement.newBuilder().setUuid(uuid).setName(name).setStatus("active")
                .setDatatype(datatype).setCollectorUUID(collector).setSettings(settings).build());
        return uuid;
    }

    Measurement measurement(String uuid) {
        return measurements.get(uuid);
    }

    /** Every GetMeasurementsByFilter call, in order. */
    final List<GetMeasurementsByFilterRequest> filterRequests = new CopyOnWriteArrayList<>();

    @Override
    public void getMeasurementsByFilter(GetMeasurementsByFilterRequest request,
                                        StreamObserver<Measurements> observer) {
        filterRequests.add(request);
        // As Factry 8.3.1 matches it (checked live): a full UUID exactly, else a name ignoring case.
        String keyword = request.hasKeyword() ? request.getKeyword().toLowerCase(Locale.ROOT) : null;
        List<Measurement> all = new ArrayList<>(measurements.values().stream()
                // In the order they were added.
                .sorted(Comparator.comparingInt(m -> Integer.parseInt(m.getUuid().substring("uuid-".length()))))
                .filter(m -> keyword == null || m.getUuid().equalsIgnoreCase(keyword)
                        || m.getName().toLowerCase(Locale.ROOT).contains(keyword))
                .filter(m -> request.getCollectorUUIDsCount() == 0
                        || request.getCollectorUUIDsList().contains(m.getCollectorUUID()))
                .toList());
        int from = (int) Math.min(all.size(), request.getPagination().getOffset());
        int to = (int) Math.min(all.size(), from + request.getPagination().getLimit());
        observer.onNext(Measurements.newBuilder().addAllMeasurements(all.subList(from, to))
                .setTotal(all.size()).build());
        observer.onCompleted();
    }

    /** The connection check: answers with no measurements. */
    @Override
    public void getMeasurements(io.factry.historian.proto.MeasurementRequest request,
                                StreamObserver<Measurements> observer) {
        observer.onNext(Measurements.getDefaultInstance());
        observer.onCompleted();
    }

    /** The connection check, once it asks for the collector instead. */
    @Override
    public void getCollector(com.google.protobuf.Empty request,
                             StreamObserver<io.factry.historian.proto.Collector> observer) {
        observer.onNext(io.factry.historian.proto.Collector.newBuilder().setUuid("collector").build());
        observer.onCompleted();
    }

    /** RegisterCollector calls, then the "status" of every UpdateCollectorState, in order. */
    final List<String> registrations = new CopyOnWriteArrayList<>();

    @Override
    public void registerCollector(io.factry.historian.proto.RegisterCollectorSchema request,
                                  StreamObserver<io.factry.historian.proto.Collector> observer) {
        registrations.add("register");
        observer.onNext(io.factry.historian.proto.Collector.newBuilder().setUuid("collector").build());
        observer.onCompleted();
    }

    @Override
    public void updateCollectorState(Struct request, StreamObserver<com.google.protobuf.Empty> observer) {
        registrations.add(request.getFieldsOrDefault("status", com.google.protobuf.Value.getDefaultInstance())
                .getStringValue());
        observer.onNext(com.google.protobuf.Empty.getDefaultInstance());
        observer.onCompleted();
    }

    @Override
    public void getCollectors(GetCollectorsRequest request, StreamObserver<Collectors> observer) {
        observer.onNext(Collectors.getDefaultInstance());
        observer.onCompleted();
    }

    @Override
    public void getAssets(GetAssetsRequest request, StreamObserver<Assets> observer) {
        observer.onNext(Assets.getDefaultInstance());
        observer.onCompleted();
    }

    @Override
    public void close() throws Exception {
        server.shutdownNow().awaitTermination();
    }
}
