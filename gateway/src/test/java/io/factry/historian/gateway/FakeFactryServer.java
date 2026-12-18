package io.factry.historian.gateway;

import com.google.protobuf.Struct;
import com.google.protobuf.util.Timestamps;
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
class FakeFactryServer extends HistorianGrpc.HistorianImplBase implements AutoCloseable {

    private final Map<String, Measurement> measurements = new ConcurrentHashMap<>();
    private final Server server;

    FakeFactryServer() throws Exception {
        // Loopback only: forPort(0) binds the wildcard address, and macOS can hand out a port that
        // another process already holds on 127.0.0.1, so the client would talk to that process.
        server = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                .addService(this).build().start();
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

    /** Sets a measurement's status, as a change in Factry does. */
    void change(String uuid, String status) {
        measurements.compute(uuid, (k, m) -> m.toBuilder().setStatus(status).build());
    }

    /** Changes a measurement's settings as an operator in Factry would. */
    void editSettings(String uuid, Struct settings) {
        measurements.compute(uuid, (k, m) -> m.toBuilder().setSettings(settings)
                .setUpdatedAt(Timestamps.fromMillis(System.currentTimeMillis())).build());
    }

    /** Replaces a measurement's settings as MigrateSettings does, if Factry has it. */
    void replaceSettings(String uuid, Struct settings) {
        measurements.computeIfPresent(uuid, (k, m) -> m.toBuilder().setSettings(settings).build());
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
