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
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import com.google.protobuf.Value;
import io.factry.historian.proto.QueryTimeseriesRequest;
import io.factry.historian.proto.QueryTimeseriesResponse;
import io.factry.historian.proto.Series;
import io.factry.historian.proto.SeriesPoint;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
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

    /** Every measurement, in no particular order. */
    List<Measurement> measurements() {
        return List.copyOf(measurements.values());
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

    record Pt(long ts, Value value, String status) {}

    private final Map<String, List<Pt>> points = new ConcurrentHashMap<>();
    /** Every QueryTimeseries call, in order. */
    final List<QueryTimeseriesRequest> queries = new CopyOnWriteArrayList<>();
    /** Answers larger than this fail like Factry's own send limit. */
    volatile int maxAnswerBytes = Integer.MAX_VALUE;
    /** Answers every page from the start, like a Factry that does not support offset. */
    volatile boolean ignoreOffset = false;
    /** QueryTimeseries calls past the first page (offset above 0) that include one of these fail. */
    final Set<String> failingPastFirstPage = ConcurrentHashMap.newKeySet();

    /** Adds an Active measurement of this collector without settings and returns its UUID. */
    String addMeasurement(String name, String datatype) {
        return addMeasurement(name, datatype, "collector", Struct.getDefaultInstance());
    }

    void addPoint(String uuid, long ts, Value value, String status) {
        points.computeIfAbsent(uuid, k -> new CopyOnWriteArrayList<>()).add(new Pt(ts, value, status));
    }

    void addPoint(String uuid, long ts, double value) {
        addPoint(uuid, ts, Value.newBuilder().setNumberValue(value).build(), "Good");
    }

    /**
     * Raw QueryTimeseries grouped by status, as Factry v8.2.3 answers it: the end is exclusive,
     * limit and offset apply to each series (measurement and status) on its own, series come back
     * in no fixed order, and empty series are left out.
     */
    @Override
    public void queryTimeseries(QueryTimeseriesRequest request,
                                StreamObserver<QueryTimeseriesResponse> observer) {
        queries.add(request);
        if (request.getOffset() > 0
                && request.getMeasurementUUIDsList().stream().anyMatch(failingPastFirstPage::contains)) {
            observer.onError(Status.INTERNAL.withDescription("query failed").asRuntimeException());
            return;
        }
        long start = request.hasStart()
                ? com.google.protobuf.util.Timestamps.toMillis(request.getStart()) : Long.MIN_VALUE;
        long end = request.hasEnd()
                ? com.google.protobuf.util.Timestamps.toMillis(request.getEnd()) : Long.MAX_VALUE;
        List<Series> series = new ArrayList<>();
        for (String uuid : request.getMeasurementUUIDsList()) {
            Map<String, List<Pt>> byStatus = new TreeMap<>();
            for (Pt p : points.getOrDefault(uuid, List.of())) {
                if (p.ts() >= start && p.ts() < end) {
                    byStatus.computeIfAbsent(p.status(), k -> new ArrayList<>()).add(p);
                }
            }
            for (Map.Entry<String, List<Pt>> e : byStatus.entrySet()) {
                List<Pt> pts = e.getValue();
                pts.sort(Comparator.comparingLong(Pt::ts));
                if (request.getDesc()) {
                    Collections.reverse(pts);
                }
                int from = (int) Math.min(pts.size(),
                        request.hasOffset() && !ignoreOffset ? request.getOffset() : 0);
                int to = request.hasLimit() ? (int) Math.min(pts.size(), from + request.getLimit()) : pts.size();
                if (from >= to) {
                    continue;
                }
                Series.Builder sb = Series.newBuilder()
                        .setMeasurementUUID(uuid)
                        .setMeasurement(measurements.get(uuid).getName())
                        .setTags(Struct.newBuilder().putFields("status",
                                Value.newBuilder().setStringValue(e.getKey()).build()));
                for (Pt p : pts.subList(from, to)) {
                    sb.addDataPoints(SeriesPoint.newBuilder().setTimestamp(p.ts()).setValue(p.value()));
                }
                series.add(sb.build());
            }
        }
        // Factry does not keep series in request order; don't let the module rely on it.
        Collections.reverse(series);
        QueryTimeseriesResponse answer = QueryTimeseriesResponse.newBuilder().addAllSeries(series).build();
        if (answer.getSerializedSize() > maxAnswerBytes) {
            observer.onError(Status.RESOURCE_EXHAUSTED
                    .withDescription("grpc: trying to send message larger than max").asRuntimeException());
            return;
        }
        observer.onNext(answer);
        observer.onCompleted();
    }

    @Override
    public void close() throws Exception {
        server.shutdownNow().awaitTermination();
    }
}
