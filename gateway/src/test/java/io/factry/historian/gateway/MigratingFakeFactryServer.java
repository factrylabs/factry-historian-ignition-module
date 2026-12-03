package io.factry.historian.gateway;

import com.google.protobuf.Empty;
import com.google.protobuf.Struct;
import io.factry.historian.proto.Collector;
import io.factry.historian.proto.HistorianInfo;
import io.factry.historian.proto.Measurement;
import io.factry.historian.proto.MeasurementRequest;
import io.factry.historian.proto.Measurements;
import io.factry.historian.proto.MigrationRequest;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A {@link FakeFactryServer} that also reports its version and answers MigrateSettings, and
 * GetCollector with the collector's own settings, the way Factry v8.2.3 and v8.3.1 do.
 */
final class MigratingFakeFactryServer extends FakeFactryServer {

    MigratingFakeFactryServer() throws Exception {
        super();
    }

    /** When set, GetInfo fails with this status. */
    volatile Status getInfoFailure = null;

    /** The version GetInfo reports. */
    volatile String version = "v8.3.1";

    @Override
    public void getInfo(Empty request, StreamObserver<HistorianInfo> observer) {
        if (getInfoFailure != null) {
            observer.onError(getInfoFailure.asRuntimeException());
            return;
        }
        observer.onNext(HistorianInfo.newBuilder().setVersion(version).setApiVersion("1.1.0").build());
        observer.onCompleted();
    }

    /** Every MigrateSettings call, in order. */
    final List<MigrationRequest> migrations = new CopyOnWriteArrayList<>();

    /** When set, MigrateSettings fails with this status, as a proxy that refuses it does. */
    volatile Status migrateFailure = null;

    @Override
    public void migrateSettings(MigrationRequest request, StreamObserver<Empty> observer) {
        migrations.add(request);
        if (migrateFailure != null) {
            observer.onError(migrateFailure.asRuntimeException());
            return;
        }
        // Factry replaces the collector's settings with field 1, unset or not, and each
        // measurement's whole settings Struct (checked live on v8.2.3 and v8.3.1).
        collectorSettings = request.getSettings();
        for (var change : request.getMeasurementSettingsList()) {
            Measurement before = measurement(change.getMeasurementUUID());
            if (before != null) {
                staleSettings.putIfAbsent(change.getMeasurementUUID(), before.getSettings());
            }
            replaceSettings(change.getMeasurementUUID(), change.getSettings());
        }
        observer.onNext(Empty.getDefaultInstance());
        observer.onCompleted();
    }

    /**
     * The settings GetMeasurements still serves after MigrateSettings changed them, per
     * measurement: Factry v8.3.1 keeps answering the old ones there (checked live), while
     * GetMeasurementsByFilter shows the new ones at once.
     */
    private final Map<String, Struct> staleSettings = new ConcurrentHashMap<>();

    /** Every GetMeasurements call, in order. */
    final List<MeasurementRequest> measurementRequests = new CopyOnWriteArrayList<>();

    /**
     * Every measurement of the collector asked for, as GetMeasurements answers without a since.
     * It ignores since: the tests that need it use FakeFactry.
     */
    @Override
    public void getMeasurements(MeasurementRequest request, StreamObserver<Measurements> observer) {
        measurementRequests.add(request);
        List<Measurement> found = measurements().stream()
                .filter(m -> m.getCollectorUUID().equals(request.getCollectorUUID()))
                .map(m -> staleSettings.containsKey(m.getUuid())
                        ? m.toBuilder().setSettings(staleSettings.get(m.getUuid())).build() : m)
                .toList();
        observer.onNext(Measurements.newBuilder().addAllMeasurements(found).build());
        observer.onCompleted();
    }

    /** The collector's own settings; MigrateSettings replaces them with its field 1, as Factry does. */
    volatile Struct collectorSettings = Struct.getDefaultInstance();

    @Override
    public void getCollector(Empty request, StreamObserver<Collector> observer) {
        observer.onNext(Collector.newBuilder().setUuid("collector").setSettings(collectorSettings).build());
        observer.onCompleted();
    }
}
