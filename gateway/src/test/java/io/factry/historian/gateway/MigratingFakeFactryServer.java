package io.factry.historian.gateway;

import com.google.protobuf.Empty;
import com.google.protobuf.Struct;
import io.factry.historian.proto.Collector;
import io.factry.historian.proto.HistorianInfo;
import io.factry.historian.proto.MigrationRequest;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.util.List;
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
            replaceSettings(change.getMeasurementUUID(), change.getSettings());
        }
        observer.onNext(Empty.getDefaultInstance());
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
