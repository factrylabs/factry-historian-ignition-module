package io.factry.historian.gateway;

import io.factry.historian.proto.Asset;
import io.factry.historian.proto.AssetProperties;
import io.factry.historian.proto.AssetProperty;
import io.factry.historian.proto.Assets;
import io.factry.historian.proto.Collectors;
import io.factry.historian.proto.GetAssetPropertiesRequest;
import io.factry.historian.proto.GetMeasurementsByFilterRequest;
import io.factry.historian.proto.Measurements;
import io.factry.historian.proto.TimeseriesDatabases;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/** A cache refresh whose asset property fetch fails must keep the previous assets and properties. */
class AssetRefreshTest {

    /** Answers the refresh with no measurements and the assets and properties set by the test. */
    private static class Factry extends FactryGrpcClient {
        Assets assets = Assets.getDefaultInstance();
        AssetProperties assetProperties = AssetProperties.getDefaultInstance();
        Status assetPropertiesFailure;

        Factry() {
            super("localhost", 1, "collector", "token", false, false, null);
        }

        @Override
        public Measurements getMeasurementsByFilter(GetMeasurementsByFilterRequest request) {
            return Measurements.getDefaultInstance();
        }

        @Override
        public Collectors getCollectors() {
            return Collectors.getDefaultInstance();
        }

        @Override
        public TimeseriesDatabases getTimeseriesDatabases() {
            return TimeseriesDatabases.getDefaultInstance();
        }

        @Override
        public Assets getAssets() {
            return assets;
        }

        @Override
        public AssetProperties getAssetProperties(GetAssetPropertiesRequest request) {
            if (assetPropertiesFailure != null) {
                throw assetPropertiesFailure.asRuntimeException();
            }
            return assetProperties;
        }
    }

    private final Factry factry = new Factry();

    @AfterEach
    void shutDown() {
        factry.shutdown();
    }

    @Test
    void aFailedPropertyFetchKeepsThePreviousAssetsAndProperties() {
        factry.assets = Assets.newBuilder()
                .addAssets(Asset.newBuilder().setUuid("a1").setName("Pump")).build();
        factry.assetProperties = AssetProperties.newBuilder()
                .addAssetProperties(AssetProperty.newBuilder().setUuid("p1").setAssetUUID("a1").setName("Speed"))
                .build();
        MeasurementCache cache = new MeasurementCache();
        cache.refresh(factry);
        assertEquals(1, cache.getPropertiesForAsset("a1").size());

        factry.assets = Assets.newBuilder()
                .addAssets(Asset.newBuilder().setUuid("a1").setName("Pump"))
                .addAssets(Asset.newBuilder().setUuid("a2").setName("Valve")).build();
        factry.assetPropertiesFailure = Status.DEADLINE_EXCEEDED;
        cache.refresh(factry);

        assertEquals(1, cache.getPropertiesForAsset("a1").size(), "properties kept after a failed fetch");
        assertNull(cache.getAssetUUID("Valve"), "assets and properties are swapped in together");
    }
}
