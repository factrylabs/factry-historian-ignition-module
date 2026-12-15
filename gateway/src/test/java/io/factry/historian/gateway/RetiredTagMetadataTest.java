package io.factry.historian.gateway;

import com.inductiveautomation.historian.common.model.data.SourceChangePoint;
import com.inductiveautomation.ignition.common.QualifiedPath;
import com.inductiveautomation.ignition.common.sqltags.history.InterpolationMode;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The cache keeps each tag's metadata after its measurement is created, so it must drop the
 * metadata of tags Ignition retires or renames, or it grows with every one of them.
 */
class RetiredTagMetadataTest {

    private final MeasurementCache cache = new MeasurementCache();
    private final FactryStorageEngine storage = MeasurementSettingsTest.storage(null, cache);

    private static QualifiedPath tag(String name) {
        return QualifiedPath.parseSafe("sys:gw:/prov:default:/tag:" + name);
    }

    @Test
    void aRetiredTagsMetadataIsForgotten() {
        storage.doStoreMetadata(List.of(MeasurementSettingsTest.metadata("Line/Old", InterpolationMode.Discrete)));
        assertNotNull(cache.tagMetadata("default/Line/Old"));

        storage.applySourceChanges(List.of(SourceChangePoint.retirement(tag("Line/Old"))));

        assertNull(cache.tagMetadata("default/Line/Old"));
    }

    @Test
    void aRenamedTagsOldPathIsForgottenAndOtherTagsAreKept() {
        storage.doStoreMetadata(List.of(
                MeasurementSettingsTest.metadata("Line/Old", InterpolationMode.Discrete),
                MeasurementSettingsTest.metadata("Line/Other", InterpolationMode.Discrete)));

        storage.applySourceChanges(List.of(SourceChangePoint.update(tag("Line/Old"), tag("Line/New"))));

        assertNull(cache.tagMetadata("default/Line/Old"));
        assertNotNull(cache.tagMetadata("default/Line/Other"));
    }
}
