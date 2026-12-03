package io.factry.historian.gateway;

import com.inductiveautomation.historian.common.model.HistorianProperties;
import com.inductiveautomation.historian.common.model.data.AggregatedPoint;
import com.inductiveautomation.historian.common.model.data.AtomicPoint;
import com.inductiveautomation.historian.common.model.data.DataPoint;
import com.inductiveautomation.historian.common.model.data.DataPointType;
import com.inductiveautomation.historian.common.model.options.AggregatedQueryKey;
import com.inductiveautomation.historian.common.model.options.DataPointQueryKey;
import com.inductiveautomation.historian.common.model.options.RawQueryKey;
import com.inductiveautomation.historian.gateway.api.query.processor.AggregatedPointProcessor;
import com.inductiveautomation.historian.gateway.api.query.processor.DefaultProcessingContext;
import com.inductiveautomation.historian.gateway.api.query.processor.ProcessingContext;
import com.inductiveautomation.historian.gateway.api.query.processor.QueriedPointProcessor;
import com.inductiveautomation.historian.gateway.api.query.processor.RawPointProcessor;
import com.inductiveautomation.ignition.common.config.Property;
import com.inductiveautomation.ignition.common.model.values.QualityCode;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Stands in for Ignition's processor while the engine reads Factry, and initializes it once the
 * read is done, with each pen that failed given its quality in the context. Ignition turns such a
 * key into a column that reads null with that quality on every row (ErroredResultNode), the way
 * mapKeysToNodes marks an unknown tag Bad_NotFound. Once the columns exist there is no clean way
 * left: onKeyFailure shows as Bad_NotFound whatever the quality, and a point with no value shows
 * as 0.0 in a number column, which a script or chart that ignores quality takes for real data.
 *
 * <p>Until then it keeps the context mapKeysToNodes builds, takes each key failure into that
 * context, and holds the points, which go to Ignition's processor after it is initialized; the
 * points of a key that failed are dropped. {@link #onComplete} initializes it. Initializing late
 * is safe: HistorianPointQueryExecutor.startReading runs the whole query before it waits for the
 * columns, in the same thread.
 */
abstract class HeldInit<P extends DataPoint<?>, K extends DataPointQueryKey>
        implements QueriedPointProcessor<P, K, DataPointType> {

    private final QueriedPointProcessor<P, K, DataPointType> processor;
    private ProcessingContext<K, DataPointType> context;
    private final Map<K, QualityCode> failures = new LinkedHashMap<>();
    private final List<Map.Entry<K, P>> held = new ArrayList<>();
    private boolean initialized;

    HeldInit(QueriedPointProcessor<P, K, DataPointType> processor) {
        this.processor = processor;
    }

    static final class Raw extends HeldInit<AtomicPoint<?>, RawQueryKey> implements RawPointProcessor {
        Raw(RawPointProcessor processor) {
            super(processor);
        }
    }

    static final class Aggregated extends HeldInit<AggregatedPoint<?, ?>, AggregatedQueryKey>
            implements AggregatedPointProcessor {
        Aggregated(AggregatedPointProcessor processor) {
            super(processor);
        }
    }

    @Override
    public boolean onInitialize(ProcessingContext<K, DataPointType> context) {
        this.context = context;
        return true;
    }

    /** Before initialization, the key's column gets this quality; after it, passed on. */
    @Override
    public void onKeyFailure(K key, QualityCode quality) {
        if (initialized) {
            processor.onKeyFailure(key, quality);
        } else {
            failures.put(key, quality);
        }
    }

    @Override
    public boolean onPointAvailable(K key, P point) {
        if (initialized) {
            return processor.onPointAvailable(key, point);
        }
        held.add(Map.entry(key, point));
        return true;
    }

    /** Initializes Ignition's processor, then hands it the points held for keys that did not fail. */
    @SuppressWarnings("unchecked")
    void initialize() {
        if (initialized) {
            return;
        }
        initialized = true;
        if (context == null || context instanceof DefaultProcessingContext) {
            // Rebuilt as a DefaultProcessingContext, the type mapKeysToNodes hands over, so code
            // that reads its properties keeps working. No context means no key resolved at all.
            DefaultProcessingContext.Builder<K, DataPointType> builder = DefaultProcessingContext.builder();
            if (context instanceof DefaultProcessingContext<K, DataPointType> given) {
                given.properties().forEach((key, props) -> {
                    for (var pv : props) {
                        builder.addPropertyValue(key, (Property<Object>) pv.getProperty(), pv.getValue());
                    }
                });
            }
            failures.forEach((key, quality) -> builder.addPropertyValue(key, HistorianProperties.QUALITY_CODE, quality));
            processor.onInitialize(builder.build());
        } else {
            // Not a DefaultProcessingContext: answer from it, with the failures on top.
            ProcessingContext<K, DataPointType> resolved = context;
            processor.onInitialize(new ProcessingContext<>() {
                @Override
                public <V> Optional<V> getContextValue(K key, Property<V> property) {
                    QualityCode failure = failures.get(key);
                    if (failure != null && HistorianProperties.QUALITY_CODE.equals(property)) {
                        return Optional.of((V) failure);
                    }
                    return resolved.getContextValue(key, property);
                }
            });
        }
        for (Map.Entry<K, P> point : held) {
            if (!failures.containsKey(point.getKey())) {
                processor.onPointAvailable(point.getKey(), point.getValue());
            }
        }
        held.clear();
    }

    @Override
    public void onComplete() {
        initialize();
        processor.onComplete();
    }

    /**
     * mapKeysToNodes reports "no nodes found" here when every key is unknown. The engine then
     * gives every key Bad_NotFound instead, which ends the read at once; passed on, the error
     * builds no columns and Ignition waits 5 s for them.
     */
    @Override
    public void onError(QualityCode quality) {
        if (initialized) {
            processor.onError(quality);
        }
    }

    @Override
    public void onError(Exception e) {
        processor.onError(e);
    }
}
