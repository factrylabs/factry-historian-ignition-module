package io.factry.historian.gateway;

import com.inductiveautomation.historian.common.model.HistorianProperties;
import com.inductiveautomation.historian.common.model.data.AggregatedPoint;
import com.inductiveautomation.historian.common.model.data.DataPointType;
import com.inductiveautomation.historian.common.model.options.AggregatedQueryKey;
import com.inductiveautomation.historian.gateway.api.query.processor.DefaultProcessingContext;
import com.inductiveautomation.historian.gateway.api.query.processor.ProcessingContext;
import com.inductiveautomation.historian.gateway.api.query.processor.QueriedPointProcessor;
import com.inductiveautomation.ignition.common.config.Property;
import com.inductiveautomation.ignition.common.model.values.QualityCode;
import com.inductiveautomation.ignition.common.sqltags.model.types.DataType;
import com.inductiveautomation.ignition.common.sqltags.model.types.DataTypeClass;

/**
 * Gives a Count of a tag that is not a number (String, DateTime) a number column. The framework
 * types a Count column after the tag (its CountAggregate returns the tag's own type class), then
 * coerces each value to that type, so a count of 600 came out as the text "600" or the Date
 * 1970-01-01 00:00:00.600. Everything else passes through to the real processor.
 */
final class CountAsNumber implements QueriedPointProcessor<AggregatedPoint<?, ?>, AggregatedQueryKey, DataPointType> {

    private final QueriedPointProcessor<AggregatedPoint<?, ?>, AggregatedQueryKey, DataPointType> delegate;

    CountAsNumber(QueriedPointProcessor<AggregatedPoint<?, ?>, AggregatedQueryKey, DataPointType> delegate) {
        this.delegate = delegate;
    }

    @Override
    @SuppressWarnings("unchecked")
    public boolean onInitialize(ProcessingContext<AggregatedQueryKey, DataPointType> context) {
        if (!(context instanceof DefaultProcessingContext<AggregatedQueryKey, DataPointType> given)) {
            return delegate.onInitialize(context);
        }
        DefaultProcessingContext.Builder<AggregatedQueryKey, DataPointType> builder = DefaultProcessingContext.builder();
        given.properties().forEach((key, props) -> {
            for (var pv : props) {
                builder.addPropertyValue(key, (Property<Object>) pv.getProperty(), pv.getValue());
            }
            // A Boolean tag has the Integer class, so its Count is already a number.
            boolean notNumeric = given.getContextValue(key, HistorianProperties.DATA_TYPE)
                    .filter(t -> t.getTypeClass() != DataTypeClass.Integer && t.getTypeClass() != DataTypeClass.Float)
                    .isPresent();
            if (notNumeric && "Count".equals(key.aggregationType().name())) {
                builder.addPropertyValue(key, HistorianProperties.DATA_TYPE, DataType.Float8);
            }
        });
        return delegate.onInitialize(builder.build());
    }

    @Override
    public boolean onPointAvailable(AggregatedQueryKey key, AggregatedPoint<?, ?> point) {
        return delegate.onPointAvailable(key, point);
    }

    @Override
    public void onKeyFailure(AggregatedQueryKey key, QualityCode quality) {
        delegate.onKeyFailure(key, quality);
    }

    @Override
    public void onError(QualityCode quality) {
        delegate.onError(quality);
    }

    @Override
    public void onError(Exception e) {
        delegate.onError(e);
    }

    @Override
    public void onComplete() {
        delegate.onComplete();
    }
}
