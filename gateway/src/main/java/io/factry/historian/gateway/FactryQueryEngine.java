package io.factry.historian.gateway;

import com.inductiveautomation.historian.common.model.TimeRange;
import com.inductiveautomation.historian.common.model.HistorianProperties;
import com.inductiveautomation.historian.common.model.AggregationType;
import com.inductiveautomation.historian.common.model.LegacyAggregateAdapter;
import com.inductiveautomation.historian.common.model.TimeWindow;
import com.inductiveautomation.historian.common.model.data.AggregatedDataPoint;
import com.inductiveautomation.historian.common.model.data.AtomicPoint;
import com.inductiveautomation.historian.common.model.data.DataPointFactory;
import com.inductiveautomation.historian.common.model.data.DataPointType;
import com.inductiveautomation.historian.common.model.data.MetadataPoint;
import com.inductiveautomation.historian.common.model.options.AggregatedQueryKey;
import com.inductiveautomation.historian.common.model.options.AggregatedQueryOptions;
import com.inductiveautomation.historian.common.model.options.MetadataQueryKey;
import com.inductiveautomation.historian.common.model.options.MetadataQueryOptions;
import com.inductiveautomation.historian.common.model.options.RawQueryKey;
import com.inductiveautomation.historian.common.model.options.RawQueryOptions;
import com.inductiveautomation.historian.gateway.api.query.AbstractQueryEngine;
import com.inductiveautomation.historian.gateway.api.query.HistoricalNode;
import com.inductiveautomation.historian.gateway.api.query.browsing.BrowsePublisher;
import com.inductiveautomation.historian.gateway.api.query.processor.AggregatedPointProcessor;
import com.inductiveautomation.historian.gateway.api.query.processor.DefaultProcessingContext;
import com.inductiveautomation.historian.gateway.api.query.processor.MetadataPointProcessor;
import com.inductiveautomation.historian.gateway.api.query.processor.ProcessingContext;
import com.inductiveautomation.historian.gateway.api.query.processor.RawPointProcessor;
import com.inductiveautomation.ignition.common.FillMode;
import com.inductiveautomation.ignition.common.QualifiedPath;
import com.inductiveautomation.ignition.common.StringPath;
import com.inductiveautomation.ignition.common.browsing.BrowseFilter;
import com.inductiveautomation.ignition.common.config.BasicProperty;
import com.inductiveautomation.ignition.common.config.BasicPropertySet;
import com.inductiveautomation.ignition.common.config.PropertySet;
import com.inductiveautomation.ignition.common.model.values.QualityCode;
import com.inductiveautomation.ignition.common.sqltags.history.AggregationMode;
import com.inductiveautomation.ignition.common.sqltags.model.types.DataType;
import com.inductiveautomation.ignition.common.tags.config.properties.TagHistoryProps;
import com.inductiveautomation.ignition.common.util.LoggerEx;
import com.inductiveautomation.ignition.gateway.model.GatewayContext;

import io.factry.historian.proto.Aggregation;
import io.factry.historian.proto.Asset;
import io.factry.historian.proto.AssetProperty;
import io.factry.historian.proto.Measurement;
import io.factry.historian.proto.QueryTimeseriesRequest;
import io.factry.historian.proto.QueryTimeseriesResponse;
import io.factry.historian.proto.Series;
import io.factry.historian.proto.SeriesPoint;

import com.google.protobuf.util.Timestamps;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.LongSupplier;

public class FactryQueryEngine extends AbstractQueryEngine {

    private static final List<AggregationType> SUPPORTED_AGGREGATES = List.of(
            LegacyAggregateAdapter.of(AggregationMode.Average),
            LegacyAggregateAdapter.of(AggregationMode.SimpleAverage),
            LegacyAggregateAdapter.of(AggregationMode.MinMax),
            LegacyAggregateAdapter.of(AggregationMode.Minimum),
            LegacyAggregateAdapter.of(AggregationMode.Maximum),
            LegacyAggregateAdapter.of(AggregationMode.Sum),
            LegacyAggregateAdapter.of(AggregationMode.Count),
            LegacyAggregateAdapter.of(AggregationMode.LastValue),
            LegacyAggregateAdapter.of(AggregationMode.Range),
            LegacyAggregateAdapter.of(AggregationMode.Variance),
            LegacyAggregateAdapter.of(AggregationMode.StdDev)
    );

    private volatile FactryHistorianSettings settings;
    private final FactryGrpcClient grpcClient;
    private final MeasurementCache measurementCache;
    private final HistorianMetrics metrics;
    /** The current time; tests replace it. */
    LongSupplier now = System::currentTimeMillis;

    /**
     * Most raw points one query reads over all pens; a range that holds more fails the read. Paging
     * lifts the gRPC message limit, so without this a long range over many pens could fill the heap.
     */
    long maxRawPoints = ModuleProperties.getRawQueryMaxPoints();

    /**
     * Points per series per raw-query page. About 20 bytes per numeric point on the wire, so a page
     * of 10 pens stays near 4 MB, well under the 64 MiB message limit.
     */
    static final int RAW_QUERY_PAGE_SIZE = 10_000;

    public FactryQueryEngine(
        GatewayContext context,
        String historianName,
        FactryHistorianSettings settings,
        FactryGrpcClient grpcClient,
        MeasurementCache measurementCache,
        HistorianMetrics metrics
    ) {
        super(context, historianName, LoggerEx.newBuilder().build(FactryQueryEngine.class));
        this.settings = settings;
        this.grpcClient = grpcClient;
        this.measurementCache = measurementCache;
        this.metrics = metrics;
        logger.debug("Factry Query Engine initialized");
    }

    @Override
    protected void doBrowse(QualifiedPath root, BrowseFilter filter, BrowsePublisher publisher) {
        try {
            // From the cache only: the scheduled refresh keeps it current. Reloading every
            // measurement on each browse step cost a full download per click.

            // Extract browse prefix from root (AdaptedQualifiedPath)
            String prefix = extractBrowsePrefix(root);

            logger.debug("Browse: prefix='" + prefix + "'");

            String category = TagPathUtil.extractCategory(prefix);

            if (prefix.isEmpty()) {
                // Root level: show two category folders
                publisher.newNode("folder", TagPathUtil.CATEGORY_MEASUREMENTS).hasChildren(true).add();
                publisher.newNode("folder", TagPathUtil.CATEGORY_ASSETS).hasChildren(true).add();
                logger.debug("Browse: published 2 category folders at root");
                return;
            }

            if (TagPathUtil.CATEGORY_MEASUREMENTS.equals(category)) {
                String measPrefix = TagPathUtil.stripCategory(prefix);
                if (!measPrefix.isEmpty() && !measPrefix.endsWith("/")) {
                    measPrefix += "/";
                }
                // Tree vs flat is governed uniformly by the configured delimiter
                // (applied per-measurement in collectMeasurementDisplayToStoredMap),
                // not by which collector the measurement belongs to.
                browsePaths(collectMeasurementDisplayToStoredMap(), measPrefix, publisher);
            } else if (TagPathUtil.CATEGORY_ASSETS.equals(category)) {
                String assetPrefix = TagPathUtil.stripCategory(prefix);
                browseAssets(assetPrefix, publisher);
            } else {
                // Legacy fallback: browse measurements without category prefix
                browsePaths(collectMeasurementDisplayToStoredMap(), prefix, publisher);
            }

        } catch (Exception e) {
            logger.error("Error browsing historian at path '" + root + "'", e);
        }
    }

    private Map<String, String> collectMeasurementDisplayToStoredMap() {
        String delimiter = settings.getDelimiter();
        // Maps a full display path -> the leaf's browse name (the resolution key
        // used as the tag node id). The browse name is the stored measurement name
        // transformed by the configured delimiter; toStoredTagPath reverses it.
        Map<String, String> displayToBrowse = new HashMap<>();
        List<String[]> qualified = new ArrayList<>();
        for (Measurement m : measurementCache.getAllMeasurements()) {
            // The node id is the measurement's read key, so it reads this measurement and no
            // other Site's with the same name. Not listed while the cache does not know its Site.
            String readKey = measurementCache.getReadKey(m.getUuid());
            if (readKey == null) {
                continue;
            }
            // Prefix the display path with the collector name so measurements
            // are grouped under their collector in the browse tree.
            String collectorName = measurementCache.getCollectorName(m.getUuid());
            String browseName = TagPathUtil.toBrowseName(m.getName(), delimiter);
            String displayPath = collectorName != null
                    ? collectorName + "/" + browseName
                    : browseName;
            String database = TagPathUtil.database(readKey);
            if (database != null && !readKey.equals(m.getName())) {
                qualified.add(new String[] {displayPath, TagPathUtil.toBrowseId(readKey, delimiter), database});
            } else {
                displayToBrowse.put(displayPath, TagPathUtil.toBrowseId(readKey, delimiter));
            }
        }
        // A collector with the same name in two databases: every qualified one whose leaf is
        // taken gets its database after its leaf name.
        qualified.sort(java.util.Comparator.comparing((String[] q) -> q[1]));
        for (String[] q : qualified) {
            displayToBrowse.put(displayToBrowse.containsKey(q[0]) ? q[0] + " [" + q[2] + "]" : q[0], q[1]);
        }
        return displayToBrowse;
    }

    private void browsePaths(Map<String, String> displayToStored, String prefix, BrowsePublisher publisher) {
        Set<String> folders = new LinkedHashSet<>();
        // Map from leaf display name to full display path (for stored path lookup)
        Map<String, String> leafDisplayNameToFullPath = new HashMap<>();

        for (String path : displayToStored.keySet()) {
            if (!path.startsWith(prefix)) {
                continue;
            }
            String remaining = path.substring(prefix.length());
            int slashPos = remaining.indexOf('/');
            if (slashPos >= 0) {
                folders.add(remaining.substring(0, slashPos));
            } else if (!remaining.isEmpty()) {
                leafDisplayNameToFullPath.put(remaining, path);
            }
        }

        for (String folder : folders) {
            publisher.newNode("folder", folder).hasChildren(true).add();
        }
        for (Map.Entry<String, String> leaf : leafDisplayNameToFullPath.entrySet()) {
            String displayName = leaf.getKey();
            String storedPath = displayToStored.get(leaf.getValue());
            // Use stored path as tag identifier so queries can resolve it back;
            // displayPath controls what appears in the UI.
            publisher.newNode("tag", storedPath != null ? storedPath : displayName)
                    .displayPath(StringPath.of(displayName))
                    .hasChildren(false)
                    .add();
        }

        logger.debug("Browse: published " + folders.size() + " folders, " + leafDisplayNameToFullPath.size() + " tags");
    }

    /**
     * Browse the asset tree. Uses assetPath for hierarchy and shows asset properties
     * as leaf tags under each asset.
     *
     * @param prefix path segments already navigated (e.g. "" for root, "alma/" for inside asset alma)
     */
    private void browseAssets(String prefix, BrowsePublisher publisher) {
        Map<String, List<Asset>> childrenByParent = buildChildrenByParent(measurementCache.getAllAssets());
        Map<String, Asset> pathToAsset = new HashMap<>();
        computeAssetPaths(childrenByParent, "", "", pathToAsset);

        // Determine which assets are direct children at the current prefix level
        List<Asset> children;
        if (prefix.isEmpty()) {
            // Root level: show assets with no parent
            children = childrenByParent.getOrDefault("", Collections.emptyList());
        } else {
            // Find the asset matching this prefix, then show its children
            String assetPath = prefix.endsWith("/") ? prefix.substring(0, prefix.length() - 1) : prefix;
            Asset parentAsset = pathToAsset.get(assetPath);
            if (parentAsset != null) {
                children = childrenByParent.getOrDefault(parentAsset.getUuid(), Collections.emptyList());

                // Show properties of the current asset as leaf tags
                List<AssetProperty> props = measurementCache.getPropertiesForAsset(parentAsset.getUuid());
                for (AssetProperty prop : props) {
                    Measurement m = measurementCache.getMeasurementByUUID(prop.getMeasurementUUID());
                    String readKey = m != null ? measurementCache.getReadKey(m.getUuid()) : null;
                    String storedPath = readKey != null ? readKey : m != null ? m.getName() : prop.getMeasurementUUID();
                    publisher.newNode("tag", storedPath)
                            .displayPath(StringPath.of(prop.getName()))
                            .hasChildren(false)
                            .add();
                }
                logger.debug("Browse assets: published " + props.size() + " properties for asset '" + assetPath + "'");
            } else {
                children = Collections.emptyList();
            }
        }

        // Publish child assets as folders
        for (Asset child : children) {
            List<AssetProperty> props = measurementCache.getPropertiesForAsset(child.getUuid());
            List<Asset> grandChildren = childrenByParent.getOrDefault(child.getUuid(), Collections.emptyList());
            boolean hasChildren = !props.isEmpty() || !grandChildren.isEmpty();
            publisher.newNode("folder", child.getName()).hasChildren(hasChildren).add();
        }

        logger.debug("Browse assets: prefix='" + prefix + "', " + children.size() + " child assets");
    }

    /**
     * Recursively compute full paths for all assets using the parent-child hierarchy.
     */
    static void computeAssetPaths(
            Map<String, List<Asset>> childrenByParent,
            String parentUUID,
            String parentPath,
            Map<String, Asset> pathToAsset) {
        List<Asset> children = childrenByParent.getOrDefault(parentUUID, Collections.emptyList());
        for (Asset child : children) {
            String fullPath = parentPath.isEmpty() ? child.getName() : parentPath + "/" + child.getName();
            pathToAsset.put(fullPath, child);
            computeAssetPaths(childrenByParent, child.getUuid(), fullPath, pathToAsset);
        }
    }

    /**
     * Build a map from parentUUID → list of child assets.
     */
    static Map<String, List<Asset>> buildChildrenByParent(Collection<Asset> assets) {
        Map<String, List<Asset>> childrenByParent = new HashMap<>();
        for (Asset a : assets) {
            childrenByParent.computeIfAbsent(a.getParentUUID(), k -> new ArrayList<>()).add(a);
        }
        return childrenByParent;
    }

    /**
     * Extract the browse prefix from the root QualifiedPath.
     * Uses AdaptedQualifiedPath.getOriginalPath() via reflection to access
     * the full path including folder: components.
     */
    private String extractBrowsePrefix(QualifiedPath root) {
        if (root == null) {
            return "";
        }

        try {
            Object original = root.getClass().getMethod("getOriginalPath").invoke(root);
            if (original != null) {
                String fullPath = original.toString();
                if (fullPath != null && !fullPath.isEmpty()) {
                    return TagPathUtil.parseFolderPrefix(fullPath);
                }
            }
        } catch (Exception e) {
            logger.debug("getOriginalPath() not available: " + e.getMessage());
        }

        String rootStr = root.toString();
        if (rootStr != null && !rootStr.isEmpty()) {
            return TagPathUtil.parseFolderPrefix(rootStr);
        }

        return "";
    }

    @Override
    protected Optional<Integer> doQueryRaw(RawQueryOptions options, RawPointProcessor ignition) {
        logger.debug("Raw query request: " + options);
        long startMs = System.currentTimeMillis();
        // Ignition's processor is initialized once Factry has been read (see HeldInit).
        HeldInit.Raw processor = new HeldInit.Raw(ignition);

        try {
            // Map each query key to its historian node AND initialize the processor with
            // a context that carries every key's data type (String / Float / Boolean).
            // This is what tells the framework how to type each result column.
            //
            // The previous code built an EMPTY context, so the framework had no type
            // information and defaulted every column to numeric. A string value then
            // failed to coerce to a number, and because that coercion happens while the
            // framework commits the shared result set, it aborted the ENTIRE query —
            // taking any numeric tags in the same query down with it (0 rows for all).
            // mapKeysToNodes() populates the context from queryForHistoricalNodes() and
            // calls processor.onInitialize() for us.
            Map<RawQueryKey, ? extends HistoricalNode> keyToNode =
                    mapKeysToNodes(options, processor, RawQueryKey::source);

            // mapKeysToNodes only initializes the processor when it resolves at least one
            // node. If NOTHING resolved (every tag is unknown), the processor is not
            // initialized, so calling onKeyFailure/onComplete on it would throw
            // "Processor not initialized". Nothing to return in that case — report zero rows.
            if (keyToNode.isEmpty()) {
                logger.debug("Raw query resolved no measurements; returning 0 rows");
                return Optional.of(0);
            }

            // Map query keys to measurement UUIDs
            // Several keys can read one measurement: the elements of an array tag (Arr[0],
            // Arr[1], ...) are all stored in measurement Arr.
            Map<String, List<RawQueryKey>> keysByUuid = new LinkedHashMap<>();

            for (RawQueryKey key : options.getQueryKeys()) {
                QualifiedPath source = key.source();
                String tagPath = toStoredTagPath(source);
                // Only query keys that resolved to a node; mapKeysToNodes omits the rest.
                HistoricalNode node = keyToNode.get(key);
                String uuid = measurementUUID(node);

                if (node instanceof FactryRecord r && r.isArray()) {
                    processor.onKeyFailure(key, wholeArray(tagPath));
                } else if (uuid != null) {
                    keysByUuid.computeIfAbsent(uuid, k -> new ArrayList<>()).add(key);
                    if (settings.isDebugLogging()) {
                        logger.debug("Mapped " + source + " -> " + tagPath + " -> " + uuid);
                    }
                } else {
                    // Node/measurement not found — fail only this key so the framework
                    // emits nulls for its column instead of aborting the whole query.
                    logger.warn("No measurement UUID found for tag path: " + tagPath);
                    processor.onKeyFailure(key, QualityCode.Bad_NotFound);
                }
            }

            List<String> measurementUUIDs = new ArrayList<>(keysByUuid.keySet());
            if (measurementUUIDs.isEmpty()) {
                processor.onComplete();
                return Optional.of(0);
            }

            // Build gRPC request using QueryTimeseries (no aggregation = raw). Group by the
            // per-point status tag so Factry returns one series per quality status; without this
            // every point comes back in a single series and reads back as Good, losing bad/
            // uncertain quality.
            QueryTimeseriesRequest.Builder reqBuilder = QueryTimeseriesRequest.newBuilder()
                    .addGroupBy("status");

            options.getTimeRange().ifPresent(tr -> {
                reqBuilder.setStart(Timestamps.fromMillis(tr.startTime().toEpochMilli()));
                reqBuilder.setEnd(Timestamps.fromMillis(tr.endTime().toEpochMilli()));
            });

            // Ignition can cap a raw read at returnSize points. Like Ignition's own historians, it
            // counts points across all pens and keeps the first ones in time.
            Integer returnSize = options.getReturnSize().filter(n -> n > 0).orElse(null);

            // A measurement spans several status series. Each point carries its key and its
            // series' quality, so the points of all pens can be put in one time order.
            Map<RawQueryKey, List<RawPt>> pointsByKey = new LinkedHashMap<>();

            // Read in pages: one answer for a long range does not fit in a gRPC message. Factry
            // applies limit and offset to each series (measurement and status) on its own, in time
            // order, so the same offset moves every series forward together. A series that returns
            // fewer points than the limit is done; only measurements with a full series go on.
            //
            // A pen Factry refuses on its own is marked Bad_Failure and the other pens still draw.
            Set<String> refused = new HashSet<>();
            int pageSize = RAW_QUERY_PAGE_SIZE;
            List<String> pending = measurementUUIDs;
            long offset = 0;
            // Points held: all that were read, or with returnSize only those that can still be
            // among the first returnSize. The cap is checked against this.
            long collected = 0;
            // Last timestamp read per series (measurement and status), to see that a page moved on.
            Map<String, Long> lastTsBySeries = new HashMap<>();
            while (!pending.isEmpty()) {
                // No series can add more than returnSize points to the first returnSize, so never
                // fetch more per series.
                long limit = returnSize != null ? Math.min(pageSize, returnSize - offset) : pageSize;
                if (limit <= 0) {
                    break;
                }
                // Ask each pen still paging for its share of what is left under maxRawPoints, plus
                // one. If every series comes back full, the range holds more than the cap and the
                // read fails below; if not, the pens that came back short are done. A point of an
                // array measurement gives a point to each of its element pens.
                long room = Math.max(0, maxRawPoints - collected);
                limit = Math.min(limit, room / pending.stream().mapToInt(u -> keysByUuid.get(u).size()).sum() + 1);
                QueryTimeseriesResponse reply;
                try {
                    reply = grpcClient.queryTimeseries(reqBuilder
                            .clearMeasurementUUIDs()
                            .addAllMeasurementUUIDs(pending)
                            .setLimit(limit)
                            .setOffset(offset)
                            .build());
                } catch (StatusRuntimeException e) {
                    // Large values (long strings) can still push one page over the message limit.
                    // Retry the same offset with smaller pages before giving up.
                    if (e.getStatus().getCode() == Status.Code.RESOURCE_EXHAUSTED && pageSize > 1) {
                        pageSize /= 2;
                        logger.debug("Raw query page too large, retrying with page size " + pageSize);
                        continue;
                    }
                    Map<String, StatusRuntimeException> failed = penFailures(reqBuilder.build(), pending, e);
                    // A pen Factry refuses does not fail the read: Ignition runs one query per
                    // historian in a loop that the first error ends, so an error here would also
                    // drop other historians' pens from the chart. The read fails when Factry
                    // itself cannot be read, or when no pen can be blamed (the request for all pens
                    // failed, but each pen alone reads fine).
                    if (failed.isEmpty()) {
                        throw e;
                    }
                    failed.forEach((uuid, why) -> keysByUuid.get(uuid).forEach(k -> processor.onKeyFailure(k, penFailed(why))));
                    refused.addAll(failed.keySet());
                    // It also fails when every pen is refused, as when Factry's own database is
                    // down (UNKNOWN on every call). Raw rows come only from points, so Bad_Failure
                    // columns alone would be an empty, Good result: the same as no data.
                    if (refused.size() == measurementUUIDs.size()) {
                        throw failed.values().iterator().next();
                    }
                    // Start over without the refused pens. Their points must go (the column reads
                    // Bad_Failure from the context; old points would make it look partly good),
                    // and with returnSize they may have decided which other pens stopped paging.
                    // Rare, so reading again is cheaper than undoing that.
                    pointsByKey.clear();
                    lastTsBySeries.clear();
                    collected = 0;
                    offset = 0;
                    pending = new ArrayList<>(measurementUUIDs);
                    pending.removeAll(refused);
                    continue;
                }

                // Each page should start where the previous one ended. A Factry that ignores offset
                // answers the first page again, and paging on would loop and duplicate points.
                // Equal timestamps are allowed: series merged under one status can share one. A
                // Factry that repeats a page of equal timestamps slips past this, but the
                // maxRawPoints cap still fails the read.
                String stuck = null;
                for (Series series : reply.getSeriesList()) {
                    Long lastTs = series.getDataPointsCount() > 0
                            ? lastTsBySeries.get(series.getMeasurementUUID() + "|" + seriesStatus(series))
                            : null;
                    if (lastTs != null && series.getDataPoints(0).getTimestamp() < lastTs) {
                        stuck = series.getMeasurementUUID();
                        break;
                    }
                }
                if (stuck != null) {
                    throw new IllegalStateException("Factry answered offset " + offset
                            + " for measurement " + stuck + " with points from before the previous page, so it"
                            + " cannot be read in pages. Use a shorter time range or an aggregated query");
                }

                Set<String> more = new LinkedHashSet<>();
                // Per pen with a full series: the earliest point it would read next.
                Map<String, Long> nextFrom = new HashMap<>();
                for (Series series : reply.getSeriesList()) {
                    String uuid = series.hasMeasurementUUID() ? series.getMeasurementUUID() : "";
                    if (!keysByUuid.containsKey(uuid)) {
                        continue;
                    }
                    if (series.getDataPointsCount() >= limit) {
                        more.add(uuid);
                        nextFrom.merge(uuid,
                                series.getDataPoints(series.getDataPointsCount() - 1).getTimestamp(), Math::min);
                    }
                    QualityCode quality = statusToQuality(seriesStatus(series));
                    for (RawQueryKey key : keysByUuid.get(uuid)) {
                        List<RawPt> pts = pointsByKey.computeIfAbsent(key, k -> new ArrayList<>());
                        for (SeriesPoint pt : series.getDataPointsList()) {
                            pts.add(rawPoint(key, keyToNode.get(key), pt, quality));
                        }
                        collected += series.getDataPointsCount();
                    }
                    if (series.getDataPointsCount() > 0) {
                        lastTsBySeries.put(uuid + "|" + seriesStatus(series),
                                series.getDataPoints(series.getDataPointsCount() - 1).getTimestamp());
                    }
                }
                // With returnSize, only the first returnSize points over all pens are returned, so
                // drop the rest now and stop paging pens whose next points all come after them.
                // Otherwise every pen would hold up to returnSize points and many pens would hit
                // the cap although few points are wanted.
                if (returnSize != null && collected > returnSize) {
                    long[] times = pointsByKey.values().stream().flatMap(List::stream)
                            .mapToLong(RawPt::ts).sorted().toArray();
                    long last = times[returnSize - 1];
                    collected = 0;
                    for (List<RawPt> pts : pointsByKey.values()) {
                        pts.removeIf(p -> p.ts() > last);
                        collected += pts.size();
                    }
                    more.removeIf(uuid -> nextFrom.get(uuid) > last);
                }
                // Returning only part of the range would be worse than failing: Ignition repeats a
                // pen's last value, with Good quality, into every row after its data stops, so a
                // cut-short pen looks like a flat line. Fail like Ignition's own HistoryWriter does
                // at its row limit.
                if (collected > maxRawPoints) {
                    throw overRawPointCap();
                }
                pending = new ArrayList<>(more);
                offset += limit;
            }

            // Like Ignition's own historians (the Core Historian's seed values), each pen also gets
            // its last sample before the start and its first after the end, at their own times
            // and qualities, unless the query asks for none. An on-change tag then has a value at
            // the start of a trend, also when it did not change inside the range. Two requests for
            // all pens; a pen Factry refused has no column left to bound.
            //
            // Ignition 8.3.6 (historian 1.3.6) sets NO_SEED_VALUES on every raw read through its
            // legacy query path (queryTagHistory), so there an explicit includeBoundingValues=True
            // (YES_BOUND_VALUES) has to win over it, as in Ignition's legacy loaders.
            boolean yesBounds = options.getExtendedPropertyValue(HistorianProperties.YES_BOUND_VALUES).orElse(false);
            if (options.getTimeRange().isPresent()
                    && !options.getExtendedPropertyValue(HistorianProperties.NO_BOUND_VALUES).orElse(false)
                    && (yesBounds || !options.getExtendedPropertyValue(HistorianProperties.NO_SEED_VALUES).orElse(false))) {
                List<String> bounded = new ArrayList<>(measurementUUIDs);
                bounded.removeAll(refused);
                long rangeStart = options.getTimeRange().get().startTime().toEpochMilli();
                long rangeEnd = options.getTimeRange().get().endTime().toEpochMilli();
                List<Map<RawQueryKey, RawPt>> bounds = new ArrayList<>();
                bounds.add(boundingPoints(sampleBeforeRequest(bounded, rangeStart), true, keysByUuid, keyToNode));
                // Nothing is stored after now, so a range that ends later has no value after it.
                long nowMs = now.getAsLong();
                if (rangeEnd < nowMs) {
                    bounds.add(boundingPoints(QueryTimeseriesRequest.newBuilder()
                            .addAllMeasurementUUIDs(bounded).addGroupBy("status")
                            .setStart(Timestamps.fromMillis(rangeEnd)).setEnd(Timestamps.fromMillis(nowMs))
                            .setLimit(1).build(), false, keysByUuid, keyToNode));
                }
                for (Map<RawQueryKey, RawPt> byKey : bounds) {
                    for (Map.Entry<RawQueryKey, RawPt> e : byKey.entrySet()) {
                        List<RawPt> pts = pointsByKey.computeIfAbsent(e.getKey(), k -> new ArrayList<>());
                        // The range end is exclusive, so the value after it is a new sample; a
                        // Factry that included the end would otherwise give that sample twice.
                        if (pts.stream().noneMatch(p -> p.ts() == e.getValue().ts())) {
                            pts.add(e.getValue());
                            collected++;
                        }
                    }
                }
                // The cap bounds every point the read holds, these too.
                if (collected > maxRawPoints) {
                    throw overRawPointCap();
                }
            }

            // Ignition's raw reader builds wide rows from one stream: each point closes the rows up
            // to its timestamp, so every pen must be handed over in one time order. Pen by pen,
            // the second pen's points go back in time and the dataset gets rows out of order, with
            // the first pen's last value carried into them.
            List<RawPt> merged = new ArrayList<>((int) collected);
            // Each point carries its key, so merging adds no wrapper object per point, and each pen's
            // list is dropped once copied. A large read is held about once in the module.
            for (var it = pointsByKey.values().iterator(); it.hasNext(); ) {
                merged.addAll(it.next());
                it.remove();
            }
            merged.sort(Comparator.comparingLong(RawPt::ts));
            // The value before the start comes first and the one after the end last, as in the
            // Core Historian's limit over its seeded query.
            if (returnSize != null && merged.size() > returnSize) {
                merged = merged.subList(0, returnSize);
            }

            processor.initialize();
            int totalPoints = 0;
            for (RawPt p : merged) {
                AtomicPoint<?> atomicPoint = DataPointFactory.createAtomicPoint(
                        p.value(), p.quality(), Instant.ofEpochMilli(p.ts()), p.key().source());

                if (!processor.onPointAvailable(p.key(), atomicPoint)) {
                    processor.onComplete();
                    return Optional.of(totalPoints);
                }
                totalPoints++;
            }

            processor.onComplete();
            metrics.recordRawQuery(totalPoints, System.currentTimeMillis() - startMs);
            logger.debug("Query completed with " + totalPoints + " total points");
            return Optional.of(totalPoints);

        } catch (Exception e) {
            logger.error("Error querying raw data", e);
            processor.onError(e);
            throw readFailed(e);
        }
    }

    private IllegalStateException overRawPointCap() {
        return new IllegalStateException("the range holds more than " + maxRawPoints
                + " points (query.raw.max.points). Use a shorter time range or an aggregated query");
    }

    /** One raw point of a pen, with its series' quality. */
    private record RawPt(RawQueryKey key, long ts, Object value, QualityCode quality) {}

    /**
     * Per pen UUID, the latest ({@code latest}) or earliest sample in a request with limit 1 grouped by
     * status: Factry applies the limit to each series, so it answers one sample per pen and
     * status. None when Factry refuses the request: the range itself was read, and a missing
     * bound is better than a failed read.
     */
    private Map<RawQueryKey, RawPt> boundingPoints(QueryTimeseriesRequest request, boolean latest,
                                                   Map<String, List<RawQueryKey>> keysByUuid,
                                                   Map<RawQueryKey, ? extends HistoricalNode> keyToNode) {
        if (request.getMeasurementUUIDsCount() == 0) {
            return Map.of();
        }
        QueryTimeseriesResponse reply;
        try {
            reply = grpcClient.queryTimeseries(request);
        } catch (StatusRuntimeException e) {
            // Factry itself cannot be read: fail like the main read does, not with a range that
            // silently lost its bounds.
            if (failsEveryPen(e)) {
                throw e;
            }
            logger.warn("Could not read the values around the range, returning the range without them: "
                    + e.getMessage());
            return Map.of();
        }
        Map<RawQueryKey, RawPt> byKey = new LinkedHashMap<>();
        for (Series series : reply.getSeriesList()) {
            List<RawQueryKey> keys = keysByUuid.get(series.getMeasurementUUID());
            if (keys == null || series.getDataPointsCount() == 0) {
                continue;
            }
            for (RawQueryKey key : keys) {
                RawPt p = rawPoint(key, keyToNode.get(key), series.getDataPoints(0),
                        statusToQuality(seriesStatus(series)));
                byKey.merge(key, p, (a, b) -> (latest ? b.ts() > a.ts() : b.ts() < a.ts()) ? b : a);
            }
        }
        return byKey;
    }

    /**
     * A stored point as the pen's column takes it: one element for an array element. An element
     * the stored row does not hold is Bad; with the row's quality its null would read as 0.0, Good.
     */
    private static RawPt rawPoint(RawQueryKey key, HistoricalNode node, SeriesPoint pt, QualityCode quality) {
        int element = element(node);
        Object value = storedValue(pt.getValue(), element);
        if (element >= 0 && value == null) {
            quality = QualityCode.Bad;
        }
        return new RawPt(key, pt.getTimestamp(), value, quality);
    }

    /**
     * The exception a failed read leaves the query engine with. Ignition's history reader
     * (HistorianPointQueryExecutor) stores what onError gets and never reads it back, so on its own
     * a failed read shows as an empty, Good result. An exception out of the query engine reaches
     * HistoryWriter, which ends the dataset with that error: the Power Chart answers with an error
     * and the RPC to Vision and Designer clients carries it.
     */
    static IllegalStateException readFailed(Exception e) {
        String detail = e.getMessage();
        if (!(e instanceof StatusRuntimeException) && e.getCause() instanceof StatusRuntimeException s) {
            detail = detail + ": " + s.getMessage();
        }
        return new IllegalStateException("Factry Historian read failed: " + detail, e);
    }

    /**
     * Errors that say Factry itself cannot be read (down, too slow, token refused), not that one
     * measurement failed. Those fail the whole read: asking the next pen only adds to the wait.
     */
    static boolean failsEveryPen(Exception e) {
        if (!(e instanceof StatusRuntimeException s)) {
            return false;
        }
        return switch (s.getStatus().getCode()) {
            case UNAVAILABLE, DEADLINE_EXCEEDED, UNAUTHENTICATED, CANCELLED -> true;
            default -> false;
        };
    }

    /**
     * The pens to blame for a raw page that failed as a whole, with the error each one got: each
     * pen asked for the same page on its own, and the ones that fail again. Factry answers one
     * request for all pens, so one pen it cannot read would otherwise fail every pen. None when
     * Factry itself cannot be read. A single pen is to blame without asking again.
     */
    private Map<String, StatusRuntimeException> penFailures(
            QueryTimeseriesRequest page, List<String> pens, StatusRuntimeException e) {
        if (failsEveryPen(e)) {
            return Map.of();
        }
        if (pens.size() == 1) {
            logger.error("Error querying raw data for measurement " + pens.get(0), e);
            return Map.of(pens.get(0), e);
        }
        Map<String, StatusRuntimeException> failed = new LinkedHashMap<>();
        for (String uuid : pens) {
            try {
                grpcClient.queryTimeseries(page.toBuilder().clearMeasurementUUIDs().addMeasurementUUIDs(uuid).build());
            } catch (StatusRuntimeException alone) {
                if (failsEveryPen(alone)) {
                    return Map.of();
                }
                logger.error("Error querying raw data for measurement " + uuid, alone);
                failed.put(uuid, alone);
            }
        }
        return failed;
    }

    /** The quality a pen's column gets when Factry refuses that pen, with Factry's reason. */
    private static QualityCode penFailed(Exception e) {
        return QualityCode.Bad_Failure.derive("Factry Historian read failed: " + e.getMessage());
    }

    @Override
    public Collection<AggregationType> getNativeAggregates() {
        return SUPPORTED_AGGREGATES;
    }

    @Override
    protected Optional<Integer> doQueryAggregated(AggregatedQueryOptions options, AggregatedPointProcessor ignition) {
        logger.debug("Aggregated query request: " + options);
        long startMs = System.currentTimeMillis();
        // Ignition's processor is initialized once every pen has been read, with the pens that
        // failed marked in its context (see HeldInit); the points are held until then.
        HeldInit.Aggregated processor = new HeldInit.Aggregated(ignition);

        try {
            // Map each query key to its historian node AND initialize the processor with a
            // context that carries every key's data type (String / Float / Boolean). This is
            // the same fix applied to doQueryRaw: the previous code built an EMPTY context, so
            // the framework had no type information and defaulted every column to numeric. A
            // string value (the type the Perspective Power Chart uses aggregated queries for)
            // then failed to coerce to a number, and because that coercion happens while the
            // framework commits the shared result set, it aborted the ENTIRE query. mapKeysToNodes()
            // populates the context from queryForHistoricalNodes() and calls onInitialize() for us.
            Map<AggregatedQueryKey, ? extends HistoricalNode> keyToNode =
                    mapKeysToNodes(options, new CountAsNumber(processor), AggregatedQueryKey::source);

            // mapKeysToNodes only initializes the processor when it resolves at least one node.
            // If NOTHING resolved, the processor is not initialized, so calling
            // onKeyFailure/onComplete on it would throw "Processor not initialized".
            if (keyToNode.isEmpty()) {
                logger.debug("Aggregated query resolved no measurements; returning 0 rows");
                return Optional.of(0);
            }

            TimeWindow timeWindow = options.getTimeWindow();
            String period = timeWindowToPeriod(timeWindow);
            // The bucket length from the period itself, so the module's buckets are Factry's.
            long periodMs = periodMillis(period);

            var queryKeys = options.getQueryKeys();
            int pointCount = 0;

            for (AggregatedQueryKey key : queryKeys) {
                QualifiedPath source = key.source();
                String tagPath = toStoredTagPath(source);
                // Only query keys that resolved to a node; mapKeysToNodes omits the rest.
                HistoricalNode node = keyToNode.get(key);
                String uuid = measurementUUID(node);

                if (uuid == null) {
                    logger.warn("No measurement UUID found for aggregated query: " + tagPath);
                    processor.onKeyFailure(key, QualityCode.Bad_NotFound);
                    continue;
                }
                if (node instanceof FactryRecord r && r.isArray()) {
                    processor.onKeyFailure(key, wholeArray(tagPath));
                    continue;
                }

                try {
                    String aggName = key.aggregationType().name();
                    DataType type = keyToNode.get(key).dataType().orElse(DataType.Float8);
                    int element = element(node);
                    if (element >= 0 && !ARRAY_AGGREGATES.contains(aggName)) {
                        // Factry refuses every other aggregate of an array measurement. Refused
                        // here, so no request fails and Average never reaches the twa path.
                        logger.debug("Aggregate " + aggName + " is not supported for array element: " + tagPath);
                        processor.onKeyFailure(key, QualityCode.Bad_Unsupported);
                        continue;
                    }
                    if (type == DataType.String && !STRING_AGGREGATES.contains(aggName)) {
                        // Factry refuses every other aggregate of a string measurement.
                        logger.debug("Aggregate " + aggName + " is not supported for String tag: " + tagPath);
                        processor.onKeyFailure(key, QualityCode.Bad_Unsupported);
                        continue;
                    }
                    if (type == DataType.DateTime && !DATE_AGGREGATES.contains(aggName)) {
                        // A sum or spread of dates is not a date; Count is the only number that fits.
                        logger.debug("Aggregate " + aggName + " is not supported for DateTime tag: " + tagPath);
                        processor.onKeyFailure(key, QualityCode.Bad_Unsupported);
                        continue;
                    }

                    // An array element holds: the line's edge reads would need its element of
                    // every stored list, and only LastValue of an element gets here.
                    boolean linear = element < 0 && fillMode(key, keyToNode.get(key)) == FillMode.LINEAR;
                    if ("MinMax".equals(aggName)) {
                        // MinMax asks Factry for min and max, and gives each bucket both.
                        pointCount += queryEveryBucket(uuid, element, source, key, List.of("min", "max"), period, periodMs,
                                options, processor, linear);
                    } else {
                        String factryFunction = toFactryAggregateFunction(aggName);
                        DataType dataType = keyToNode.get(key).dataType().orElse(DataType.Float8);
                        if (TIME_WEIGHTED_AVERAGE.equals(factryFunction)
                                && (dataType == DataType.String || dataType == DataType.Boolean)) {
                            // Factry's twa refuses strings and booleans: they keep the mean.
                            factryFunction = "mean";
                        }
                        if (TIME_WEIGHTED_AVERAGE.equals(factryFunction) && options.getTimeRange().isPresent()) {
                            pointCount += queryTimeWeightedAverage(uuid, source, key, period, periodMs, linear,
                                    options, processor);
                        } else if ("count".equals(factryFunction) || TIME_WEIGHTED_AVERAGE.equals(factryFunction)) {
                            pointCount += querySingleAggregate(uuid, source, key, factryFunction, period, options,
                                    processor);
                        } else {
                            pointCount += queryEveryBucket(uuid, element, source, key, List.of(factryFunction), period,
                                    periodMs, options, processor, linear);
                        }
                    }
                } catch (Exception e) {
                    // Factry itself cannot be read: the next pen would wait for the same timeout,
                    // so fail the read now. With FillMode.DERIVED each pen is its own query, and
                    // this exception also ends Ignition's loop over those queries.
                    if (failsEveryPen(e)) {
                        throw e;
                    }
                    // Mark only this pen, so the other pens still draw. This holds when it is the
                    // only pen too: with FillMode.DERIVED each pen is its own query.
                    logger.error("Error querying aggregated data for: " + tagPath, e);
                    processor.onKeyFailure(key, penFailed(e));
                }
            }

            processor.onComplete();
            metrics.recordAggregatedQuery(pointCount, System.currentTimeMillis() - startMs);
            logger.debug("Aggregated query completed with " + pointCount + " points");
            return Optional.of(pointCount);

        } catch (Exception e) {
            logger.error("Error in aggregated query", e);
            processor.onError(e);
            throw readFailed(e);
        }
    }

    @Override
    protected Optional<Integer> doQueryMetadata(MetadataQueryOptions options, MetadataPointProcessor processor) {
        logger.debug("Metadata query request with " + options.getQueryKeys().size() + " keys");

        try {
            ProcessingContext context = DefaultProcessingContext.builder().build();
            if (!processor.onInitialize(context)) {
                logger.debug("Processor declined initialization for metadata query");
                processor.onComplete();
                return Optional.of(0);
            }

            int pointCount = 0;
            for (MetadataQueryKey key : options.getQueryKeys()) {
                String tagPath = toStoredTagPath(key.identifier());
                Measurement m = measurementCache.findForRead(tagPath, grpcClient);

                if (m == null) {
                    processor.onKeyFailure(key, QualityCode.Bad_NotFound);
                    continue;
                }

                PropertySet ps = measurementToPropertySet(m);
                MetadataPoint point = MetadataPoint.from(ps, key.identifier());
                processor.onPointAvailable(key, point);
                pointCount++;
            }

            processor.onComplete();
            return Optional.of(pointCount);

        } catch (Exception e) {
            logger.error("Error querying metadata", e);
            processor.onError(e);
            return Optional.empty();
        }
    }

    private static PropertySet measurementToPropertySet(Measurement m) {
        BasicPropertySet ps = new BasicPropertySet();

        if (m.getDatatype() != null && !m.getDatatype().isEmpty()) {
            ps.set(new BasicProperty<>("datatype", String.class), m.getDatatype());
        }
        if (m.getStatus() != null && !m.getStatus().isEmpty()) {
            ps.set(new BasicProperty<>("status", String.class), m.getStatus());
        }
        if (m.getName() != null && !m.getName().isEmpty()) {
            ps.set(new BasicProperty<>("name", String.class), m.getName());
        }

        if (m.hasEngineeringSpecs()) {
            var specs = m.getEngineeringSpecs();
            if (specs.hasUom()) {
                ps.set(new BasicProperty<>("engUnit", String.class), specs.getUom());
            }
            if (specs.hasValueMin()) {
                ps.set(new BasicProperty<>("engLow", Double.class), specs.getValueMin());
            }
            if (specs.hasValueMax()) {
                ps.set(new BasicProperty<>("engHigh", Double.class), specs.getValueMax());
            }
            if (specs.hasLimitLo()) {
                ps.set(new BasicProperty<>("limitLow", Double.class), specs.getLimitLo());
            }
            if (specs.hasLimitHi()) {
                ps.set(new BasicProperty<>("limitHigh", Double.class), specs.getLimitHi());
            }
        }

        // Properties stored via storeMetadata that Factry has no engineering spec for are written to
        // the measurement's metadata map. Surface any that weren't already provided above: the
        // Config-derived engineeringSpecs wins for engUnit/engLow/engHigh. Factry Historian v8.2.3
        // and v8.2.4 leave the metadata map empty on the gRPC read calls, so today this loop finds
        // nothing; it is kept for when Factry returns the map. (The read-side Measurement proto has
        // no 'description'/'attributes' fields, so there is no other channel for these values.)
        Set<String> existing = new HashSet<>();
        for (var pv : ps) {
            existing.add(pv.getProperty().getName());
        }
        for (Map.Entry<String, io.factry.historian.proto.MetadataProperty> e : m.getMetadataMap().entrySet()) {
            String name = e.getKey();
            if (existing.contains(name)) {
                continue; // don't clobber a value already provided by engineeringSpecs
            }
            Object val = protoValueToJava(e.getValue().getValue());
            if (val != null) {
                ps.set(new BasicProperty<>(name, String.class), val.toString());
            }
        }

        return ps;
    }

    private int querySingleAggregate(
            String uuid, QualifiedPath source, AggregatedQueryKey key,
            String factryFunction, String period,
            AggregatedQueryOptions options, AggregatedPointProcessor processor) {

        QueryTimeseriesRequest.Builder reqBuilder = aggregateRequest(uuid, factryFunction, period);

        options.getTimeRange().ifPresent(tr -> {
            reqBuilder.setStart(Timestamps.fromMillis(tr.startTime().toEpochMilli()));
            reqBuilder.setEnd(Timestamps.fromMillis(tr.endTime().toEpochMilli()));
        });

        QueryTimeseriesResponse reply = grpcClient.queryTimeseries(reqBuilder.build());

        int count = 0;
        for (Series series : reply.getSeriesList()) {
            if (!isGoodStatus(seriesStatus(series))) {
                continue; // drop Bad/Uncertain series so they don't blend into the aggregate
            }
            for (SeriesPoint pt : series.getDataPointsList()) {
                Instant timestamp = Instant.ofEpochMilli(pt.getTimestamp());
                Object value = protoValueToJava(pt.getValue());

                AggregatedDataPoint<Object, AggregationType> point =
                        AggregatedDataPoint.<Object, AggregationType>builder(source, key.aggregationType())
                                .value(value)
                                .quality(QualityCode.Good)
                                .timestamp(timestamp)
                                .build();

                processor.onPointAvailable(key, point);
                count++;
            }
        }
        return count;
    }

    /**
     * Ignition's "Average": Factry's twa over the Good samples (see {@link #aggregateRequest}),
     * up to now, with a point for every bucket. Ignition fills a bucket without one with a
     * neighbouring value marked Good, so the buckets before the first Good sample and after now
     * get a Bad point without a value instead. An analog tag's buckets without samples get the
     * average of the line through them ({@link #fillLinear}).
     */
    private int queryTimeWeightedAverage(
            String uuid, QualifiedPath source, AggregatedQueryKey key, String period, long periodMs,
            boolean linear, AggregatedQueryOptions options, AggregatedPointProcessor processor) {
        long startMs = options.getTimeRange().get().startTime().toEpochMilli();
        long rangeEndMs = options.getTimeRange().get().endTime().toEpochMilli();
        // Stop at now. Fill "previous" would carry the last value into the buckets after now,
        // while Ignition's own Average has none there. Factry weights the last bucket up to the
        // query end, so the current bucket counts up to now.
        long endMs = Math.min(rangeEndMs, now.getAsLong());
        Map<Long, Object> values = new HashMap<>();
        if (endMs > startMs) {
            QueryTimeseriesResponse reply = grpcClient.queryTimeseries(withRange(
                    aggregateRequest(uuid, TIME_WEIGHTED_AVERAGE, period), startMs, endMs).build());
            for (Series series : reply.getSeriesList()) {
                for (SeriesPoint pt : series.getDataPointsList()) {
                    Object value = protoValueToJava(pt.getValue());
                    if (value instanceof Double d && Double.isFinite(d)) {
                        values.put(pt.getTimestamp(), value);
                    }
                }
            }
        }
        List<Long> starts = new ArrayList<>();
        for (long b = startMs; b < rangeEndMs; b += periodMs) {
            starts.add(b);
        }
        Object[] column = new Object[starts.size()];
        for (int i = 0; i < column.length; i++) {
            column[i] = starts.get(i) < endMs ? values.get(starts.get(i)) : null;
        }
        if (linear && endMs > startMs) {
            // Factry's twa holds the last value through buckets without samples; an analog tag
            // gets the straight line between its samples instead. The average of a line over a
            // bucket is its value at the middle of the part averaged: up to the range end or now.
            Set<Long> withSamples = new HashSet<>();
            for (Series series : grpcClient.queryTimeseries(withRange(
                    bucketStatusRequest(uuid, period), startMs, endMs).build()).getSeriesList()) {
                for (SeriesPoint pt : series.getDataPointsList()) {
                    withSamples.add(pt.getTimestamp());
                }
            }
            long[] at = new long[column.length];
            boolean[] empty = new boolean[column.length];
            for (int i = 0; i < column.length; i++) {
                long b = starts.get(i);
                at[i] = b + (Math.min(b + periodMs, endMs) - b) / 2;
                empty[i] = column[i] != null && !withSamples.contains(b);
            }
            fillLinearAverage(uuid, at, empty, startMs, rangeEndMs, periodMs, null, column);
        }
        int count = 0;
        for (int i = 0; i < column.length; i++) {
            long b = starts.get(i);
            Object value = column[i];
            processor.onPointAvailable(key,
                    AggregatedDataPoint.<Object, AggregationType>builder(source, key.aggregationType())
                            // A Bad bucket has no value. Not NaN: the Power Chart streams history
                            // as strict JSON, which throws at a NaN and cuts the response off. A
                            // null reads as 0.0 in a Float column, but its quality stays Bad.
                            .value(value)
                            .quality(value == null ? QualityCode.Bad : QualityCode.Good)
                            .timestamp(Instant.ofEpochMilli(b))
                            .build());
            count++;
        }
        return count;
    }

    private static QueryTimeseriesRequest.Builder withRange(QueryTimeseriesRequest.Builder b, long startMs, long endMs) {
        return b.setStart(Timestamps.fromMillis(startMs)).setEnd(Timestamps.fromMillis(endMs));
    }

    /** The Factry aggregate behind Ignition's (time-weighted) "Average". */
    static final String TIME_WEIGHTED_AVERAGE = "twa";

    /** The Factry request for one aggregate of one measurement, without the time range. */
    static QueryTimeseriesRequest.Builder aggregateRequest(String uuid, String factryFunction, String period) {
        if (TIME_WEIGHTED_AVERAGE.equals(factryFunction)) {
            // Factry's twa is only right with fill "previous": it then holds each value until the
            // next sample, also the last value from before the bucket or query start, and fills
            // empty buckets. With fill "none" it returns wrong values (100 instead of 1.67 for a
            // tag at 100 for 1 minute of the hour). twa refuses group by, so a tag filter keeps
            // the samples whose status is exactly Good: Bad values stay out, but the last Good
            // value is held through Bad time.
            return QueryTimeseriesRequest.newBuilder()
                    .addMeasurementUUIDs(uuid)
                    .setTags(com.google.protobuf.Struct.newBuilder()
                            .putFields("status", com.google.protobuf.Value.newBuilder().setStringValue("Good").build()))
                    .setAggregation(Aggregation.newBuilder()
                            .setName(factryFunction)
                            .setPeriod(period)
                            .setFillType("previous")
                            .build());
        }
        // Group by status so Factry aggregates each quality separately, then keep only the Good
        // series. Aggregating across all statuses blends bad samples into the value (e.g. a bad
        // x1000 reading drags the average up); Good-only is faithful and avoids the corruption.
        return QueryTimeseriesRequest.newBuilder()
                .addMeasurementUUIDs(uuid)
                .addGroupBy("status")
                .setAggregation(Aggregation.newBuilder()
                        .setName(factryFunction)
                        .setPeriod(period)
                        .setFillType("none")
                        .build());
    }

    /** Per bucket and status, the last sample: says which statuses a bucket holds. */
    static QueryTimeseriesRequest.Builder bucketStatusRequest(String uuid, String period) {
        return perStatusRequest(uuid, "last", period);
    }

    /** One aggregate per bucket and status, without fill. */
    private static QueryTimeseriesRequest.Builder perStatusRequest(String uuid, String function, String period) {
        return QueryTimeseriesRequest.newBuilder()
                .addMeasurementUUIDs(uuid)
                .addGroupBy("status")
                .setAggregation(Aggregation.newBuilder().setName(function).setPeriod(period).setFillType("none").build());
    }

    /** The last sample before {@code startMs} (end is exclusive), one per status series. */
    static QueryTimeseriesRequest sampleBeforeRequest(String uuid, long startMs) {
        return sampleBeforeRequest(List.of(uuid), startMs);
    }

    /**
     * The same for several measurements in one request: Factry applies the limit per measurement
     * and status. It scans from epoch 0, so on a large database it can be the slowest request of
     * a read.
     */
    static QueryTimeseriesRequest sampleBeforeRequest(Collection<String> uuids, long startMs) {
        return QueryTimeseriesRequest.newBuilder()
                .addAllMeasurementUUIDs(uuids)
                .addGroupBy("status")
                .setStart(Timestamps.fromMillis(0))
                .setEnd(Timestamps.fromMillis(startMs))
                .setDesc(true)
                .setLimit(1)
                .build();
    }

    /**
     * Most reads of the sample before a bucket per pen, after the first bucket with samples (see
     * {@link BucketFill}).
     */
    static final int SAMPLE_BEFORE_READS_PER_PEN = 10;

    /**
     * An aggregate other than Average and Count, with a point for every bucket (see
     * {@link BucketFill}). Factry gives the aggregate per bucket and status; only its Good series
     * count. A {@code last} per status says which statuses each bucket holds and the value held
     * after it, and the sample before a bucket fills the empty buckets at the start.
     *
     * @param element   for an array element, its index in the stored list (only LastValue gets
     *                  here for one); else -1
     * @param functions the Factry functions; each bucket gets one point per function, in order
     */
    private int queryEveryBucket(
            String uuid, int element, QualifiedPath source, AggregatedQueryKey key, List<String> functions,
            String period, long periodMs, AggregatedQueryOptions options,
            AggregatedPointProcessor processor, boolean linear) {
        TimeRange range = options.getTimeRange()
                .orElseThrow(() -> new IllegalArgumentException("an aggregated read needs a time range"));
        long startMs = range.startTime().toEpochMilli();
        long rangeEndMs = range.endTime().toEpochMilli();
        long nowMs = now.getAsLong();
        // Stop at now, as Average does: buckets after now are Bad, and Factry's buckets start at
        // the query start, so a shorter end does not move them.
        long endMs = Math.min(rangeEndMs, nowMs);

        Map<Long, BucketFill.Status> statuses = new HashMap<>();
        List<Map<Long, Object>> good = new ArrayList<>();
        if (endMs > startMs) {
            for (Series series : grpcClient.queryTimeseries(withRange(
                    bucketStatusRequest(uuid, period), startMs, endMs).build()).getSeriesList()) {
                boolean isGood = isGoodStatus(seriesStatus(series));
                for (SeriesPoint pt : series.getDataPointsList()) {
                    statuses.computeIfAbsent(pt.getTimestamp(), t -> new BucketFill.Status())
                            .add(isGood, storedValue(pt.getValue(), element));
                }
            }
            for (String function : functions) {
                // LastValue takes its value from the buckets below.
                good.add("last".equals(function) ? Map.of()
                        : goodAggregate(function, grpcClient.queryTimeseries(withRange(
                                perStatusRequest(uuid, function, period), startMs, endMs).build())));
            }
        }

        // The samples before the range, kept for the line through the first empty buckets.
        List<List<BucketFill.Sample>> beforeRange = new ArrayList<>();
        List<BucketFill.Bucket> buckets = BucketFill.fill(startMs, rangeEndMs, periodMs, nowMs, statuses, ts -> {
            List<BucketFill.Sample> before = samplesBefore(uuid, element, ts);
            if (ts == startMs) {
                beforeRange.add(before);
            }
            return before;
        }, SAMPLE_BEFORE_READS_PER_PEN, functions.contains("last"));
        Object[][] values = new Object[functions.size()][buckets.size()];
        for (int f = 0; f < functions.size(); f++) {
            String function = functions.get(f);
            for (int i = 0; i < buckets.size(); i++) {
                BucketFill.Bucket bucket = buckets.get(i);
                values[f][i] = switch (bucket.kind()) {
                    case GOOD_SAMPLES -> "last".equals(function) ? bucket.value() : good.get(f).get(bucket.start());
                    case HELD -> heldValue(function, bucket.value());
                    case BAD -> null;
                };
            }
        }
        if (linear) {
            // One value for every function: the line's at the bucket end (or now), stamped at the
            // bucket start, as Ignition's own historians give an empty analog block (its
            // LastValue and MinMax see the line at the block start and end, and keep the end).
            // The value at the start would kink the line at every sample.
            long blockEndMs = Math.min(rangeEndMs, nowMs);
            long[] at = new long[buckets.size()];
            boolean[] empty = new boolean[buckets.size()];
            for (int i = 0; i < buckets.size(); i++) {
                at[i] = Math.min(buckets.get(i).start() + periodMs, blockEndMs);
                empty[i] = buckets.get(i).kind() == BucketFill.Kind.HELD;
            }
            List<Object[]> interpolated = new ArrayList<>();
            for (int f = 0; f < functions.size(); f++) {
                if (INTERPOLATED.contains(functions.get(f))) {
                    interpolated.add(values[f]);
                }
            }
            fillLinear(uuid, at, empty, startMs, rangeEndMs, periodMs,
                    beforeRange.isEmpty() ? null : beforeRange.get(0), interpolated.toArray(new Object[0][]));
        }
        int count = 0;
        for (int i = 0; i < buckets.size(); i++) {
            BucketFill.Bucket bucket = buckets.get(i);
            for (int f = 0; f < functions.size(); f++) {
                String function = functions.get(f);
                Object value = values[f][i];
                // No value is a Bad point. Not NaN: the Power Chart streams history as strict
                // JSON, which throws at a NaN (a variance of one sample can be one). A null
                // reads as 0.0 in a Float column, but its quality stays Bad.
                if (value instanceof Double d && !Double.isFinite(d)) {
                    value = null;
                }
                processor.onPointAvailable(key,
                        AggregatedDataPoint.<Object, AggregationType>builder(source, key.aggregationType())
                                .value(value)
                                .quality(value == null ? QualityCode.Bad
                                        : exact(function, bucket, statuses.get(bucket.start())) ? QualityCode.Good
                                        : QualityCode.Uncertain)
                                .timestamp(Instant.ofEpochMilli(bucket.start()))
                                .build());
                count++;
            }
        }
        return count;
    }

    /**
     * The functions whose empty buckets an analog tag fills on the straight line between its
     * neighbours. A sum, spread, variance or standard deviation of an empty bucket stays as it is
     * (see {@link #heldValue}), as Ignition's own historians never interpolate those.
     */
    private static final Set<String> INTERPOLATED = Set.of("min", "max", "mean", "last");

    /**
     * Up to this many runs of empty buckets, each gets two one-sample reads; with more, the span
     * from the first run to the last is read raw once. Tests change it.
     */
    int linearEdgeReadRuns = 4;

    /**
     * Most samples per status in that one raw read; a span holding more (a dense tag with a few
     * gaps) falls back to the one-sample reads, capped by {@link #linearRunsPerPen}. Tests lower it.
     */
    int linearRawLimit = 10_000;

    /** Most runs read with one-sample reads per analog pen; the rest hold. Tests lower it. */
    int linearRunsPerPen = 10;

    /** Whether a failed read around empty buckets was logged; it only costs the line. */
    private volatile boolean linearReadFailureLogged;

    /**
     * Gives each empty bucket of an analog tag one value, for every function alike (a minimum,
     * maximum, mean or last value of an empty bucket are all the same), on the straight line
     * from the last sample before its run of empty buckets to the first sample after it, each at
     * its own time, as Ignition's own historians interpolate an analog tag.
     *
     * <p>Those samples: with up to {@link #linearEdgeReadRuns} runs, two small reads per run, the
     * last sample before it (descending, limit 1 per status) and the first after it (ascending,
     * limit 1 per status). With more (a tag stored once a minute in a chart of 300 points has a
     * run between every two samples), one raw read from the bucket before the first run to the
     * bucket after the last, limit {@link #linearRawLimit} per status; when it reaches the limit,
     * the small reads again, for at most {@link #linearRunsPerPen} runs. The first run reuses the
     * sample before the range when already read, and after a past range the first sample after
     * it is read up to now. The line needs the latest sample on each side to be Good (else Bad
     * time), and a sample after the run: toward now nothing is extrapolated. A run without that,
     * past the cap, or whose read fails keeps the value it had (held): the line is never worth
     * failing a pen.
     *
     * @param at      per bucket, the time whose value on the line it gets
     * @param empty   per bucket, whether it has no samples and holds a Good value
     * @param before  the samples before the range when already read, else null
     * @param columns per function to fill, its value per bucket; replaced in place
     */
    private void fillLinear(String uuid, long[] at, boolean[] empty, long startMs,
                            long rangeEndMs, long periodMs, List<BucketFill.Sample> before, Object[][] columns) {
        if (columns.length == 0) {
            return;
        }
        long nowMs = now.getAsLong();
        long endMs = Math.min(rangeEndMs, nowMs);
        List<int[]> runs = new ArrayList<>();
        for (int i = 0; i < empty.length; i++) {
            if (empty[i]) {
                int j = i;
                while (j + 1 < empty.length && empty[j + 1]) {
                    j++;
                }
                runs.add(new int[]{i, j});
                i = j;
            }
        }
        if (runs.isEmpty()) {
            return;
        }
        // The samples on each side of each run, as [before, after]; null where not read.
        List<BucketFill.Sample[]> sides;
        try {
            sides = runs.size() > linearEdgeReadRuns
                    ? spanSides(uuid, runs, empty.length, startMs, rangeEndMs, periodMs, before)
                    : null;
            if (sides == null) {
                sides = new ArrayList<>();
                for (int r = 0; r < runs.size(); r++) {
                    sides.add(r < linearRunsPerPen
                            ? edgeSides(uuid, runs.get(r), empty.length, startMs, rangeEndMs, periodMs, before)
                            : null);
                }
            }
        } catch (RuntimeException e) {
            if (!linearReadFailureLogged) {
                linearReadFailureLogged = true;
                logger.debug("Could not read the samples around empty buckets of " + uuid
                        + "; they hold their value instead (logged once)", e);
            }
            return;
        }
        for (int r = 0; r < runs.size(); r++) {
            BucketFill.Sample[] side = sides.get(r);
            if (side == null) {
                continue;
            }
            for (int k = runs.get(r)[0]; k <= runs.get(r)[1]; k++) {
                Double v = lineAt(at[k], side[0], side[1]);
                if (v != null) {
                    for (Object[] column : columns) {
                        column[k] = v;
                    }
                }
            }
        }
    }

    /** Where the samples after a run are looked for: up to this time (the run's end when none). */
    private static long afterEnd(int last, int buckets, long runEnd, long periodMs, long endMs, long rangeEndMs,
                                 long nowMs) {
        return last + 1 < buckets ? Math.min(runEnd + periodMs, endMs) : rangeEndMs < nowMs ? nowMs : runEnd;
    }

    /** The samples on each side of one run, from two one-sample reads. */
    private BucketFill.Sample[] edgeSides(String uuid, int[] run, int buckets, long startMs,
                                          long rangeEndMs, long periodMs, List<BucketFill.Sample> before) {
        long nowMs = now.getAsLong();
        long endMs = Math.min(rangeEndMs, nowMs);
        long runStart = startMs + run[0] * periodMs;
        long runEnd = Math.min(startMs + (run[1] + 1) * periodMs, endMs);
        long afterEnd = afterEnd(run[1], buckets, runEnd, periodMs, endMs, rangeEndMs, nowMs);
        // The bucket before a run has samples; before the range, the last one may be old.
        BucketFill.Sample a = latest(run[0] > 0 ? edgeSamples(uuid, runStart - periodMs, runStart, true)
                : before != null ? before : samplesBefore(uuid, runStart));
        BucketFill.Sample b = afterEnd > runEnd ? earliest(edgeSamples(uuid, runEnd, afterEnd, false)) : null;
        return new BucketFill.Sample[]{a, b};
    }

    /**
     * The samples on each side of every run, from one raw read of the span they cover; null when
     * the span holds more than {@link #linearRawLimit} samples of one status.
     */
    private List<BucketFill.Sample[]> spanSides(String uuid, List<int[]> runs, int buckets,
                                                long startMs, long rangeEndMs, long periodMs,
                                                List<BucketFill.Sample> before) {
        long nowMs = now.getAsLong();
        long endMs = Math.min(rangeEndMs, nowMs);
        int[] firstRun = runs.get(0);
        int[] lastRun = runs.get(runs.size() - 1);
        long from = startMs + Math.max(0, firstRun[0] - 1) * periodMs;
        long lastEnd = Math.min(startMs + (lastRun[1] + 1) * periodMs, endMs);
        long to = Math.min(lastEnd + periodMs, endMs);
        List<BucketFill.Sample> samples = to > from ? rawSamples(uuid, from, to) : new ArrayList<>();
        if (samples == null) {
            return null;
        }
        if (firstRun[0] == 0) {
            samples.addAll(before != null ? before : samplesBefore(uuid, startMs));
        }
        if (lastRun[1] == buckets - 1 && rangeEndMs < nowMs) {
            samples.addAll(edgeSamples(uuid, rangeEndMs, nowMs, false));
        }
        samples.sort(Comparator.comparingLong(BucketFill.Sample::ts));
        List<BucketFill.Sample[]> out = new ArrayList<>();
        int next = 0;
        for (int[] run : runs) {
            long runStart = startMs + run[0] * periodMs;
            long runEnd = Math.min(startMs + (run[1] + 1) * periodMs, endMs);
            while (next < samples.size() && samples.get(next).ts() < runStart) {
                next++;
            }
            BucketFill.Sample a = next > 0 ? samples.get(next - 1) : null;
            // The run has no samples, so the first at or after its start is the first after it,
            // unless toward now (nothing after a range that ends at or after now).
            BucketFill.Sample b = next < samples.size()
                    && afterEnd(run[1], buckets, runEnd, periodMs, endMs, rangeEndMs, nowMs) > runEnd
                    ? samples.get(next) : null;
            out.add(new BucketFill.Sample[]{a, b});
        }
        return out;
    }

    /** The last ({@code desc}) or first sample of each status in [from, to). */
    private List<BucketFill.Sample> edgeSamples(String uuid, long fromMs, long toMs, boolean desc) {
        List<BucketFill.Sample> out = new ArrayList<>();
        for (Series series : grpcClient.queryTimeseries(withRange(QueryTimeseriesRequest.newBuilder()
                .addMeasurementUUIDs(uuid).addGroupBy("status").setDesc(desc).setLimit(1), fromMs, toMs).build())
                .getSeriesList()) {
            boolean isGood = isGoodStatus(seriesStatus(series));
            for (SeriesPoint pt : series.getDataPointsList()) {
                out.add(new BucketFill.Sample(pt.getTimestamp(), protoValueToJava(pt.getValue()), isGood));
            }
        }
        return out;
    }

    private static BucketFill.Sample latest(List<BucketFill.Sample> samples) {
        BucketFill.Sample out = null;
        for (BucketFill.Sample s : samples) {
            if (out == null || s.ts() > out.ts()) {
                out = s;
            }
        }
        return out;
    }

    private static BucketFill.Sample earliest(List<BucketFill.Sample> samples) {
        BucketFill.Sample out = null;
        for (BucketFill.Sample s : samples) {
            if (out == null || s.ts() < out.ts()) {
                out = s;
            }
        }
        return out;
    }

    /**
     * The value at {@code ts} on the line from {@code a} to {@code b}; null when either is
     * missing, not Good or not a number.
     */
    static Double lineAt(long ts, BucketFill.Sample a, BucketFill.Sample b) {
        if (a == null || b == null || !a.good() || !b.good() || !(a.value() instanceof Number va)
                || !(b.value() instanceof Number vb) || b.ts() <= a.ts()) {
            return null;
        }
        double from = va.doubleValue();
        return from + (vb.doubleValue() - from) * (ts - a.ts()) / (b.ts() - a.ts());
    }

    /**
     * An analog pen's Average, as Ignition's own historians average an analog tag: every bucket
     * on the line through the samples. A bucket without samples gets the line at {@code at}, as
     * {@link #fillLinear} gives it. A bucket with samples gets the time-weighted average of the
     * line through the sample before it, its own samples and the sample after it
     * ({@link #averageOnLine}), where Factry's twa holds each value up to the next sample.
     *
     * <p>The samples: one raw read of the range (limit {@link #linearRawLimit} per status), the
     * samples before it, and after a past range the first after it up to now. When the range
     * holds more, the buckets with samples keep the twa and {@link #fillLinear} reads around the
     * empty ones, as before. A failed read keeps the twa throughout.
     *
     * @param column the twa per bucket, null where Bad; replaced in place
     */
    private void fillLinearAverage(String uuid, long[] at, boolean[] empty, long startMs, long rangeEndMs,
                                   long periodMs, List<BucketFill.Sample> before, Object[] column) {
        long nowMs = now.getAsLong();
        long endMs = Math.min(rangeEndMs, nowMs);
        boolean withSamples = false;
        for (int i = 0; i < column.length; i++) {
            withSamples |= column[i] != null && !empty[i];
        }
        List<BucketFill.Sample> samples = null;
        if (withSamples) {
            try {
                samples = rawSamples(uuid, startMs, endMs);
                if (samples != null) {
                    samples.addAll(before != null ? before : samplesBefore(uuid, startMs));
                    if (rangeEndMs < nowMs) {
                        samples.addAll(edgeSamples(uuid, rangeEndMs, nowMs, false));
                    }
                }
            } catch (RuntimeException e) {
                if (!linearReadFailureLogged) {
                    linearReadFailureLogged = true;
                    logger.debug("Could not read the samples of " + uuid
                            + "; its Average holds the value between samples instead (logged once)", e);
                }
                return;
            }
        }
        if (samples == null) {
            fillLinear(uuid, at, empty, startMs, rangeEndMs, periodMs, before, new Object[][]{column});
            return;
        }
        samples.sort(Comparator.comparingLong(BucketFill.Sample::ts));
        int first = 0;
        for (int i = 0; i < column.length; i++) {
            long b = startMs + i * periodMs;
            if (column[i] == null || b >= endMs) {
                continue;
            }
            long bucketEnd = Math.min(b + periodMs, endMs);
            while (first < samples.size() && samples.get(first).ts() < b) {
                first++;
            }
            int after = first;
            while (after < samples.size() && samples.get(after).ts() < bucketEnd) {
                after++;
            }
            BucketFill.Sample previous = first > 0 ? samples.get(first - 1) : null;
            BucketFill.Sample next = after < samples.size() ? samples.get(after) : null;
            Double v = empty[i] ? lineAt(at[i], previous, next)
                    : averageOnLine(b, bucketEnd, previous, samples.subList(first, after), next);
            if (v != null) {
                column[i] = v;
            }
        }
    }

    /**
     * The time-weighted average over [{@code from}, {@code to}) of the line through
     * {@code previous}, {@code in} and {@code next}, any of which may be missing. Before the
     * first sample there is no value, as in Factry's twa, and after the last one its value holds.
     * Null when one of them is not a Good number (the twa holds the last Good value through Bad
     * time, as before), or when no line crosses the bucket (the twa is then already right).
     */
    static Double averageOnLine(long from, long to, BucketFill.Sample previous, List<BucketFill.Sample> in,
                                BucketFill.Sample next) {
        List<BucketFill.Sample> points = new ArrayList<>();
        if (previous != null) {
            points.add(previous);
        }
        points.addAll(in);
        if (next != null) {
            points.add(next);
        }
        for (BucketFill.Sample s : points) {
            if (!s.good() || !(s.value() instanceof Number)) {
                return null;
            }
        }
        double sum = 0;
        long covered = 0;
        boolean line = false;
        for (int k = 0; k < points.size(); k++) {
            BucketFill.Sample a = points.get(k);
            BucketFill.Sample b = k + 1 < points.size() ? points.get(k + 1) : null;
            long segmentStart = Math.max(a.ts(), from);
            long segmentEnd = b == null ? to : Math.min(b.ts(), to);
            if (segmentEnd <= segmentStart) {
                continue;
            }
            if (b == null) {
                sum += ((Number) a.value()).doubleValue() * (segmentEnd - segmentStart);
            } else {
                sum += (lineAt(segmentStart, a, b) + lineAt(segmentEnd, a, b)) / 2 * (segmentEnd - segmentStart);
                line = true;
            }
            covered += segmentEnd - segmentStart;
        }
        return line ? sum / covered : null;
    }

    /** The raw samples in [from, to), of every status; null when one status has {@link #linearRawLimit} or more. */
    private List<BucketFill.Sample> rawSamples(String uuid, long fromMs, long toMs) {
        QueryTimeseriesResponse reply = grpcClient.queryTimeseries(withRange(QueryTimeseriesRequest.newBuilder()
                .addMeasurementUUIDs(uuid).addGroupBy("status").setLimit(linearRawLimit), fromMs, toMs).build());
        List<BucketFill.Sample> samples = new ArrayList<>();
        for (Series series : reply.getSeriesList()) {
            if (series.getDataPointsCount() >= linearRawLimit) {
                return null;
            }
            boolean isGood = isGoodStatus(seriesStatus(series));
            for (SeriesPoint pt : series.getDataPointsList()) {
                samples.add(new BucketFill.Sample(pt.getTimestamp(), protoValueToJava(pt.getValue()), isGood));
            }
        }
        return samples;
    }
    /**
     * Whether a bucket's value is right. With several Good statuses in one bucket ("Good",
     * "GoodLocalOverride"; only data from other collectors has them), Factry aggregates each on
     * its own: min, max, sum and count combine exactly, a mean, spread, variance or standard
     * deviation does not, and LastValue is exact only once the latest Good sample was read.
     */
    private static boolean exact(String function, BucketFill.Bucket bucket, BucketFill.Status status) {
        if (bucket.kind() != BucketFill.Kind.GOOD_SAMPLES) {
            return true;
        }
        return switch (function) {
            case "last" -> bucket.exact();
            case "min", "max", "sum", "count" -> true;
            default -> status == null || status.goodSeries <= 1;
        };
    }

    /**
     * What an empty bucket of a tag holding a Good value gets, as Ignition's own aggregates
     * answer for a block without samples: the value itself, a spread of 0, and no sum, variance
     * or standard deviation (null, so a Bad point).
     */
    private static Object heldValue(String function, Object held) {
        return switch (function) {
            case "spread" -> 0.0;
            case "sum", "variance", "stddev" -> null;
            // Factry's mean of a Boolean is a number (the fraction true), so hold it as one.
            case "mean" -> held instanceof Boolean b ? (b ? 1.0 : 0.0) : held;
            default -> held;
        };
    }

    /**
     * The aggregate over the Good samples per bucket, from a reply grouped by status. Bad and
     * Uncertain series are left out so they don't blend into the value. A bucket with several
     * Good statuses ("Good", "GoodLocalOverride", ...) gets one value: the smallest minimum, the
     * largest maximum, the summed sum or count, else the value of one of them.
     */
    private static Map<Long, Object> goodAggregate(String function, QueryTimeseriesResponse reply) {
        Map<Long, Object> out = new HashMap<>();
        for (Series series : reply.getSeriesList()) {
            if (!isGoodStatus(seriesStatus(series))) {
                continue;
            }
            for (SeriesPoint pt : series.getDataPointsList()) {
                Object value = protoValueToJava(pt.getValue());
                // Factry answers some buckets without a value (stddev of one sample): no value
                // there, so the bucket is Bad.
                if (value != null) {
                    out.merge(pt.getTimestamp(), value, (a, b) -> combine(function, a, b));
                }
            }
        }
        return out;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Object combine(String function, Object a, Object b) {
        if (a instanceof Number x && b instanceof Number y) {
            return switch (function) {
                case "min" -> Math.min(x.doubleValue(), y.doubleValue());
                case "max" -> Math.max(x.doubleValue(), y.doubleValue());
                case "sum", "count" -> x.doubleValue() + y.doubleValue();
                default -> a;
            };
        }
        if (a instanceof Comparable x && b != null && a.getClass() == b.getClass()) {
            return switch (function) {
                case "min" -> x.compareTo(b) <= 0 ? a : b;
                case "max" -> x.compareTo(b) >= 0 ? a : b;
                default -> a;
            };
        }
        return a;
    }

    /** The last sample of each status before {@code ts}. */
    private List<BucketFill.Sample> samplesBefore(String uuid, long ts) {
        return samplesBefore(uuid, -1, ts);
    }

    /** The same for an array element: that {@code element} of each stored list. */
    private List<BucketFill.Sample> samplesBefore(String uuid, int element, long ts) {
        List<BucketFill.Sample> out = new ArrayList<>();
        for (Series series : grpcClient.queryTimeseries(sampleBeforeRequest(uuid, ts)).getSeriesList()) {
            boolean isGood = isGoodStatus(seriesStatus(series));
            for (SeriesPoint pt : series.getDataPointsList()) {
                out.add(new BucketFill.Sample(pt.getTimestamp(), storedValue(pt.getValue(), element), isGood));
            }
        }
        return out;
    }

    static String toFactryAggregateFunction(String name) {
        switch (name) {
            case "Average":
                return TIME_WEIGHTED_AVERAGE;
            case "SimpleAverage":
                return "mean";
            case "Minimum":
                return "min";
            case "Maximum":
                return "max";
            case "Sum":
                return "sum";
            case "Count":
                return "count";
            case "LastValue":
                return "last";
            case "Range":
                return "spread";
            case "Variance":
                return "variance";
            case "StdDev":
                return "stddev";
            default:
                return "mean";
        }
    }

    /**
     * Convert a TimeWindow to a Go-style duration string (e.g. "2h30m", "45s", "600ms").
     * Factry uses Go's time.ParseDuration() which does not accept ISO 8601.
     */
    static String timeWindowToPeriod(TimeWindow tw) {
        // Work in milliseconds: Ignition asks for sub-second windows (e.g. 600 ms) when a
        // trend is zoomed in, and rounding them to whole seconds widens every bucket.
        // TimeWindow.toMillis() throws for any unit but MILLIS, and toDuration() throws for
        // date units (days and longer), so pick the conversion by unit.
        long totalMillis = tw.unit().isTimeBased()
                ? tw.toDuration().toMillis()
                : tw.toSeconds() * 1000;
        // TimeWindow refuses sizes below 1, so this can't happen today. Fail rather than send a
        // made-up period: a silent 1 minute was the original bug, and "0s" crashes Factry.
        if (totalMillis <= 0) {
            throw new IllegalArgumentException("Time window shorter than 1 ms: " + tw);
        }

        StringBuilder sb = new StringBuilder();
        long hours = totalMillis / 3_600_000;
        long minutes = (totalMillis % 3_600_000) / 60_000;
        long seconds = (totalMillis % 60_000) / 1000;
        long millis = totalMillis % 1000;

        if (hours > 0) sb.append(hours).append("h");
        if (minutes > 0) sb.append(minutes).append("m");
        if (seconds > 0) sb.append(seconds).append("s");
        if (millis > 0) sb.append(millis).append("ms");

        return sb.toString();
    }

    private static final java.util.regex.Pattern DURATION = java.util.regex.Pattern.compile("(\\d+)(ms|h|m|s)");

    /** The length of a period from {@link #timeWindowToPeriod} ("1h", "1m30s", "600ms"), in ms. */
    static long periodMillis(String period) {
        java.util.regex.Matcher m = DURATION.matcher(period);
        long total = 0;
        while (m.find()) {
            long n = Long.parseLong(m.group(1));
            total += switch (m.group(2)) {
                case "h" -> n * 3_600_000;
                case "m" -> n * 60_000;
                case "s" -> n * 1000;
                default -> n;
            };
        }
        if (total <= 0) {
            throw new IllegalArgumentException("Not a period: " + period);
        }
        return total;
    }

    @Override
    protected Optional<? extends HistoricalNode> lookupNode(QualifiedPath path) {
        logger.debug("Looking up node: " + path);
        String tagPath = toStoredTagPath(path);
        return findNode(tagPath, path);
    }

    @Override
    protected Map<QualifiedPath, ? extends HistoricalNode> queryForHistoricalNodes(
        Set<QualifiedPath> paths,
        TimeRange timeRange
    ) {
        logger.debug("Query for historical nodes: " + paths.size() + " paths");
        Map<QualifiedPath, HistoricalNode> result = new HashMap<>();
        for (QualifiedPath path : paths) {
            String tagPath = toStoredTagPath(path);
            findNode(tagPath, path).ifPresent(node -> result.put(path, node));
        }
        return result;
    }

    @Override
    protected boolean isEngineUnavailable() {
        return false;
    }

    private Optional<FactryRecord> findNode(String tagPath, QualifiedPath path) {
        // Try measurement: the cache first, for the tag and for the array it may be an element
        // of; then Factry.
        Optional<FactryRecord> node = measurementNode(tagPath, path, false);
        if (node.isEmpty()) {
            node = measurementNode(tagPath, path, true);
        }
        if (node.isPresent()) {
            return node;
        }

        // Try asset
        Asset a = measurementCache.getAssetByName(tagPath);
        if (a != null) {
            Instant createdTime = a.hasCreatedAt()
                    ? Instant.ofEpochSecond(a.getCreatedAt().getSeconds(), a.getCreatedAt().getNanos())
                    : Instant.EPOCH;
            return Optional.of(new FactryRecord(a.getUuid(), path, "number", createdTime));
        }

        return Optional.empty();
    }

    /** The tag's Ignition data type: from the metadata this gateway has, else the measurement's setting. */
    private String ignitionDataType(String tagPath, Measurement m) {
        return measurementCache.tagProperty(tagPath, m, settings.getCollectorUUID(),
                MeasurementCache.IGNITION_DATA_TYPE, MeasurementCache.IGNITION_DATA_TYPE_SETTING);
    }

    /**
     * The tag's Deadband Style: from the metadata, which is current on the gateway that
     * historizes the tag, else the measurement's setting, for other gateways and before the
     * metadata arrives.
     */
    private String deadbandStyle(String tagPath, Measurement m) {
        return measurementCache.tagProperty(tagPath, m, settings.getCollectorUUID(),
                MeasurementCache.DEADBAND_STYLE, MeasurementCache.DEADBAND_STYLE_SETTING);
    }

    /**
     * Tells Ignition each tag's Deadband Style, as Core's historian does, so the aggregates
     * Ignition computes itself from raw points hold a discrete tag instead of interpolating it.
     */
    @Override
    protected Optional<PropertySet> getProcessorProperties(HistoricalNode node) {
        Optional<PropertySet> properties = super.getProcessorProperties(node);
        if (node instanceof FactryRecord r && r.deadbandStyle().isPresent()) {
            PropertySet set = properties.orElseGet(BasicPropertySet::new);
            set.set(TagHistoryProps.HistoricalDeadbandStyle, r.deadbandStyle().get());
            return Optional.of(set);
        }
        return properties;
    }

    /**
     * How a pen fills buckets without samples: as the query asks, else (FillMode.DERIVED, which
     * the charts and queryTagHistory send) by the tag, as Ignition's own historians do. Only
     * LINEAR changes what the module returns; every other mode holds as before.
     */
    static FillMode fillMode(AggregatedQueryKey key, HistoricalNode node) {
        FillMode asked = key.fillMode();
        if (node instanceof FactryRecord r) {
            DataType type = r.dataType().orElse(null);
            if (type == DataType.String || type == DataType.Boolean || type == DataType.DateTime) {
                return FillMode.PREV;
            }
            if (asked == null || asked == FillMode.DERIVED) {
                return r.derivedFill();
            }
        }
        return asked == null || asked == FillMode.DERIVED ? FillMode.PREV : asked;
    }

    /**
     * The node of a cached measurement, or of one element of an array measurement: Ignition
     * historizes {@code Arr[2]} as its own path, PointWriter stores it in the list of measurement
     * {@code Arr}. A measurement whose own name ends in {@code [i]} still wins. With
     * {@code lookUp}, a name the cache does not have is looked up in Factry
     * ({@link MeasurementCache#findForRead}); without, only the cache is read.
     */
    private Optional<FactryRecord> measurementNode(String tagPath, QualifiedPath path, boolean lookUp) {
        Measurement m = lookUp ? measurementCache.findForRead(tagPath, grpcClient)
                : measurementCache.cachedForRead(tagPath);
        if (m != null) {
            return Optional.of(new FactryRecord(m.getUuid(), -1, path, m.getDatatype(),
                    ignitionDataType(tagPath, m), deadbandStyle(tagPath, m), createdTime(m)));
        }
        ArrayPointMerger.ArrayRef ref = ArrayPointMerger.parseArrayPath(tagPath);
        Measurement base = ref == null ? null : lookUp
                ? measurementCache.findForRead(ref.basePath, grpcClient)
                : measurementCache.cachedForRead(ref.basePath);
        if (base != null && base.getDatatype().startsWith("[]")) {
            String ignitionType = ignitionDataType(ref.basePath, base);
            return Optional.of(new FactryRecord(base.getUuid(), ref.index, path, base.getDatatype().substring(2),
                    ignitionType != null ? ignitionType.replaceFirst("Array$", "") : null,
                    deadbandStyle(ref.basePath, base), createdTime(base)));
        }
        return Optional.empty();
    }

    private static Instant createdTime(Measurement m) {
        return m.hasCreatedAt()
                ? Instant.ofEpochSecond(m.getCreatedAt().getSeconds(), m.getCreatedAt().getNanos())
                : Instant.EPOCH;
    }

    /** The Factry UUID a resolved query key reads from, or null when the key did not resolve. */
    private static String measurementUUID(HistoricalNode node) {
        return node instanceof FactryRecord r ? r.measurementUUID() : null;
    }

    private static int element(HistoricalNode node) {
        return node instanceof FactryRecord r ? r.element() : -1;
    }

    /**
     * The quality of the base path of an array tag. Ignition historizes the elements, not the
     * array, and a whole list has no place in one column; read as a value it was 0.0, Good.
     */
    private static QualityCode wholeArray(String tagPath) {
        return QualityCode.Bad_Unsupported.derive("'" + tagPath + "' is an array tag: query its elements,"
                + " such as '" + tagPath + "[0]'");
    }

    void updateSettings(FactryHistorianSettings newSettings) {
        this.settings = newSettings;
    }

    private String toStoredTagPath(QualifiedPath path) {
        String pathStr = path.toString();
        String stored = TagPathUtil.queryPathToStoredPath(pathStr);
        // Another Site's node id names its database first; the delimiter applies to the name only.
        String database = TagPathUtil.database(stored);
        String name = TagPathUtil.withoutDatabase(stored);
        if (TagPathUtil.isAssetQueryPath(pathStr)) {
            // Asset property tags carry the measurement's real name (real '/');
            // never apply the tag-path delimiter reverse to them.
            name = TagPathUtil.restoreFractionSlash(name);
        } else {
            name = TagPathUtil.fromBrowseName(name, settings.getDelimiter());
        }
        return database != null ? TagPathUtil.qualify(database, name) : name;
    }

    static QualityCode statusToQuality(String status) {
        // Factry status values are level names with optional subtype suffixes
        // (e.g. "BadFactryInvalidDataForDatatype", "UncertainInitialValue"). Match by PREFIX so
        // subtypes don't silently fall through to Good.
        if (status == null || status.isEmpty()) {
            return QualityCode.Good;
        }
        if (status.startsWith("Uncertain")) {
            return QualityCode.Uncertain;
        }
        if (status.startsWith("Bad") || status.startsWith("Error")) {
            return QualityCode.Bad;
        }
        return QualityCode.Good;
    }

    /** The per-series status tag from a {@code groupBy=["status"]} query, or "" if absent. */
    private static String seriesStatus(Series series) {
        var stv = series.getTags().getFieldsMap().get("status");
        return stv != null ? stv.getStringValue() : "";
    }

    /** A status that maps to Good quality (Good level, or an untagged series). */
    private static boolean isGoodStatus(String status) {
        return statusToQuality(status) == QualityCode.Good;
    }

    /**
     * Aggregates of a String tag: Factry 8.2.3 refuses every other aggregate of a string
     * measurement (checked live), so those read Bad_Unsupported, like a Sum of dates.
     */
    private static final Set<String> STRING_AGGREGATES = Set.of("LastValue", "Count");

    /**
     * Aggregates of an array element. Factry stores an array tag as one measurement holding a list
     * per row, and aggregates it only with first, last and count; it refuses every other
     * aggregate, twa included (checked live on 8.2.3). Count counts stored rows, and a row is
     * written whenever any element changes.
     */
    private static final Set<String> ARRAY_AGGREGATES = Set.of("LastValue", "Count");

    /**
     * The aggregates of a DateTime tag. Factry keeps dates as epoch milliseconds, so their
     * minimum, maximum, last value and averages are dates too, and Count is a count. Sum, Range,
     * Variance and StdDev of dates are not dates.
     */
    private static final Set<String> DATE_AGGREGATES = Set.of(
            "Average", "SimpleAverage", "MinMax", "Minimum", "Maximum", "LastValue", "Count");

    /**
     * The Java value of a stored value. For an array element ({@code element >= 0}) that element of
     * the stored list, or null when the list is shorter.
     */
    static Object storedValue(com.google.protobuf.Value value, int element) {
        if (element < 0) {
            return protoValueToJava(value);
        }
        return value.getKindCase() == com.google.protobuf.Value.KindCase.LIST_VALUE
                && element < value.getListValue().getValuesCount()
                ? protoValueToJava(value.getListValue().getValues(element)) : null;
    }

    static Object protoValueToJava(com.google.protobuf.Value value) {
        if (value == null) {
            return null;
        }
        switch (value.getKindCase()) {
            case BOOL_VALUE:
                return value.getBoolValue();
            case NUMBER_VALUE:
                return value.getNumberValue();
            case STRING_VALUE:
                return value.getStringValue();
            default:
                return null;
        }
    }
}
