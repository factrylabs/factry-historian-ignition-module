# Design

A guided tour through the Factry Historian architecture, class overview, detailed class infos. 

# Terminology:

  - JVM - Java Virtual Machine or Java engine, this is the runner
  - Java and Kotlin compiled to bytecode. This is a platform independent small instruction set code(~200 opcodes) to run in the JVM, it is in the file .class 
  - extensions:
       *.java - java code
       *.kts - kotlin code
       *.class - bytecode  
  - Gradle - Gradle Build Tool is a build automation tool (language idependent for example Java, C/C++, and JavaScript)
             Ignition official tool
  - JIT - compiler inside the JVM
  - JRE - JVM + standard libraries
  - JDK - JRE + dev tools for development
  - Jython -> it is a python syntax code, but it compiles to bytecode as well
  
---

## 1. Project Structure

### Gradle Setup

| File | Purpose |
|------|---------|
| `settings.gradle` | Declares the `:gateway` subproject, configures Inductive Automation Maven repositories |
| `build.gradle.kts` (root) | Module packaging: name, ID, version, scope mappings, hook registrations, module dependencies, signing. Also defines deploy tasks (`copy`, `restart`) |
| `gateway/build.gradle.kts` | Gateway dependencies (Ignition SDK, Historian API, gRPC/protobuf), protobuf compilation, unit test and integration test source sets |

### Key Gradle Commands

```bash
./gradlew clean build          # Build the .modl file
./gradlew test                 # Unit tests
./gradlew integrationTest      # Integration tests (requires running infrastructure)
./gradlew copy                 # Copy .modl to Ignition modules dir
./gradlew restart              # Copy + restart Ignition container
./gradlew printVersion         # Print current version string
```

### Folder Structure

```
factry-historian-module/
├── gateway/src/main/java/     # All historian logic lives here
├── gateway/src/main/proto/    # (generated from proto/)
├── gateway/src/test/java/     # Unit tests
├── gateway/src/integrationTest/java/  # Integration tests
├── proto/historian/            # Protobuf definitions (shared with Factry)
├── ignition/data/              # Docker-mounted Ignition data (WebDev scripts)
├── script/                     # Utility scripts (scan.sh)
└── docs/                       # Documentation
```







### Scope Architecture

Ignition modules have scopes that determine where code runs:

| Subproject | Scope | Runs in |
|------------|-------|---------|
| `:gateway` | G | Gateway only |

All historian logic (gRPC, storage, queries) is gateway-scoped.

### Class Overview

![Class Diagram](class_diagram.excalidraw.svg)


### Statistics


```bash
  ┌────────────────────────────────────┬───────┐
  │                File                │ Lines │
  ├────────────────────────────────────┼───────┤
  │ FactryQueryEngine.java             │ 705   │
  ├────────────────────────────────────┼───────┤
  │ FactryHistoryProvider.java         │ 304   │
  ├────────────────────────────────────┼───────┤
  │ TagPathUtil.java                   │ 239   │
  ├────────────────────────────────────┼───────┤
  │ FactryGrpcClient.java              │ 235   │
  ├────────────────────────────────────┼───────┤
  │ FactryStorageEngine.java           │ 219   │
  ├────────────────────────────────────┼───────┤
  │ MeasurementCache.java              │ 205   │
  ├────────────────────────────────────┼───────┤
  │ FactryHistorianSettings.java       │ 174   │
  ├────────────────────────────────────┼───────┤
  │ FactryHistorianExtensionPoint.java │ 152   │
  ├────────────────────────────────────┼───────┤
  │ HistorianMetrics.java              │ 118   │
  ├────────────────────────────────────┼───────┤
  │ FactryHistorianConfig.java         │  85   │
  ├────────────────────────────────────┼───────┤
  │ JwtTokenParser.java                │  83   │
  ├────────────────────────────────────┼───────┤
  │ FactryRecord.java                  │  64   │
  ├────────────────────────────────────┼───────┤
  │ FactryHistorianGatewayHook.java    │  61   │
  ├────────────────────────────────────┼───────┤
  │ ModuleProperties.java              │  58   │
  ├────────────────────────────────────┼───────┤
  │ FactryHistorianModule.java         │  23   │
  ├────────────────────────────────────┼───────┤
  │ Total (15 files)                   │ 2,725 │
  └────────────────────────────────────┴───────┘
```

## 2. Gateway — Adapter

These classes handle communication with Factry Historian over gRPC.

### `FactryGrpcClient.java`

**Location:** `gateway/src/main/java/.../gateway/FactryGrpcClient.java`

The single point of contact with Factry. Wraps a gRPC `ManagedChannel` and exposes typed methods:

| Method | Proto RPC | Purpose |
|--------|-----------|---------|
| `createPoints(Points)` | `CreatePoints` | Write time-series data |
| `getMeasurements(MeasurementRequest)` | `GetMeasurements` | List all measurements |
| `createMeasurements(CreateMeasurementsRequest)` | `CreateMeasurements` | Auto-onboard new measurements |
| `queryTimeseries(QueryTimeseriesRequest)` | `QueryTimeseries` | Read raw or aggregated data |
| `getAssets()` | `GetAssets` | List all assets |
| `testConnection()` | `GetCollector` (5 s deadline) | Connection and token check; not `GetMeasurements`, which is too slow on large sites |

**Key design points:**
- **TLS modes**: plain text, TLS with bundled CA cert, TLS with insecure trust (skip verification), fallback to system trust store
- **Token stays out of the log**: Netty's frame logger `io.grpc.netty.shaded.io.grpc.netty.NettyClientHandler` writes every header at DEBUG, the token included. The client gives it its own INFO level before every call, so DEBUG on `io.grpc`, root or any level between does not reach it, also after a logback reload. That is why the Logs page shows INFO on this logger. Never set that exact logger to DEBUG on a production gateway.
- **Frame logger side effects**: the logger is shared, so every module that bundles grpc-netty-shaded loses its frame DEBUG too, and the INFO level stays after this module is uninstalled, until logback reloads its configuration or the gateway restarts.
- **Connection tracking**: `connected` flag set to `false` on `createPoints()` failure, checked by `StorageEngine.isEngineUnavailable()` so S&F can buffer without hitting the network
- **Deadlines**: every call has one, so a Factry that never answers cannot hang the module: 3 s for writes, 120 s for history queries, each cache refresh page and the asset fetches, 10 s for the other calls (configurable via `ModuleProperties`). The connection test has a fixed 5 s
- **Auth headers**: every call includes `collectoruuid` + `authorization: Bearer <token>` metadata
- **Read/write lock**: prevents race conditions during `reconfigure()` — old channel is shut down and replaced atomically. `reconfigure()` and `shutdown()` wait at most 3 s for running calls, then cancel them
- **Reconfiguration**: `handleSettingsChange()` calls `reconfigure()` to swap the channel without restarting the module
- **Dead connections**: no keepalive pings, because Factry closes a connection that pings without a call running (`too_many_pings`). When `testConnection()` times out, the channel drops its connection with `enterIdle()` so the next call opens a new one

### `MeasurementCache.java`

**Location:** `gateway/src/main/java/.../gateway/MeasurementCache.java`

In-memory cache of Factry measurements and assets. Both the storage engine and query engine depend on this.

- `tagPathToUUID` — maps stored tag path (e.g., `Ignition-abc:[default]Temperature`) to Factry UUID
- `uuidToMeasurement` — maps UUID to full `Measurement` proto object
- `refresh(grpcClient)` — fetches all measurements from Factry, replaces the maps. Only keeps measurements with `status=Active`
- `getOrCreateUUID(tagPath, grpcClient, value)` — cache lookup with auto-creation: on miss, creates the measurement in Factry, polls until visible, returns UUID. Includes concurrent creation prevention (`pendingCreations` set) and data type detection from the value
- `evictByUUID(uuid)` — removes a measurement so it gets re-created on next write (used when Factry rejects points for deleted measurements)

**Refreshed every 30 seconds** by `FactryHistoryProvider`'s scheduled executor.

### `proto/historian/historian.proto`

**Location:** `proto/historian/historian.proto`

The protobuf contract shared with Factry. Compiled by the `protobuf` Gradle plugin into Java stubs under `gateway/build/generated/source/proto/`. Key messages: `Point`, `Measurement`, `Asset`, `Series`, `QueryTimeseriesRequest/Response`.

---

## 3. Gateway — Configuration

### `FactryHistorianConfig.java`

**Location:** `gateway/src/main/java/.../gateway/FactryHistorianConfig.java`

A Java `record` that defines the **Gateway UI form** for creating/editing a historian profile. Uses Ignition's annotation-based form system:

| Field | Category | Type | Default |
|-------|----------|------|---------|
| `token` | Connection | textarea | *(empty)* |
| `useTls` | Connection | checkbox | `true` |
| `skipTlsVerification` | Connection | checkbox | `false` |
| `batchSize` | Advanced | number | `100` |
| `batchIntervalMs` | Advanced | number | `5000` |
| `debugLogging` | Advanced | checkbox | `false` |
| `storeAndForwardEngine` | Advanced | text | *(empty)* |

The `toSettings()` / `fromSettings()` methods convert between the UI record and the internal `FactryHistorianSettings` object.

**Note:** The token is the only required connection field. Host, port, and collector UUID are extracted from the JWT automatically.

### `FactryHistorianSettings.java`

**Location:** `gateway/src/main/java/.../gateway/FactryHistorianSettings.java`

Internal settings object implementing `HistorianSettings`. Holds all configuration plus derived fields:

- `applyTokenDefaults(token)` — parses the JWT to extract `grpcHost`, `grpcPort`, `collectorUUID`
- `validate()` — checks that collector ID, host, port (1-65535), batch size (>0), batch interval (>0) are valid

This is what the engines and gRPC client receive. The separation from `FactryHistorianConfig` allows internal fields (like parsed JWT claims) that aren't shown in the UI.

---

## 4. Gateway — Utilities

### `JwtTokenParser.java`

**Location:** `gateway/src/main/java/.../gateway/JwtTokenParser.java`

Parses the Factry collector JWT token **without signature verification** (the module trusts the token, Factry validates it server-side). Extracts:
- `uuid` — collector UUID
- `aud` — gRPC host
- `grpc-port` — gRPC port

Used by `FactryHistorianSettings.applyTokenDefaults()`.

### `TagPathUtil.java`

**Location:** `gateway/src/main/java/.../gateway/TagPathUtil.java`

Converts between two tag path formats:

| Format | Example | Used by |
|--------|---------|---------|
| Stored (measurement name) | `Ignition-abc:[default]Folder/Tag` | Factry, MeasurementCache |
| Display (UI/query) | `Ignition-abc/default/Folder/Tag` | Ignition tag browser, Power Chart |

Key methods:
- `qualifiedPathToStoredPath(String)` — converts Ignition's `QualifiedPath` string to stored format. Handles multiple input formats: direct queries (`/sys:X:/prov:Y:/tag:Z`), browse-originated paths (`/tag:X/Y/Z`), folder-based paths, and category prefixes (`Measurements/...`, `Assets/...`)
- `storedPathToDisplayPath(String)` — reverse: stored format back to display format for browse tree rendering
- `buildStoredPath(sys, prov, tag)` — the core formula: `sys + ":[" + prov + "]" + tag`

Has comprehensive unit tests in `TagPathUtilTest.java`.

### `FactryRecord.java`

**Location:** `gateway/src/main/java/.../gateway/FactryRecord.java`

Implements `HistoricalNode` — the Ignition SDK's representation of a browsable tag node. Created by the query engine's browse logic. Maps Factry data types to Ignition `DataType`:
- `"boolean"` → `DataType.Boolean`
- `"number"` → `DataType.Float8`
- `"string"` → `DataType.String`

It also carries the tag's Ignition data type and Deadband Style, when known, to pick how empty buckets are filled (`derivedFill`, see **Fill per Deadband Style** under `FactryQueryEngine.java`).

### `ModuleProperties.java`

**Location:** `gateway/src/main/java/.../gateway/ModuleProperties.java`

Loads tuning values from `factry-historian.properties` (bundled in the .modl). These are not exposed in the UI — they're for operational tuning:

| Property | Default | Controls |
|----------|---------|----------|
| `grpc.write.deadline.seconds` | 3 | Timeout on `createPoints()` calls |
| `status.cache.ms` | 30000 | How often the connection check runs; it pauses S&F while Factry is unreachable and resumes it when it is back |
| `measurement.cache.refresh.seconds` | 30 | How often to reload measurements from Factry |
| `grpc.read.deadline.seconds` | 120 | Timeout on history queries, on each page of the measurement cache refresh, and on the asset and asset property fetches |
| `grpc.call.deadline.seconds` | 10 | Timeout on the other calls: GetMeasurements, collectors, collector registration, health, collector state, statistics |
| `grpc.shutdown.grace.seconds` | 3 | How long a settings save or shutdown waits for running calls before it cancels them |
| `statistics.interval.seconds` | 60 | How often the module reports its collector statistics to Factry; Factry's own collectors report once a minute. 0 switches reporting off; 1 to 9 are taken as 10 |

---

## 5. Gateway — Logic

### `FactryStorageEngine.java`

**Location:** `gateway/src/main/java/.../gateway/FactryStorageEngine.java`

Extends `AbstractStorageEngine`. Receives data points from Ignition's tag system and writes them to Factry.

**`doStoreAtomic(points)`** — the main method, called by Ignition (or S&F bridge):
1. Iterates over `AtomicPoint` list
2. Converts each point's `QualifiedPath` to stored tag path via `TagPathUtil`
3. Looks up (or auto-creates) the measurement UUID via `MeasurementCache`
4. Converts value to protobuf `Value` (Boolean, Number, String)
5. Maps Ignition `QualityCode` to status string ("Good", "Uncertain", "Bad")
6. Sends `CreatePoints` gRPC call
7. On failure: distinguishes connection errors (UNAVAILABLE, DEADLINE_EXCEEDED) from server rejections. On rejection, evicts the measurement UUID and retries once (handles deleted measurements)

**`isEngineUnavailable()`** — returns `true` when the gRPC connection is down. This is how S&F knows to buffer instead of attempting writes.

**`doStoreMetadata()`**: caches each tag's metadata in `MeasurementCache`; it asks Factry nothing by itself. Metadata without a Deadband Style counts as Auto: with Include Metadata on, Ignition can leave a style at its default out. When the module creates a measurement for the tag, its description, engineering units and limits (the `Config` attributes) and the settings `ignitionDataType` (the tag's Ignition data type) and `ignitionDeadbandStyle` (its History Deadband Style, stored as the concrete mode as the SQL historian does: Auto becomes Analog_Compressed for a Float and Discrete otherwise) come from this cache. The cache keeps the metadata after the create, until `applySourceChanges()` drops it for a tag that Ignition retired or renamed; measurements in Factry are left alone.

**`doStoreSourceChange()`** — no-op.

### `FactryQueryEngine.java`

**Location:** `gateway/src/main/java/.../gateway/FactryQueryEngine.java`

Extends `AbstractQueryEngine`. Handles all data retrieval from Factry.

**`doQueryRaw(options, processor)`**:
1. Maps each `RawQueryKey` to stored tag path → measurement UUID (via `lookupUUID`)
2. `lookupUUID` checks cache, then refreshes from Factry on miss
3. Builds `QueryTimeseriesRequest` with measurement UUIDs and time range
4. Iterates response `Series` → `SeriesPoint`, converts protobuf values to Java, creates `AtomicPoint` objects, feeds them to the `RawPointProcessor`

**`doQueryAggregated(options, processor)`**:
- Same pattern but adds aggregation function and interval to the request
- Supports 11 aggregation types mapped to Factry function names:

| Ignition | Factry |
|----------|--------|
| Average | `twa` with fill `previous`, Good samples only (see below) |
| SimpleAverage | `mean` |
| Minimum | `min` |
| Maximum | `max` |
| Sum | `sum` |
| Count | `count` |
| LastValue | `last` |
| Range | `spread` |
| Variance | `variance` |
| StdDev | `stddev` |
| MinMax | queries `min` and `max` separately, a pair per bucket |

**Average** is time-weighted, as Ignition's own: each value counts until the next sample, also a value from before the range. Factry's `twa` is only right with fill `previous`. It refuses group by, so a tag filter keeps the samples with status exactly `Good`: Bad values stay out, but the last Good value is held through Bad time, and Good sub-statuses are left out. The range stops at now. Every bucket gets a point: the buckets before the first Good sample and after now get a Bad point without a value. Boolean and String tags keep `mean`, as `twa` refuses them. One request per pen. An analog tag's buckets without samples lie on the straight line between the samples around them (see **Fill per Deadband Style**).

**Other aggregates (`BucketFill`)**: every aggregate except Count gives every bucket a point. Ignition fills a bucket without a point with a neighbouring value marked Good, so a Bad stretch, the time before the first sample and the empty buckets of a tag stored on change read a value that was never there (Good 7 at 10:00:05 and 8 at 10:00:45, LastValue in 10 s buckets, read `7, 8, 8, 8, 8, 8` instead of `7, 7, 7, 7, 8, 8`).
- Good samples in the bucket: Factry's aggregate over those samples, grouped by status with only the Good series kept. Several Good statuses in one bucket (`Good`, `GoodLocalOverride`; only data from other collectors has them) give one point: the smallest minimum, the largest maximum, the summed sum, the latest LastValue. SimpleAverage, Range, Variance and StdDev cannot be combined from per-status values, so such a bucket is marked Uncertain.
- No samples, and the status held from before is Good: the value held, as Ignition's own aggregates take the value at the block start. Range is 0 there; Sum, Variance and StdDev have no value (Bad). For an analog tag see **Fill per Deadband Style** below.
- Otherwise (only Bad or Uncertain samples, a status held that is not Good, before the first sample, and from now on): a Bad point without a value, not NaN, which the Power Chart's strict JSON refuses.
- Requests per pen: Factry's `last` per status says which statuses each bucket holds and the value held after it, plus the aggregate per status (two for MinMax, none for LastValue), so 2 or 3 instead of 1. The last sample before a bucket is read when the range starts with empty buckets, after a bucket holding several statuses when an empty bucket follows, and for LastValue in a bucket with several Good statuses: at most 10 such reads per pen. Past that such an empty bucket is Bad.

- Time window → Go duration conversion (e.g., `TimeWindow(2h30m)` → `"2h30m0s"`)

**Fill per Deadband Style**: Ignition's own historians fill a bucket without samples per the tag's History Deadband Style (`QueryUtils.ColumnMapping.getFillMode`): an analog tag on the straight line between its samples, a discrete one held. Holding every tag drew analog pens as a staircase that lags the SQL historian's line. Each pen gets one fill mode (`FactryQueryEngine.fillMode`, `FactryRecord.derivedFill`):
- The query's own fill mode, unless it is `DERIVED` (which the charts and `queryTagHistory` send). Only `LINEAR` changes what the module returns.
- String and Boolean tags hold. Else Discrete holds; Analog, `Analog_Deadband` and `Analog_Compressed` are linear; Auto or unknown is linear only for a Float type. A line is drawn only for a tag known to be analog.
- The style and type come from the metadata Ignition sends this gateway, when the measurement is the one this collector writes the tag to, else from the measurement settings `ignitionDeadbandStyle` and `ignitionDataType`.
- Average of an analog pen follows the line in every bucket, as Ignition's own historians average it. A bucket with samples averages the line through the sample before it, its own samples and the sample after it, where `twa` holds each value up to the next sample: before the first sample there is no value and after the last one the value holds, as in `twa`, and a bucket next to a sample that is not Good keeps `twa`. The samples come from one raw read of the range (limit 10,000 per status), the samples before it and the first after a past range, so at most 3 requests instead of the reads below. Over the limit the buckets with samples keep `twa` and the empty ones are read as below, one request more than without this read.
- Linear gives each empty bucket one value for every function, on the line from the last sample before its run of empty buckets to the first sample after it: at the bucket end (or now, or the range end), stamped at the bucket start, as Ignition does for an empty analog block; Average takes the line at the middle of the part averaged. Sum, Range, Variance, StdDev and Count are never interpolated. Both samples must be Good; toward now nothing is extrapolated.
- Requests per analog pen, on top of the above: with up to 4 runs of empty buckets two one-sample reads per run; with more, one raw read of the span (limit 10,000 per status), else one-sample reads for at most 10 runs, the rest hold; plus the first sample after a past range. Average also asks `last` per status, to know which buckets are empty. A failed read only costs the line (logged once at DEBUG).

**`doBrowse(browseContext, publisher)`**:
- Root level: publishes two category folders — "Measurements" and "Assets"
- Measurements: parses stored paths into hierarchical sys/prov/tag structure, publishes folders and leaf nodes
- Assets: splits asset names on "/" to build folder hierarchy
- Uses `BrowsePublisher` to emit folder and tag nodes

**`doQueryMetadata(options, processor)`**:
- Returns measurement metadata: data type, status, name, engineering specs (UOM, hi/lo limits)

**`lookupUUID(tagPath)`**:
- Cache hit → return
- Cache miss → `measurementCache.refresh()` → retry
- Checks both measurements and assets

---

## 6. Gateway — Integration

These classes plug the module into Ignition's extension point system.

### `FactryHistorianGatewayHook.java`

**Location:** `gateway/src/main/java/.../gateway/FactryHistorianGatewayHook.java`

The module's entry point. Extends `AbstractGatewayModuleHook`. Ignition instantiates this when the module loads.

- `setup()` — saves `GatewayContext`, registers resource bundles for localization
- `startup()` — no-op (historian instances are created on-demand by the extension point, not hardcoded)
- `shutdown()` — removes resource bundles
- `getExtensionPoints()` — returns the single `FactryHistorianExtensionPoint`
- `isFreeModule()` — returns `true` (no Ignition license check)

### `FactryHistorianExtensionPoint.java`

**Location:** `gateway/src/main/java/.../gateway/FactryHistorianExtensionPoint.java`

Extends `HistorianExtensionPoint<FactryHistorianSettings>`. Registers "Factry Historian" as a selectable historian type in **Config > Tags > History > Historians**.

- `settingsType()` — tells Ignition how to deserialize the config JSON → `FactryHistorianSettings.class`
- `defaultSettings()` — returns `Optional.empty()` intentionally. Returning defaults would cause the UI form to wipe the `config.profile.type` field (Ignition 8.3 bug workaround)
- `getWebUiComponent()` — builds the config form from `FactryHistorianConfig`'s annotated fields
- `createHistorianProvider()` — factory method called by Ignition on startup or when a user creates a new profile. Extracts settings, creates a `FactryHistoryProvider`

### `FactryHistoryProvider.java`

**Location:** `gateway/src/main/java/.../gateway/FactryHistoryProvider.java`

Extends `AbstractHistorian<FactryHistorianSettings>`. The orchestrator that ties everything together. Each historian profile in the gateway UI is one instance.

**Startup sequence (`onStartup()`)**:
1. Refresh measurement cache from Factry
2. Store and forward (always on; `ensureStoreAndForwardEngine()` creates the engine if it is missing):
   - Create `TagHistoryDataSinkBridge` (wraps StorageEngine for S&F)
   - Register sink with S&F manager
   - Force-initialize sink via reflection (workaround for Ignition 8.3.x issue where late-registered sinks stay stuck in "Storage Only")
   - Create `TagHistoryStorageEngineBridge` (routes writes through S&F instead of direct)
3. Start scheduled executor with recurring tasks:
   - Health update to Factry (every 30s): `Collecting`
   - Measurement cache refresh (every `measurement.cache.refresh.seconds`, 30 s by default)
   - Quarantine retry (every 30s, S&F only)
   - Connection check (every 30s): pauses the S&F sink while Factry is unreachable, resumes it when it is back
4. Start a second executor, with one thread, for the collector statistics to Factry (every 60s, `CreateStatistics`), see section 7. Not started when `statistics.interval.seconds` is 0

**`getStorageEngine()`** — returns the S&F bridge; the direct storage engine only if startup failed before the bridge was created

**`getStatus()`** — returns the result of the last scheduled connection check

**`handleSettingsChange()`** — reconfigures gRPC client, refreshes cache, updates engines. No restart needed.

**`handleNameChange()`** — returns `true` (no-op). Measurement names in Factry don't include the historian profile name.

**`retryQuarantinedData()`** — moves quarantined S&F records back to pending. Ignition never auto-retries quarantined data, but our failures are almost always transient connection issues.

---

## 7. Gateway — Observability

### `HistorianMetrics.java`

**Location:** `gateway/src/main/java/.../gateway/HistorianMetrics.java`

Thread-safe counters using `AtomicLong`. Tracks:

| Metric | Description |
|--------|-------------|
| Store ops / points / errors / elapsed ms | Write performance |
| Sent points, Good / not Good | Points in the `CreatePoints` calls Factry answered OK, by the status they were sent with |
| Raw query ops / rows / elapsed ms | Raw read performance |
| Agg query ops / rows / elapsed ms | Aggregated read performance |

`recordStore()`, `recordRawQuery()` and `recordAggregatedQuery()` are called by the engines after each operation. Only the sent-point counters are read, by `CollectorStatistics`; no code logs the others and they are not in the gateway's metric registry. The Historians and Store and Forward pages already show most of what they count.

### `CollectorStatistics.java`

Reports the collector's statistics to Factry with `CreateStatistics`, the call Factry's own collectors use. Factry stores them in its internal database (`_internal_factry`, measurement `statistics`, tagged with the collector's UUID, name, type `ignition` and module version), next to those of its own collectors. One row a minute, like Factry's OPC UA collector (checked against 2.6.0 on Factry v8.2.3), with that minute's counts, not running totals:

| Factry field | What the module sends |
|--------------|-----------------------|
| `points_sent` | Points in the `CreatePoints` calls Factry answered OK. A write that fails is not counted: when store and forward keeps it, it counts when Factry takes the retry |
| `good_points`, `bad_points` | The same points by the status they were sent with: Good, or any other (Bad, Uncertain). Together they are `points_sent` |
| `buffer_current_size` | Records the profile's store and forward engine holds for Factry: pending plus quarantined (the module moves quarantined records back to pending every 30 s) |
| `collector_uptime` | Seconds since the profile started |
| `free_disk_space` | Free bytes on the drive of the gateway's data directory, where store and forward keeps its disk cache |
| `total_disk_space` (proto `systemTotalDiskSpace`) | Size of that drive in bytes. Factry v8.2.3 does not store it for a collector's row; it is sent so that a Factry that does never shows 0 next to the free space |
| `cpu_usage` | Recent CPU usage in percent, as the JDK reads it (`OperatingSystemMXBean.getCpuLoad()`): the host's, or under a container CPU limit the container's share of that limit. The JDK measures since the previous call by anyone in the JVM, so the profiles of the gateway share one reading, kept for half an interval. Another reader in the gateway resets the JDK's baseline, so a reading can cover less than an interval. 0 when the JVM has no reading |
| `memory_usage`, `memory_free`, `memory_total`, `system_uptime`, `buffer_disk_flushes`, `buffer_error_files` | Not sent. Java's free memory on Linux leaves out the page cache, so it would read far too high, and total memory alone next to a free memory of 0 would read as full. Factry v8.2.3 stores `memory_usage`, `system_uptime` and the two buffer fields as 0 for an unset field, and does not store `memory_free` and `memory_total` for a collector's row |

`points_sent` is traffic, not the number of points Factry holds. A point that is sent again counts again. That happens when a flush has an array whose measurement is not ready yet: its other points are sent, and store and forward retries the whole flush until the array is ready (see `FactryStorageEngine`). The sum of `points_sent` equals the points Factry stored only over a time without such retries.

Points the storage engine leaves out before sending (no value, an unsupported type, a measurement that could not be created) are in none of these.

Reporting stays out of the way of collecting. It runs on a thread of its own, `factry-historian-statistics`, not on the profile's scheduler, so a Factry that is slow to take statistics does not hold up the connection check or the quarantine retry. It shares one thing with the writes: like every call, a statistics call holds the client's channel read lock until Factry answers, up to its deadline (`grpc.call.deadline.seconds`, 10 s). A settings save that comes meanwhile waits for that call, up to `grpc.shutdown.grace.seconds` (3 s), then cancels it, and writes that start while the save waits queue behind it. The health update works the same way. It reads counters and does not change the profile status, store and forward or the client's connected flag. When Factry does not take a row (unreachable, no internal database set up, a Factry without the call), the log says so once at WARN, then at debug level, and once at INFO when Factry takes them again. On a Factry that will never have an internal database, `statistics.interval.seconds=0` switches the reporting off.

Rows Factry did not take wait in memory, the last 1440 of them (a day at the default interval; the oldest go first), and are sent later with their own time, oldest first. A run starts no new call once a row failed or 5 s have passed, so it sends for at most 5 s plus one call's deadline, and the next run goes on. A call can also wait for the channel lock while a settings save holds it: up to the 3 s grace plus the 5 s the old channel gets to close. So an outage shows afterwards with its backlog and its counts.

What is lost:

- When the profile stops, the rows that wait and the counts since the last row (up to an interval). A profile stops on a gateway restart, a module update, and disable and enable.
- When a save gives the profile another collector's token, the rows that wait and the counts of the interval the save falls in. They were the old collector's. This holds too when another save gives the old token back before the next row: the client counts its changes of collector, and the next run sees them. A row is only sent while the client still writes as the collector the row was made for; the client checks that under the lock a reconfigure takes.
- When the gateway cannot say what store and forward holds, that run makes no row. Its counts are in the next row.

---

## 8. Tests

### Unit Tests

| File | Tests |
|------|-------|
| `TagPathUtilTest.java` | Path conversion: stored ↔ display, QualifiedPath parsing, folder handling, edge cases |
| `FactryHistorianSettingsTest.java` | JWT parsing, token defaults, validation |
| `HistorianMetricsTest.java` | Counter increments |

Run with `./gradlew test`.

### Integration Tests

| File | Tests |
|------|-------|
| `FactryIntegrationTest.java` | End-to-end: gRPC insert + WebDev query, store via Ignition, aggregation, multi-tag, empty query, string values, round trip |

Run with `./gradlew integrationTest`. Requires running Docker infrastructure. See [integration_test.md](integration_test.md).

---

## 9. Proto → Java Data Flow (Example)

To illustrate how the pieces connect, here is the path a single tag value takes from Ignition to Factry:

```
Tag value changes in Ignition
  │
  ▼
FactryHistoryProvider.getStorageEngine()
  │ (returns StorageBridge if S&F, else StorageEngine directly)
  ▼
FactryStorageEngine.doStoreAtomic(points)
  │
  ├─ TagPathUtil.qualifiedPathToStoredPath(source)
  │   → "Ignition-abc:[default]Temperature"
  │
  ├─ MeasurementCache.getOrCreateUUID(tagPath, grpcClient, value)
  │   → "a16cac76-3272-..."
  │
  ├─ Point.newBuilder()
  │     .setMeasurementUUID(uuid)
  │     .setTimestamp(Timestamp)
  │     .setValue(Value.newBuilder().setNumberValue(23.5))
  │     .setStatus("Good")
  │     .build()
  │
  └─ FactryGrpcClient.createPoints(Points)
       │
       └─ gRPC → Factry Historian → InfluxDB
```

---

## 10. Remarks



### A few items were intentionally left out or deferred:

**Explicitly out of scope:**
- **Annotations** — not supported by the Factry platform
- **History renaming** — not supported by the Factry platform. Renaming or moving a tag starts a new measurement. Ignition tells the module only that the old path was retired: store and forward drops the new path (`TagHistoryStorageEngineBridge.processSourceChanges`). Factry Historian has no call to rename a collector's measurement. The old history stays in the old measurement, under the old path, so it can still be charted next to the new one. Ignition's SQL Historian splits history the same way.
- **Extended scripting** (e.g. `system.factry.queryEvents`) — deferred until customer demand exists

**Metadata only seeds new measurements:** `FactryStorageEngine.doStoreMetadata()` caches the tag metadata, and it is applied when the module creates a measurement (description, engineering units and limits, `ignitionDataType` and `ignitionDeadbandStyle` settings). Later changes to a tag's metadata in Ignition are not pushed to an existing measurement; edit those on the Factry platform.

**Pagination:** The design document lists pagination as a provider requirement. In practice, there is no paginated use case — charts receive the full dataset and Jython scripts get a complete `DataSet` object. The gRPC proto does define `limit`/`offset` fields on `QueryTimeseriesRequest`, so pagination can be added if Factry ever imposes response size limits.

**Browse filters and optional query parameters:** The design document's appendix lists optional parameters for `browse`, `queryRawPoints`, and `queryAggregatedPoints` (e.g. `returnSize`, `includeBounds`, `fillModes`, `nameFilters`). These are part of the Ignition scripting API — the framework parses them and passes relevant options to the query engine. Our implementation handles the core parameters (time range, aggregation type, time window). The optional parameters are either handled by the Ignition framework itself or are not relevant for the Factry backend.

### Known Limitation: String Data in Raw Queries

The query engine correctly returns string data points to the Ignition framework (confirmed via `HistorianMetrics` counters), but Ignition 8.3's `system.historian.queryRawPoints` produces a `DataSet` with 0 rows for string-typed measurements. This appears to be a framework-level limitation in how `DataSet` handles non-numeric values. Numeric and boolean data types work correctly.
