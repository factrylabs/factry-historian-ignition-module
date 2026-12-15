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
| `migrateMeasurementSettings(list)` | `GetCollector`, then `MigrateSettings` | Store a tag's data type and Deadband Style on its existing measurement. Replaces each measurement's whole settings Struct and the collector's own settings, so the collector's current settings are read just before and sent along |
| `getInfo()` | `GetInfo` | Factry's version, checked before `MigrateSettings` |
| `getTimeseriesDatabases()` | `GetTimeseriesDatabases` | List the time-series databases, to tell Sites apart |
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
- `refresh(grpcClient)` — fetches all measurements from Factry, database by database (`GetTimeseriesDatabases`, then `GetMeasurementsByFilter` with `databaseUUIDs`, plus one call for the Discovered ones, which are in no database yet, and a one-row call for the total, which loads the rest when some are in a database Factry did not list), and replaces the maps. Only keeps measurements with `status=Active` for browse and reads. The gRPC `Measurement` has no database field, so this is how the cache learns each one's Site
- **Sites**: several Sites can share one Factry organisation, each gateway with its own collector writing to its own time-series database, and the same tag then has the same measurement name at every Site (names are unique per database only). Every measurement whose database is known reads by the key `[<database name>]<name>`, for example `histprov:<historian>:/tag:[site_b]default/Line/Flow`, also from a script. A tag's own path (`sys:X:/prov:P:/tag:T`, name `P/T`) gives the bare name, which reads only:
  - this collector's measurement with that name (if it has one in two databases, the first listed one's; the other reads by `[database]name` and shows in browse with `[database]` after its leaf name), or
  - any collector's measurement in the own database. gRPC does not say which database is the collector's own, so the module goes by where the collector's measurements are: if they are all in one database, that one; with only one database in the organisation, that one. A measurement whose database Factry does not list reads by tag path only in an organisation of one database.

  Otherwise a tag's own path reads nothing (`Bad_NotFound`), never another Site's data: a name only another Site has; a collector with measurements in several databases (the module logs one WARN naming them), where other collectors' measurements read only by `[database]name`; and a collector without measurements (a read-only gateway, or a new one before the full reload after its first measurement) in an organisation with several databases. One case still reads the wrong Site: a collector whose only measurements are in another Site's database (its first measurement made there by hand) takes that database as its own, so that Site's tags read by path. The collector's default database, which Factry's REST API gives, would close it. Browse lists every Site under its collector's folder, each leaf with its key as node id, so every browsed tag reads the measurement it is listed as; a qualified leaf whose name is taken in its folder gets `[database]` after its name. A real name that looks like `[database]name` wins over that key, and a lookup tries such a name literally first. If Factry lists no databases, everything reads by its bare name, as before (said once in the log, and again only when that changes). Measurements in a database Factry does not list are kept: a one-row call compares the total, and the module loads all (logged at INFO) while it finds any.

  Limits: renaming a database breaks pens stored with `[old name]name` (`Bad_NotFound` from the next full reload); a new database reads by `[database]name` only from the next full reload; two databases with the same name collide; names with `]` or `:/` are not supported. Calculations belong to Factry's "Calculation collector" and are always in a database (Factry refuses an Active measurement without one), so they read by bare name only in the own database, like any other collector's.
- `sync(grpcClient)` — the scheduled update. Every 30 s it asks only for this collector's measurements changed since the newest `updatedAt` it has seen (`GetMeasurements` with `collectorUUID` and `since`; Factry compares strictly and also returns Paused and Deleted ones, checked live on 8.2.3), and applies them as a full refresh would: an Active one is cached, a Paused one refused, a Deleted one dropped so the next write creates it again. `GetMeasurements` keeps serving a measurement's settings from before `MigrateSettings` (Factry v8.3.1, checked live), so the settings the module sent stay on the cached copy until a full refresh lists them. Every 10 minutes (`measurement.cache.full.refresh.seconds`), or while no full refresh has worked yet, it runs `refresh` instead. Measurements made by hand or by other collectors, and assets, show up in browse from that reload; a read by exact name finds them at once. The sync can miss a change Factry commits with an older `updatedAt` than one it already returned, and a measurement moved to another collector (it no longer shows up under this collector's `since`); the next full reload, at most 10 minutes later, puts both right
- `getOrCreateUUID(tagPath, grpcClient, value)` — cache lookup with auto-creation: on miss, creates the measurement in Factry, polls until visible, returns UUID. Includes concurrent creation prevention (`pendingCreations` set) and data type detection from the value
- `evictByUUID(uuid)` — removes a measurement so it gets re-created on next write (used when Factry rejects points for deleted measurements)
- Before creating a measurement, the write path looks its exact name up in Factry and reuses an Active one. Measurements that are not Active (Discovered, ...) are kept in `inactiveByName`, for the write path only. Values for a tag whose measurement exists only in another status are discarded (`WriteRefusal.NOT_ACTIVE`): counted as handled, so store and forward does not retry them, with one warning per flush naming the newly refused tags and a count in `HistorianMetrics.getDiscardedPointCount()`. The measurement is not created again
- **Letter case**: Factry measurement names are case-sensitive (`Tank/Flow` and `Tank/flow` are two measurements), and its name search ignores case. A tag renamed in letter case only would otherwise start a second measurement. So when no measurement has a tag's exact name, the write path takes this collector's Active or Paused measurement whose name matches ignoring case, and a read takes the one measurement its key matches ignoring case, within the same Site rules (a tag's own path still never reads another Site's). The lookups keep such names. The exact name always wins: where both spellings already exist, each tag keeps its own. When several measurements match ignoring case, a read takes this collector's if it is the only one of its own (so a tag reads what it writes); otherwise none is used (as before: the write creates the exact name, the read finds nothing), with one WARN per name, again if the clash comes back after it was gone. A lowercase index, rebuilt at each full reload and added to by lookups, keeps this a constant-time step on a miss. Another collector's measurement, or one of this collector's that is only Discovered, is not taken this way. If the exact name exists in Factry but not yet in the cache, the other spelling is used until the next full reload (10 minutes)
- `writeRefusal(measurement, collectorUUID)` — the one check of whether the module may write to a measurement. Factry answers OK to points written to another collector's measurement and drops them, so the write paths only use measurements of the module's own collector (or without a collector UUID). Browse and reads use their own read keys (see Sites above). When the measurement with a tag's name is another collector's (`WriteRefusal.OTHER_COLLECTOR`), the module asks Factry once per tag to create its own, since the other may be in another database, and polls until one of its own appears. If none Active appears, the tag's values are discarded like a `NOT_ACTIVE` tag's. A measurement of its own with that name in another status (the Discovered duplicate such a try leaves) counts as tried, so a restart does not try again
- Paused measurements of the module's own collector (Factry's way to tell collectors to stop collecting) are refused as `WriteRefusal.PAUSED`: values for them are dropped and counted as handled (`HistorianMetrics.getPausedDroppedPointCount()`), with one warning per flush naming the newly paused tags and one info line when a tag is written again. The measurement is never created again. Array tags keep merging their element changes while paused, so the first value after the resume is the whole current array. From the first cache refresh after the measurement is Active again, new values are stored. Another collector's Paused measurement counts as `OTHER_COLLECTOR`

**Synced every 30 seconds** by `FactryHistoryProvider`'s scheduled executor, with a full reload every 10 minutes. Measured against a live Factry with 84 measurements, 10 minutes of the timer went from 60 calls and 262 KB (a full reload every 30 s) to 22 calls and 13 KB. At 20,000 measurements (about 145 bytes each) the full reload is about 2.9 MB, so about 0.4 GB a day instead of 8 GB.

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
- a `number` measurement whose `ignitionDataType` is `DateTime` (from the tag's metadata, else the measurement setting) → `DataType.DateTime`. Factry keeps the dates as epoch milliseconds; Ignition turns them into `java.util.Date` by the column type, raw and aggregated. LastValue, Minimum, Maximum, MinMax, Average and SimpleAverage of such a tag are Dates and Count is a number; Sum, Range, Variance and StdDev read null with `Bad_Unsupported` on every row. Measurements created before the setting existed read back as numbers until it is added in Factry (`PUT /api/measurements/{uuid}` with the measurement's other fields unchanged; the bulk `PATCH` refuses it).
- An array element path `Arr[i]` gets a node of its own: the measurement `Arr` (data type `[]number`, `[]string`, `[]boolean`), element `i`, the element's type (a `DateTimeArray` element is a DateTime), and a node id that includes the index. A measurement whose own name is `Arr[i]` still wins. The base path `Arr` of an array measurement resolves too, but reads as unsupported (see the query engine).
- A Count of a tag that is not a number (String, DateTime) gets a number column (`CountAsNumber`): Ignition types a Count column after the tag, so it would otherwise return the text `"600"` or a Date in 1970.

- An array element path `Arr[i]` gets a node of its own: measurement `Arr` (`[]number`, `[]string`, `[]boolean`), element `i`, the element's type (a `DateTimeArray` element is a DateTime), and a node id that includes the index. Its Deadband Style is Discrete, as the module holds an element's value. A measurement whose own name is `Arr[i]` still wins.

It also carries the tag's Ignition data type and Deadband Style, when known, to pick how empty buckets are filled (`derivedFill`, see **Fill per Deadband Style** under `FactryQueryEngine.java`).

### `ModuleProperties.java`

**Location:** `gateway/src/main/java/.../gateway/ModuleProperties.java`

Loads tuning values from `factry-historian.properties` (bundled in the .modl). These are not exposed in the UI — they're for operational tuning:

| Property | Default | Controls |
|----------|---------|----------|
| `grpc.write.deadline.seconds` | 3 | Timeout on `createPoints()` calls |
| `status.cache.ms` | 30000 | How often the connection check runs; it pauses S&F while Factry is unreachable and resumes it when it is back |
| `measurement.cache.refresh.seconds` | 30 | How often to ask Factry for this collector's changed measurements (new, Paused, Deleted) |
| `measurement.cache.full.refresh.seconds` | 600 | How often to reload every measurement, collector and asset |
| `grpc.read.deadline.seconds` | 120 | Timeout on history queries, on each page of the measurement cache refresh, and on the asset and asset property fetches |
| `grpc.call.deadline.seconds` | 10 | Timeout on the other calls: GetMeasurements, collectors, collector registration, health, collector state |
| `measurement.lookup.miss.seconds` | 60 | How long a read remembers that Factry has no measurement with a name, before it looks the name up again |
| `grpc.shutdown.grace.seconds` | 3 | How long a settings save or shutdown waits for running calls before it cancels them |
| `query.raw.max.points` | 500000 | Most raw points one query reads over all its pens; a range that holds more fails the read. About 200 bytes of heap per point while the query runs |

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

Steps 2 to 7 live in `PointWriter`, which the engine calls; it uses no Ignition gateway classes, so unit tests can run it against a fake Factry client.

**`isEngineUnavailable()`** — returns `true` when the gRPC connection is down. This is how S&F knows to buffer instead of attempting writes.

**`doStoreMetadata()`**: caches each tag's metadata in `MeasurementCache`; it asks Factry nothing by itself. Metadata without a Deadband Style counts as Auto: with Include Metadata on, Ignition can leave a style at its default out. When the module creates a measurement for the tag, its description, engineering units and limits (the `Config` attributes) and the settings `ignitionDataType` (the tag's Ignition data type) and `ignitionDeadbandStyle` (its History Deadband Style, stored as the concrete mode as the SQL historian does: Auto becomes Analog_Compressed for a Float and Discrete otherwise) come from this cache. The cache keeps the metadata after the create, until `applySourceChanges()` drops it for a tag that Ignition retired or renamed; measurements in Factry are left alone.

**Keeping the settings up to date** (`MeasurementCache.syncTagSettings`): `ignitionDataType` and `ignitionDeadbandStyle` are also kept up to date on the existing measurement this collector writes the tag to. Ignition sends the style at every start and on every change of a tag's history configuration, even with Include Metadata off. `doStoreMetadata()` marks the tag pending; after each 30 s cache refresh the scheduler compares each pending tag's derived settings with its cached measurement's and sends `MigrateSettings` for those that differ: at most 500 measurements per call and 2 calls per run. Safeguards:
- Each entry is the cached copy, refreshed just before, plus the derived settings, so other settings are kept (the call replaces the whole Struct). Only Active measurements are sent: the cache holds no others. While the cache has not loaded, the tags stay pending.
- Only on a Factry version `MigrateSettings` was checked live on, v8.2.3 to v8.3.x (from `GetInfo`). The version is read again after a failed connection check or a settings change.
- After PermissionDenied (a proxy in front of Factry may refuse the call on purpose) or Unimplemented, no more calls are made until the profile restarts, logged once at INFO. Other failures are logged once per gRPC status code and tried again at the next run.
- `MigrateSettings`, checked live on Factry v8.2.3 and v8.3.1, replaces the collector's own settings with its field 1, and an unset field 1 wipes them, so the module reads them with `GetCollector` just before each call and sends them along.

**`doStoreSourceChange()`** — no-op.

### `FactryQueryEngine.java`

**Location:** `gateway/src/main/java/.../gateway/FactryQueryEngine.java`

Extends `AbstractQueryEngine`. Handles all data retrieval from Factry.

**`doQueryRaw(options, processor)`**:
1. Maps each `RawQueryKey` to the measurement UUID of the node `mapKeysToNodes` resolved (the cache; on a miss, one exact-name lookup in Factry, see "Resolving a tag" below)
2. Several keys can read one measurement: Ignition historizes the elements `Arr[0]`, `Arr[1]`, ... of an array tag as paths of their own, and `PointWriter` stores them as one list per row in measurement `Arr`. Each element key gets its element of every row (a row too short for it gives a Bad point without a value) and counts as a pen for `returnSize` and `query.raw.max.points`. The base path `Arr` reads null with `Bad_Unsupported`: a whole list has no place in one column
3. Builds `QueryTimeseriesRequest` with measurement UUIDs and time range, grouped by status, and reads it in pages of `limit`/`offset` (Factry applies both per series), halving the page when an answer is too large. With `returnSize`, pages stop at the first `returnSize` points. The read fails when the range holds more than `query.raw.max.points` points, or when a page starts before the previous one ended (a Factry that ignores `offset`): part of a range would show as a flat line, since Ignition repeats a pen's last value as Good
4. Adds per pen the last sample before the start and the first at or after the end, at their own times and qualities, as Ignition's Core Historian adds seed values, so a tag stored on change has a value at the start of a trend. Two requests for all pens, which count towards `query.raw.max.points`. Left out with `NO_BOUND_VALUES`, or with `NO_SEED_VALUES` unless `YES_BOUND_VALUES` is set. Ignition 8.3.6 sets `NO_SEED_VALUES` on every raw read through `queryTagHistory` and `queryRawPoints`, so there they come only with `includeBoundingValues=True`; 8.3.0 to 8.3.5 return them by default
   - Factry refusing these reads returns the range without them; Factry unreachable fails the read. A sample exactly at the end comes back once (Factry's end is exclusive). The read before the start scans from epoch 0, so on a large database it can be the slowest request
5. Iterates response `Series` → `SeriesPoint`, converts protobuf values to Java, creates `AtomicPoint` objects, and feeds them to the `RawPointProcessor` in one time order across all pens. Ignition builds wide-format rows from that single stream; pen by pen gives rows out of order with values carried between pens. With `returnSize`, only the first `returnSize` points across all pens are handed over, as Ignition's own historians do

6. A pen Factry refuses on its own (for example a measurement deleted after it was cached) reads null with `Bad_Failure` on every row, through `HeldInit` as in `doQueryAggregated`. Factry fails a request for all pens when one fails, so each pen is then asked again on its own, and the read starts over without the refused pens, whose points may have decided where the first `returnSize` points end. A raw read with every pen refused fails, as raw rows come only from points
7. A read that fails as a whole (Factry unreachable, a refused request, the point cap) calls `processor.onError` and then throws, in `doQueryAggregated` too. Ignition's reader ignores `onError` and would show an empty, Good result; the exception ends the dataset with an error, which the Power Chart and Vision and Designer clients show. Gateway-scope `system.tag.queryTagHistory` and Perspective bindings drop it inside Ignition 8.3.6 and still return an empty dataset

**`doQueryAggregated(options, processor)`**:
- Same pattern but adds aggregation function and interval to the request
- A pen Factry refuses on its own reads null with `Bad_Failure` on every row, and the other pens keep their data. Ignition shows `onKeyFailure` after its processor is initialized as `Bad_NotFound`, so `HeldInit` initializes it only after every pen is read, with each failed pen's quality in the context, as `mapKeysToNodes` does for an unknown tag. It holds the points until then. A String tag has only LastValue and Count (Factry 8.2.3 refuses the others); the rest read `Bad_Unsupported` the same way
- An array element has only LastValue and Count: Factry 8.2.3 aggregates an array measurement only with `first`, `last` and `count` (checked live), so the others read `Bad_Unsupported` without asking Factry. LastValue takes element `i` of the last list and holds through empty buckets, also for a Float array; Count counts stored rows, written whenever any element changes. The base path `Arr` reads `Bad_Unsupported` for every aggregate
- When Factry itself cannot be read (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `UNAUTHENTICATED`, `CANCELLED`), the read fails as a whole at the first pen, instead of waiting for the same timeout on every pen. Other errors, such as `UNKNOWN` while Factry's database is down, still mark each pen `Bad_Failure`: with `FillMode.DERIVED` each pen is its own query, in one loop that the first error ends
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
- The style and type come from the metadata Ignition sends this gateway, when the measurement is the one this collector writes the tag to, else from the measurement settings `ignitionDeadbandStyle` and `ignitionDataType`. `getProcessorProperties` tells Ignition the style too, for the aggregates and interpolation it computes itself: Analog for a tag the module draws on a line, else Discrete (an integer tag with Auto too), and nothing for a tag nothing is known about.
- Average of an analog pen follows the line in every bucket, as Ignition's own historians average it. A bucket with samples averages the line through the sample before it, its own samples and the sample after it, where `twa` holds each value up to the next sample: before the first sample there is no value and after the last one the value holds, as in `twa`, and a bucket next to a sample that is not Good keeps `twa`. The samples come from one raw read of the range (limit 10,000 per status), the samples before it and the first after a past range, so at most 3 requests instead of the reads below. Over the limit the buckets with samples keep `twa` and the empty ones are read as below, one request more than without this read.
- Linear gives each empty bucket one value for every function, on the line from the last sample before its run of empty buckets to the first sample after it: at the bucket end (or now, or the range end), stamped at the bucket start, as Ignition does for an empty analog block; Average takes the line at the middle of the part averaged. Sum, Range, Variance, StdDev and Count are never interpolated. Both samples must be Good; toward now nothing is extrapolated.
- Requests per analog pen, on top of the above: with up to 4 runs of empty buckets two one-sample reads per run; with more, one raw read of the span (limit 10,000 per status), else one-sample reads for at most 10 runs, the rest hold; plus the first sample after a past range. Average also asks `last` per status, to know which buckets are empty. A failed read only costs the line (logged once at DEBUG).

**`doBrowse(browseContext, publisher)`**:
- Root level: publishes two category folders — "Measurements" and "Assets"
- Measurements: groups measurements under their collector's name, splits the name into folders and publishes the leaf with the measurement's read key as its node id (`[database]name` for another Site's). A measurement whose Site the cache does not know is left out
- Assets: splits asset names on "/" to build folder hierarchy
- Uses `BrowsePublisher` to emit folder and tag nodes
- Reads the cache only; it never asks Factry. A measurement made by hand or by another collector shows up from the next full cache reload, at most 10 minutes later

**`doQueryMetadata(options, processor)`**:
- Returns measurement metadata: data type, status, name, engineering specs (UOM, hi/lo limits)

**Resolving a tag** (`findNode` and `doQueryMetadata`, through `MeasurementCache.findForRead`):
- Cache hit, or an asset with that name → return. An array element `Arr[i]` first checks the cache for `Arr[i]` and for its array `Arr`, and only then asks Factry for either
- Cache miss → one exact-name lookup in Factry (`GetMeasurementsByFilter` with the name as keyword, within the own database, or the database a `[database]name` key names; such a key is first looked up as a literal name), so a measurement made since the last refresh reads at once. A name Factry does not have is remembered for `measurement.lookup.miss.seconds` (60 s), so a trend of a misspelt or deleted tag does not ask on every poll. Before, every miss downloaded every measurement of the organisation, twice per read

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

**`getStorageEngine()`** — returns the S&F bridge; the direct storage engine only if startup failed before the bridge was created

**`getStatus()`** — from `WriteHealth`, fed by the scheduled connection check and by every write: Errored when the last check failed, with the reason (Factry unreachable, the token refused, or the collector deleted) and Factry's own text in the details, logged once per reason and once on recovery; also when every write failed for at least 30 s while the check passes (refused, for example `INTERNAL` while Factry's InfluxDB is down, or timed out), until a write is stored again. Store and forward keeps the data as before. The log has one WARN per answer from Factry, one when the status turns Errored, a summary about every 5 minutes and the totals on recovery, each naming the profile; while writes fail, the quarantine retry logs at DEBUG.

With Factry as a History Splitter's primary, an Errored status also sends the splitter's queries to the secondary: Ignition's splitter uses a historian only while its status is Good.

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
| Raw query ops / rows / elapsed ms | Raw read performance |
| Agg query ops / rows / elapsed ms | Aggregated read performance |

`recordStore()`, `recordRawQuery()` and `recordAggregatedQuery()` are called by the engines after each operation. Nothing reads the counters outside the tests: no code logs them and they are not in the gateway's metric registry. The Historians and Store and Forward pages already show most of what they count.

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

**Metadata only seeds new measurements:** `FactryStorageEngine.doStoreMetadata()` caches the tag metadata, and it is applied when the module creates a measurement (description, engineering units and limits, `ignitionDataType` and `ignitionDeadbandStyle` settings). Later changes to a tag's metadata in Ignition are not pushed to an existing measurement, except the two settings (with `MigrateSettings`); edit the rest on the Factry platform.

**Pagination:** Raw reads page through `QueryTimeseries` with `limit`/`offset`. The client accepts answers up to 64 MiB, Factry's own send limit (`GRPC_MAX_MESSAGE_SIZE`); grpc-java's default of 4 MiB is less than a day of 1-second data on a few pens.

**Browse filters and optional query parameters:** Ignition passes the optional parameters of `browse`, `queryRawPoints` and `queryAggregatedPoints` (e.g. `returnSize`, `includeBounds`, `fillModes`, `nameFilters`) to the engine in the query options, and the engine has to apply them. It applies the time range, aggregation type, time window, `returnSize` and the bounding-value options of a raw read (see `doQueryRaw`). `queryRawPoints(includeBounds=True)` only makes the range inclusive, which Ignition 8.3.6 drops. `doBrowse` does not apply browse filters such as `nameFilters`.

### Known Limitation: String Data in Raw Queries

The query engine correctly returns string data points to the Ignition framework (confirmed via `HistorianMetrics` counters), but Ignition 8.3's `system.historian.queryRawPoints` produces a `DataSet` with 0 rows for string-typed measurements. This appears to be a framework-level limitation in how `DataSet` handles non-numeric values. Numeric and boolean data types work correctly.
