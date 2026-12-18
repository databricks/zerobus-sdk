# Java SDK

Java wrapper around the Rust core via JNI.

## Client code patterns (read before writing or reviewing examples/docs)

Ingestion is asynchronous. `ingestRecordOffset()` (and `ingestRecordsOffset()`) return as
soon as the record/batch is queued — the SDK sends it and tracks its acknowledgment in the
background.

- **Idiomatic flow:** ingest in a loop, then call `flush()` once (after a bounded batch, or
  periodically for a long-running stream) to confirm durability. Equivalently, call
  `waitForOffset()` on the **last** returned offset — acks are ordered, so confirming the
  last offset confirms every prior record.
- **Async monitoring:** register an `AckCallback` (`onAck`/`onError`) to track progress
  without blocking the ingest loop.
- **Per-record `waitForOffset()`:** use when a specific record must be confirmed before
  continuing. Avoid calling it after every record in a tight loop, since that limits
  throughput to one record per round-trip.
- New code should use `ZerobusProtoStream` / `ZerobusJsonStream` (offset-based) rather than
  the deprecated `ZerobusStream`. With the deprecated API, keep the last future and `.join()`
  once after the loop rather than joining per record (the latter is discouraged for the same
  throughput reason).

## Structure

```
java/
├── src/main/java/com/databricks/zerobus/
│   ├── ZerobusSdk.java          # Main SDK class
│   ├── ZerobusStream.java       # Legacy generic stream (deprecated)
│   ├── ZerobusProtoStream.java  # Proto ingestion stream
│   ├── ZerobusJsonStream.java   # JSON ingestion stream
│   ├── ZerobusArrowStream.java  # Arrow Flight stream
│   ├── NativeLoader.java        # Platform-specific JNI library loading
│   └── ...                      # Config, exceptions, callbacks
├── src/test/                    # JUnit 5 + Mockito tests
├── pom.xml                      # Maven config
└── tools/                       # Schema generation
```

The JNI native library is built from `rust/jni/`. It's packaged inside the JAR for all supported platforms.

## Build commands

Run from `java/`:

- `mvn compile` — Compile
- `mvn test` — Run tests
- `mvn test -Prelocation-test` — Run Maven Shade relocation and JNI loader checks
- `mvn test -Dtest=ClassName#method` — Run specific test
- `mvn clean package -Dzerobus.skipNativeLibCheck=true` — Build local Java JARs without staged release JNI libraries
- `mvn spotless:check` — Check formatting (Google Java Format)
- `mvn spotless:apply` — Auto-format

## Features

- **Avro (Beta)** — `ZerobusAvroStream`, via `streamBuilder().avro(schemaJson)`. The Java side
  encodes `GenericRecord`s with Apache Avro (`AvroEncoder`); pre-encoded `byte[]` pass through. The
  record format is fixed at creation (`RecordFormat` → native handle) and reused on ingest.
  - `org.apache.avro:avro` is a `provided` dependency (caller-supplied, like `arrow-vector`) and
    needs **Java 11+**; the rest of the SDK stays Java 8. Building therefore needs a **JDK 11+
    toolchain** (enforced by `maven-enforcer`); the artifact still targets Java 8.
  - The JNI crate's `avro` cargo feature forwards to the SDK's; `make build-jni` passes it. Never
    enable it in a plain `--workspace` build, or unification turns Avro on for the FFI crate too.
- **Persistent streams (in development)** — `ZerobusPersistentJsonStream` /
  `ZerobusPersistentProtoStream`, via `persistentStreamBuilder()`, then `build()` or
  `resume(streamId)`. The JNI crate always enables the SDK's `eos` feature
  (`rust/jni/Cargo.toml`), so no build path needs a flag.
  - They have their own native handle (`rust/jni/src/persistent_stream.rs`) and base class
    (`BasePersistentStream`), because the core's `PersistentStream` is a separate type from
    `ZerobusStream`. There are no unacked-record getters and no `recreateStream`; recovery is
    `resume`.
  - `PersistentStreamBuilder` keeps its shared settings in a `StreamBuilder`, so setter validation
    and `StreamConfigurationOptions` are the same as for ephemeral streams. JSON and protobuf only,
    with OAuth or a `HeadersProvider`; no federated auth.
- **PAT auth (Private Preview; needs server-side enablement, not available for Arrow Flight yet)** —
  `StreamBuilder.personalAccessToken(token)`. Compiled in: `rust/jni/Cargo.toml` enables the SDK's
  `pat-auth` feature on its dependency, so there is no JNI feature to pass. The token is carried as
  the internal `PatAuthHeadersProvider` (like `FederatedAuthHeadersProvider`) so `recreateStream`
  reuses it, and `ZerobusSdk` routes it to `nativeCreateStreamWithPat`. `ArrowStreamBuilder.build()`
  rejects it before any native call.

## FFI boundary: JNI

JNI is the most manual of all the bindings. Key considerations:

- **Handle pattern**: Java holds a `long nativeHandle` field — an opaque pointer to the Rust object. All native methods pass this handle. If the handle is invalid (use-after-close), Rust panics or returns an error.
- **No finalizers**: Unlike Go/Python/TypeScript, Java streams do **not** have GC-triggered cleanup. Users **must** call `close()` explicitly or use try-with-resources. Forgetting this leaks native memory.
- **AutoCloseable**: SDK and stream classes implement `AutoCloseable`. Always prefer try-with-resources.
- **Async bridge**: `CompletableFuture` bridges Rust futures to Java. Stream creation and acknowledgment waiting return futures.
- **Thread safety**: The Java SDK is **not thread-safe**. Do not share SDK or stream instances across threads without external synchronization.
- **Native library loading** (`NativeLoader.java`): Detects OS + arch and loads the platform library from `java.library.path` or the SDK's JAR. Relocated copies use their own JAR resource and a unique extracted path.
- **Native registration**: Add every Java `native` declaration to `rust/jni/src/registration.rs`; `NativeRegistrationTest` checks descriptors and staticness against the table.
- **Pending Java exceptions**: When Rust calls into Java (`call_method`, `new_object`, `new_string`, ...) and the call fails with `jni::errors::Error::JavaException`, clear it with `errors::take_java_exception` before making any other JNI call on that thread. SDK threads attached with `attach_current_thread_as_daemon` never return to Java, so nothing else clears the exception; left pending, it makes every later JNI call on that reused thread fail. Logging the `Err` is not enough. Report user-facing failures through Java (an exception, or `CallbackExceptionLogger` for user callbacks): Rust's `tracing` output reaches Java only through the log forwarder below, and only when the application's SLF4J configuration enables it.
- **Native log forwarding** (`rust/jni/src/logging.rs`, `NativeLogBridge.java`): The first level push from Java that enables a level, which happens after the ABI check, installs a `tracing` subscriber for that native library instance and starts one daemon thread attached to the JVM, named `zerobus-native-log-forwarder` in thread dumps. Java pushes the level on each SDK creation. Events from the SDK crates pass that level gate, reserve a slot in a bounded queue without waiting, and are then formatted on the emitting thread, so admission never blocks but formatting still costs the caller. When the queue is full, the event is counted and dropped before formatting, and the forwarder reports drops at WARN. The forwarder parks while the queue is empty, clears any pending exception after a failed call into Java, and ignores its own events, so they cannot re-enter the queue. If the forwarder fails to start, the gate is turned off and native logging stays off for the lifetime of that library instance.
- **Local references on SDK threads**: User callbacks invoked on an attached SDK thread (such as `JavaAckCallback`) must run inside `env.with_local_frame(...)`. Those threads never return to Java, so local references (strings, thrown exceptions, results) are otherwise never freed and keep their objects reachable until the thread exits. Pass objects that must outlive the call as `GlobalRef`s.
- **Panic guard**: Every `Java_*` JNI handler is a thin wrapper that passes its arguments through `errors::guard` to the function doing the work, e.g. `guard(env, |env| native_flush(env, obj, handle))` (`rust/jni/src/errors.rs`). When the body is a single expression, put it in the closure instead, e.g. `guard(env, |_env| NATIVE_ABI_VERSION)`. A Rust panic that reaches the JNI boundary aborts the process, taking down the user's whole JVM; the guard converts it into a `NonRetriableException`. Entry points with an error return value use `guard_or` with it, e.g. `guard_or(env, -1, |env| ...)` for offsets. Only thin wrappers that forward to a guarded entry point may skip it, with the comment `// Not guarded itself: it only forwards to a guarded entry point.` above them. The `errors::tests::jni_handlers_use_the_guard_and_registration_table` test enforces guards and registration coverage. `JNI_OnLoad` catches panics itself (returning `JNI_ERR`); `JNI_OnUnload` only turns the native log level off, catching any panic, and is exempt; it does not stop the forwarder thread or remove the subscriber.
- **User code on Tokio worker threads**: Blocking on the runtime from a Tokio worker thread panics, and `Handle::try_current()` cannot tell worker threads from blocking-pool threads (where blocking is fine). So any code that calls user Java code on a worker thread (today only `JavaAckCallback`) must hold a `runtime::CallbackScope` around the Java call. `runtime::block_on` checks it and makes the blocking call fail with a clear `IllegalStateException`. Without the scope, the guard still prevents the crash, but the user only gets a generic `NonRetriableException`.

## Breaking change rules

Public API is everything in `com.databricks.zerobus` with `public` visibility:

- Removing or renaming public classes, methods, or fields is breaking.
- Changing method signatures (parameter types, return types, checked exceptions) is breaking.
- Deprecate with `@Deprecated` annotation and Javadoc explaining the replacement.
- JNI native method signatures (`private static native ...`) are internal but must stay in sync with `rust/jni/` — changing one without the other causes `UnsatisfiedLinkError` at runtime.

## Performance notes

- JNI calls have non-trivial overhead (~100ns per crossing). Batch APIs reduce crossings.
- Proto descriptors are passed as `byte[]` — copied at the boundary. This is a one-time cost at stream creation.
- Record payloads (`byte[]` for proto, `String` for JSON) are copied across JNI. For high-throughput, prefer proto with batch ingestion.
- Native library extraction happens once at class load time — first-use latency includes temp file I/O.

## Changelog and documentation

- Every PR must update `java/NEXT_CHANGELOG.md` under the appropriate section if it changes user-facing behavior.
- Update `java/README.md` if the change affects usage, setup, or API surface.
- Add or update examples in `java/examples/` for new or modified APIs.
- Add Javadoc for all new public classes/methods.

## Release

- Version source: `java/pom.xml` (`<version>x.y.z</version>`).
- Tag: `java/v<semver>` → triggers `release-java.yml` → builds JNI native libs for all platforms, packages into JAR → publishes to Maven Central.
- The JAR bundles native libraries for all 5 platforms. The JNI release depends on `rust/jni/` — if Rust JNI code changed, both must be coordinated.
- On version bump PR: update version in `pom.xml`, move `NEXT_CHANGELOG.md` contents to `CHANGELOG.md`, reset `NEXT_CHANGELOG.md`.

## Config

- Java 8+ compatibility (source/target 1.8)
- Google Java Format via Spotless
- Arrow version: 17.0.0
