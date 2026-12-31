# Databricks Zerobus Ingest SDK for Java

The Databricks Zerobus Ingest SDK for Java provides a high-performance client for ingesting data directly into Databricks Delta tables using the Zerobus streaming protocol.

## Table of Contents

- [Features](#features)
- [Architecture](#architecture)
- [Requirements](#requirements)
- [Shading](#shading)
- [Quick Start User Guide](#quick-start-user-guide)
  - [Building Your Application](#building-your-application)
  - [Choose Your Serialization Format](#choose-your-serialization-format)
- [Usage Examples](#usage-examples)
  - [Protocol Buffers Examples](#protocol-buffers-examples)
  - [JSON Examples](#json-examples)
  - [Arrow Flight Examples](#arrow-flight-examples)
- [Persistent Streams (Beta)](#persistent-streams-beta)
- [Authentication](#authentication)
  - [External-IdP federation (e.g. Entra ID)](#external-idp-federation-eg-entra-id)
  - [Personal access token (Private Preview)](#personal-access-token-private-preview)
  - [TLS Configuration](#tls-configuration)
  - [Binary Headers](#binary-headers)
- [API Styles](#api-styles)
  - [Offset-Based API (Recommended)](#offset-based-api-recommended)
  - [Future-Based API (Deprecated)](#future-based-api-deprecated)
- [Configuration](#configuration)
- [Logging](#logging)
- [Error Handling](#error-handling)
- [API Reference](#api-reference)
- [Best Practices](#best-practices)
- [Community and Contributing](#community-and-contributing)
- [License](#license)

## Features

- **High-throughput ingestion**: Optimized for high-volume data ingestion via native Rust backend
- **Native performance**: JNI bindings to a high-performance Rust implementation
- **Automatic recovery**: Built-in retry and recovery mechanisms
- **Flexible configuration**: Customizable stream behavior and timeouts
- **Protocol Buffers**: Strongly-typed schema using protobuf
- **JSON support**: Ingest JSON records without Protocol Buffer schemas
- **Arrow Flight**: Columnar ingestion of Apache Arrow `VectorSchemaRoot` batches
- **Avro** *(Beta)*: Ingest Avro record objects (need Java 11+) or pre-encoded datums (see [Avro Examples](#avro-examples))
- **Persistent streams** *(Beta)*: Resume a stream by its stream ID after a restart (see [Persistent Streams](#persistent-streams-beta))
- **Offset-based API**: Low-overhead alternative to CompletableFuture for high throughput
- **OAuth 2.0 authentication**: Secure authentication with client credentials
- **Custom authentication**: Supply request headers with `HeadersProvider`
- **External-IdP federation**: Authenticate with a token from an external identity provider such as Microsoft Entra ID, with no Databricks OAuth secret
- **Personal access token authentication** *(Private Preview)*: Authenticate with a Databricks personal access token (see [Personal access token](#personal-access-token-private-preview))
- **Framework compatible**: Works inside Spring Boot and other frameworks with isolated classloaders

## Architecture

The Java SDK uses JNI (Java Native Interface) to call a high-performance Rust implementation. This architecture provides:

- **Lower latency**: Direct native calls avoid Java gRPC overhead
- **Reduced memory**: Offset-based API eliminates CompletableFuture allocation per record
- **Better throughput**: Optimized Rust async runtime handles network I/O efficiently

```
┌───────────────────────────────────────────────────────────────┐
│                      Java Application                         │
├───────────────────────────────────────────────────────────────┤
│  ZerobusSdk │ ZerobusProtoStream │ ZerobusJsonStream          │
├───────────────────────────────────────────────────────────────┤
│                  BaseZerobusStream (JNI)                      │
├───────────────────────────────────────────────────────────────┤
│               Native Rust SDK (libzerobus_jni)                │
│         ┌─────────────┐  ┌─────────────┐                      │
│         │   Tokio     │  │   gRPC/     │                      │
│         │   Runtime   │  │   HTTP/2    │                      │
│         └─────────────┘  └─────────────┘                      │
└───────────────────────────────────────────────────────────────┘
```

## Requirements

### Runtime Requirements

- **Java**: 8 or higher to run a published JAR. Building and testing from source requires JDK 11 or higher.
- **Databricks workspace** with Zerobus access enabled

### Supported Platforms

This SDK includes native libraries for the following platforms:

| Platform | Architecture | Status |
|----------|--------------|--------|
| Linux (glibc) | x86_64  | Supported |
| Linux (glibc) | aarch64 | Supported |
| Linux (musl / Alpine) | x86_64  | Supported |
| Linux (musl / Alpine) | aarch64 | Supported |
| Windows  | x86_64       | Supported |
| macOS    | x86_64       | Source-build only; the published JNI artifacts currently include Linux and Windows |
| macOS    | aarch64 (Apple Silicon) | Source-build only; the published JNI artifacts currently include Linux and Windows |

Linux glibc builds support glibc 2.26 and newer, including Amazon Linux 2.
On Linux, the libc flavor (glibc vs musl) is detected at runtime. To override detection, set
`-Dzerobus.libc=musl` or `-Dzerobus.libc=glibc` on the JVM command line.

### Dependencies

**When using Maven or Gradle** (regular JAR, recommended):
- The regular JAR does not bring in `protobuf-java`. Declare it in your build file. The SDK is built and tested against protobuf-java 4.33.0, which the fat JAR bundles. From SDK v1.9.0, protobuf-java 3.25.x is supported too, and that release is tested with 3.25.9. Maven uses the version your project declares directly. Gradle picks the highest version in the graph, so if another dependency in your graph brings a newer protobuf-java, force the 3.25.x version you declare (for example with `resolutionStrategy.force`). Check the resolved version with `dependencies`.
- `slf4j-api` must be on the classpath. An SLF4J implementation such as [`slf4j-simple` 2.0.17](https://mvnrepository.com/artifact/org.slf4j/slf4j-simple/2.0.17) or [`logback-classic` 1.4.14](https://mvnrepository.com/artifact/ch.qos.logback/logback-classic/1.4.14) brings in a matching `slf4j-api`. Avoid declaring `slf4j-api` directly: a 2.x declaration overrides the 1.x API that a binding such as `log4j-slf4j-impl` expects, and then its logging silently stops.

**When using the fat JAR** (standalone scripts or CLI tools without a build system):
- No additional dependencies required - all dependencies are bundled. The bundled `protobuf-java` is 4.33.0. If your application uses protobuf-java 3.x, use the regular JAR with your build tool instead, because the bundled 4.x protobuf classes take precedence over yours when the fat JAR comes first on the classpath.

**When shrinking or obfuscating with ProGuard or R8**: keep `com.databricks.zerobus.**`
(for example `-keep class com.databricks.zerobus.** { *; }`). The native library binds the SDK's
native methods and the classes it calls back by name, so renamed or removed members make it fail
to load.

**When using the regular JAR as a file on the classpath** (without Maven or Gradle):
- [`protobuf-java` 4.33.0](https://mvnrepository.com/artifact/com.google.protobuf/protobuf-java/4.33.0)
- [`slf4j-api` 2.0.17](https://mvnrepository.com/artifact/org.slf4j/slf4j-api/2.0.17)
- An SLF4J implementation such as [`slf4j-simple` 2.0.17](https://mvnrepository.com/artifact/org.slf4j/slf4j-simple/2.0.17) or [`logback-classic` 1.4.14](https://mvnrepository.com/artifact/ch.qos.logback/logback-classic/1.4.14)

**When using Arrow Flight ingestion (`ZerobusArrowStream`)** — additional dependencies, opt-in:
- [`arrow-vector` 17.0.0](https://mvnrepository.com/artifact/org.apache.arrow/arrow-vector/17.0.0)
- [`arrow-memory-netty` 17.0.0](https://mvnrepository.com/artifact/org.apache.arrow/arrow-memory-netty/17.0.0)
- JDK 9+ also requires `--add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.nio=org.apache.arrow.memory.core` on the launcher (see [`examples/arrow/README.md`](https://github.com/databricks/zerobus-sdk/blob/main/java/examples/arrow/README.md#jvm-module-flags-jdk-9))

```xml
<dependency>
    <groupId>org.apache.arrow</groupId>
    <artifactId>arrow-vector</artifactId>
    <version>17.0.0</version>
</dependency>
<dependency>
    <groupId>org.apache.arrow</groupId>
    <artifactId>arrow-memory-netty</artifactId>
    <version>17.0.0</version>
</dependency>
```

**When ingesting Avro record objects (`ZerobusAvroStream`, Beta)** — additional dependency, opt-in, and requires **Java 11+** at runtime (Apache Avro 1.12 is compiled for Java 11). The pre-encoded `byte[]` path needs neither:
- [`avro` 1.12.2](https://mvnrepository.com/artifact/org.apache.avro/avro/1.12.2)

```xml
<dependency>
    <groupId>org.apache.avro</groupId>
    <artifactId>avro</artifactId>
    <version>1.12.2</version>
</dependency>
```

### Build Requirements (only for building from source)

- **Java**: 8 or higher to run a published JAR. Building and testing from source requires JDK 11 or higher.
- **Maven**: 3.6 or higher - [Download Maven](https://maven.apache.org/download.cgi)
- **Protocol Buffers Compiler** (`protoc`): not needed on your `PATH` to build the SDK. Maven downloads the `protoc` version set in the POM. Compiling your own schemas needs a standalone `protoc`; see [Define Your Protocol Buffer Schema](#define-your-protocol-buffer-schema).

## Shading

Maven Shade is tested for relocating the entire `com.databricks.zerobus` package. Other shading tools
that relocate class references and class-name strings should work. Shading avoids class-name
collisions, for example when generated classes from an application use the same package, and can
isolate separate SDK copies.

The unrelocated package tries `java.library.path` first; relocated copies skip it. Both then look
for the matching native library beside `NativeLoader` in its `file:` archive or directory, or in a
jar-style code-source URL ending in `!/` (including nested layouts whose URL handler supports
relative entry lookup). The code-source resource wins when present. If it is absent or that layout
cannot be resolved, the loader falls back to the defining classloader's resource lookup, so the
classes JAR and a separate native JAR can share a classpath. Resource entries under `/native/**`
keep their paths and must remain available.

Classloader fallback follows the classloader's normal resource ordering. Make sure it resolves this
SDK's native resource rather than an incompatible parent copy; separate classloaders do not change
parent-first resource ordering.

Java SDK 1.13.0 requires JNI ABI 10 exactly. If you supply a native library through
`java.library.path`, replace it with a matching ABI 10 build before upgrading, or remove it from the
path so the JAR's bundled library is used.

## Quick Start User Guide

### Prerequisites

Before using the SDK, you need a Databricks workspace URL, a Delta table, and a service principal. See the [monorepo prerequisites](https://github.com/databricks/zerobus-sdk/blob/main/README.md#prerequisites) for detailed setup instructions.

### Building Your Application

#### Option 1: Using Maven Central (Recommended)

**Regular JAR (with dependency management):**

Add the SDK as a dependency in your `pom.xml`:

```xml
<dependencies>
    <dependency>
        <groupId>com.databricks</groupId>
        <artifactId>zerobus-ingest-sdk</artifactId>
        <version>1.4.0</version>
    </dependency>
    <dependency>
        <groupId>com.google.protobuf</groupId>
        <artifactId>protobuf-java</artifactId>
        <version>4.33.0</version>
    </dependency>
</dependencies>
```

Or with Gradle (`build.gradle`):

```groovy
dependencies {
    implementation 'com.databricks:zerobus-ingest-sdk:1.4.0'
    implementation 'com.google.protobuf:protobuf-java:4.33.0'
}
```

Add an SLF4J implementation. It brings in `slf4j-api`, which the SDK uses:

```xml
<dependency>
    <groupId>org.slf4j</groupId>
    <artifactId>slf4j-simple</artifactId>
    <version>2.0.17</version>
</dependency>
```

**Fat JAR (with all dependencies bundled):**

If you prefer the self-contained fat JAR with all dependencies included:

```xml
<dependencies>
    <dependency>
        <groupId>com.databricks</groupId>
        <artifactId>zerobus-ingest-sdk</artifactId>
        <version>1.4.0</version>
        <classifier>jar-with-dependencies</classifier>
    </dependency>
</dependencies>
```

Or with Gradle:

```groovy
dependencies {
    implementation 'com.databricks:zerobus-ingest-sdk:1.4.0:jar-with-dependencies'
}
```

**Note:** The fat JAR is typically not needed for Maven/Gradle projects. Use the regular JAR (without classifier) unless you have a specific reason to bundle all dependencies.

#### Option 2: Build from Source

Clone and build the SDK:

```bash
git clone https://github.com/databricks/zerobus-sdk.git
cd zerobus-sdk/java
mvn clean package -Dzerobus.skipNativeLibCheck=true
```

`-Dzerobus.skipNativeLibCheck=true` compiles the Java sources without staging JNI
libraries. The JARs in `target/` do not include native libraries and cannot ingest
until you either install a published artifact from Maven Central, or stage the JNI
libraries under `src/main/resources/native/` and run Maven without that flag.

A release build (natives staged, no skip flag) generates two JAR files in `target/`:

- **Regular JAR**: `zerobus-ingest-sdk-1.4.0.jar` (~12MB, includes native libraries)
  - Contains only the SDK classes
  - Requires all dependencies on the classpath

- **Fat JAR**: `zerobus-ingest-sdk-1.4.0-jar-with-dependencies.jar` (~19MB, includes native libraries + all dependencies)
  - Contains SDK classes plus all dependencies bundled
  - Self-contained, easier to deploy

**Which JAR to use?**
- **Regular JAR**: When using Maven/Gradle (recommended)
- **Fat JAR**: For standalone scripts or CLI tools without a build system

### Create Your Application Project

#### Using Maven

Create a new Maven project:

```bash
mkdir my-zerobus-app
cd my-zerobus-app
```

Create `pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
                             http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.example</groupId>
    <artifactId>my-zerobus-app</artifactId>
    <version>1.0-SNAPSHOT</version>

    <properties>
        <maven.compiler.source>1.8</maven.compiler.source>
        <maven.compiler.target>1.8</maven.compiler.target>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    </properties>

    <dependencies>
        <!-- Zerobus SDK -->
        <dependency>
            <groupId>com.databricks</groupId>
            <artifactId>zerobus-ingest-sdk</artifactId>
            <version>1.4.0</version>
        </dependency>

        <!-- protobuf-java runtime the SDK is built against; with SDK v1.9.0 or later you can declare 3.25.x instead -->
        <dependency>
            <groupId>com.google.protobuf</groupId>
            <artifactId>protobuf-java</artifactId>
            <version>4.33.0</version>
        </dependency>

        <!-- SLF4J implementation (brings in the slf4j-api the SDK uses) -->
        <dependency>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-simple</artifactId>
            <version>2.0.17</version>
        </dependency>
    </dependencies>
</project>
```

Create project structure:

```bash
mkdir -p src/main/java/com/example
mkdir -p src/main/proto
```

#### Define Your Protocol Buffer Schema

Create `src/main/proto/record.proto`:

```protobuf
syntax = "proto2";

package com.example;

option java_package = "com.example.proto";
option java_outer_classname = "Record";

message AirQuality {
    optional string device_name = 1;
    optional int32 temp = 2;
    optional int64 humidity = 3;
}
```

**Compile the protobuf** with a standalone `protoc` installed locally. Use the release that matches the protobuf-java runtime your application declares: 33.0 for 4.33.0, or 25.x for 3.25.x (see [Dependencies](#dependencies)). [Download protoc](https://github.com/protocolbuffers/protobuf/releases)

```bash
protoc --java_out=src/main/java src/main/proto/record.proto
```

This generates `src/main/java/com/example/proto/Record.java`.

### Generate Protocol Buffer Schema from Unity Catalog (Alternative)

Instead of manually writing and compiling your protobuf schema, you can automatically generate it from an existing Unity Catalog table schema using the included `GenerateProto` tool.

#### Using the Proto Generation Tool

The `GenerateProto` tool fetches your table schema from Unity Catalog and generates a corresponding proto2 definition file with the correct type mappings.

**First, download the fat JAR:**

The proto generation tool requires the fat JAR (all dependencies included):

```bash
# Download from Maven Central
wget https://repo1.maven.org/maven2/com/databricks/zerobus-ingest-sdk/1.4.0/zerobus-ingest-sdk-1.4.0-jar-with-dependencies.jar

# Or if you built from source, it's in target/
# cp target/zerobus-ingest-sdk-1.4.0-jar-with-dependencies.jar .
```

**Run the tool:**

```bash
java -jar zerobus-ingest-sdk-1.4.0-jar-with-dependencies.jar \
  --uc-endpoint "<your-databricks-workspace-url>" \
  --client-id "your-service-principal-application-id" \
  --client-secret "your-service-principal-secret" \
  --table "main.default.air_quality" \
  --output "src/main/proto/record.proto" \
  --proto-msg "AirQuality"
```

**Parameters:**
- `--uc-endpoint`: Your workspace URL from the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
- `--client-id`: Service principal application ID
- `--client-secret`: Service principal secret
- `--table`: Fully qualified table name (catalog.schema.table)
- `--output`: Output path for the generated proto file
- `--proto-msg`: (Optional) Name for the protobuf message (defaults to table name)

**Example:**

For a table defined as:
```sql
CREATE TABLE main.default.air_quality (
    device_name STRING,
    temp INT,
    humidity BIGINT
)
USING DELTA;
```

Running the generation tool will create `src/main/proto/record.proto`:
```protobuf
syntax = "proto2";

message AirQuality {
    optional string device_name = 1;
    optional int32 temp = 2;
    optional int64 humidity = 3;
}
```

The tool writes a proto2 message only. It does not emit `package`, `java_package`,
or `java_outer_classname`. Add those yourself if you need a Java package, then
compile as shown above:
```bash
protoc --java_out=src/main/java src/main/proto/record.proto
```

**Type Mappings:**

The tool automatically maps Unity Catalog types to proto2 types:

| Delta Type | Proto2 Type |
|-----------|-------------|
| INT, SMALLINT, SHORT | int32 |
| BIGINT, LONG | int64 |
| FLOAT | float |
| DOUBLE | double |
| STRING, VARCHAR | string |
| BOOLEAN | bool |
| BINARY | bytes |
| DATE | int32 |
| TIMESTAMP | int64 |
| ARRAY\<type\> | repeated type |
| MAP\<key, value\> | map\<key, value\> |

`STRUCT` columns are not generated. Map those fields by hand if needed.

**Benefits:**
- No manual schema creation required
- Ensures schema consistency between your table and protobuf definitions
- Automatically handles ARRAY and MAP columns (`STRUCT` is not generated)
- Reduces errors from manual type mapping
- No need to clone the repository - runs directly from the SDK JAR

For detailed documentation and examples, see [tools/README.md](https://github.com/databricks/zerobus-sdk/blob/main/java/tools/README.md).

#### 4. Write Your Client Code

> The idiomatic flow is **ingest in a loop, then `flush()`** once at the end. See
> [Acknowledgments and throughput](#acknowledgments-and-throughput) below the example for
> how acknowledgment works and when to use `waitForOffset()` or an `AckCallback`.

Create `src/main/java/com/example/ZerobusClient.java`. It reads the connection settings from
environment variables; see the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the `ZEROBUS_SERVER_ENDPOINT` and `DATABRICKS_WORKSPACE_URL` formats on each cloud:

```java
package com.example;

import com.databricks.zerobus.*;
import com.example.proto.Record.AirQuality;

public class ZerobusClient {
    public static void main(String[] args) throws Exception {
        // Configuration
        String serverEndpoint = System.getenv("ZEROBUS_SERVER_ENDPOINT");
        String workspaceUrl = System.getenv("DATABRICKS_WORKSPACE_URL");
        String tableName = System.getenv("ZEROBUS_TABLE_NAME");
        String clientId = System.getenv("DATABRICKS_CLIENT_ID");
        String clientSecret = System.getenv("DATABRICKS_CLIENT_SECRET");

        try (ZerobusSdk sdk = new ZerobusSdk(serverEndpoint, workspaceUrl);
             ZerobusProtoStream stream = sdk.streamBuilder()
                 .table(tableName)
                 .oauth(clientId, clientSecret)
                 .compiledProto(AirQuality.getDescriptor().toProto())
                 .build()
                 .join()) {
            // Ingest in a loop. ingestRecordOffset() returns as soon as the record is
            // queued; the SDK sends it and tracks its acknowledgment in the background.
            for (int i = 0; i < 100; i++) {
                AirQuality record = AirQuality.newBuilder()
                    .setDeviceName("sensor-" + (i % 10))
                    .setTemp(20 + (i % 15))
                    .setHumidity(50 + (i % 40))
                    .build();

                stream.ingestRecordOffset(record); // returns immediately
            }

            // Confirm everything is durably committed with one barrier.
            stream.flush();

            System.out.println("Successfully ingested 100 records!");
        }
    }
}
```

#### Compile and Run

**Using Maven:**

```bash
# First, compile the proto file to generate Java classes
protoc --java_out=src/main/java src/main/proto/record.proto

# Set the connection settings
export ZEROBUS_SERVER_ENDPOINT="<your-zerobus-server-endpoint>"
export DATABRICKS_WORKSPACE_URL="<your-databricks-workspace-url>"
export ZEROBUS_TABLE_NAME="main.default.air_quality"
export DATABRICKS_CLIENT_ID="<your-oauth-client-id>"
export DATABRICKS_CLIENT_SECRET="<your-oauth-client-secret>"

# Compile and run
mvn compile
mvn exec:java -Dexec.mainClass="com.example.ZerobusClient"
```

**Or build as standalone JAR:**

```bash
# Generate proto classes
protoc --java_out=src/main/java src/main/proto/record.proto

# Package into executable JAR (add maven-shade-plugin to pom.xml)
mvn package

# Run the JAR
java -jar target/my-zerobus-app-1.0-SNAPSHOT.jar
```

**Using downloaded JAR (without Maven):**

```bash
# Generate proto classes
protoc --java_out=src/main/java src/main/proto/record.proto

# Compile
javac -cp "lib/*" -d out src/main/java/com/example/ZerobusClient.java src/main/java/com/example/proto/Record.java

# Run
java -cp "lib/*:out" com.example.ZerobusClient
```

You should see output like:
```
Successfully ingested 100 records!
```

### Acknowledgments and throughput

Ingestion is asynchronous. `ingestRecordOffset()` returns as soon as the record is queued;
the SDK sends it and tracks its acknowledgment in the background. To confirm records are
durably committed, call `flush()` — it returns once everything queued so far is
acknowledged. The idiomatic flow is **ingest in a loop, then `flush()`** (once for a
bounded batch, or periodically for a long-running stream); or register an
[`AckCallback`](#ackcallback-interface) to be notified as records commit.

Each ingest also returns the record's offset, and `waitForOffset(offset)` blocks until that
offset is acknowledged — handy when a specific record must be confirmed before continuing
(acks are ordered, so waiting on the last offset confirms the whole run). Just avoid calling
`waitForOffset()` (or `.join()` on the deprecated per-record future) after every record in a
tight loop, since that limits throughput to one record per round-trip.

## Usage Examples

The `examples/` directory contains complete working examples organized by stream type:

```
examples/
├── README.md              # Overview and comparison
├── proto/                 # ZerobusProtoStream examples
│   ├── README.md
│   ├── SingleRecordExample.java
│   └── BatchIngestionExample.java
├── json/                  # ZerobusJsonStream examples
│   ├── README.md
│   ├── SingleRecordExample.java
│   └── BatchIngestionExample.java
├── arrow/                 # ZerobusArrowStream example
│   ├── README.md
│   └── ArrowIngestionExample.java
└── legacy/                # ZerobusStream (deprecated)
    └── LegacyStreamExample.java
```

### Creating Streams (Stream Builder)

`ZerobusSdk.streamBuilder()` is the recommended way to create a stream. It exposes a single fluent
API for all stream types and mirrors the Rust SDK's `stream_builder()`:

```java
// Protocol Buffer
try (ZerobusProtoStream protoStream = sdk.streamBuilder()
        .table("catalog.schema.table")
        .oauth(clientId, clientSecret)
        .compiledProto(MyProto.getDescriptor().toProto())
        .build()
        .join()) {
    // ingest...
}

// JSON
try (ZerobusJsonStream jsonStream = sdk.streamBuilder()
        .table("catalog.schema.table")
        .oauth(clientId, clientSecret)
        .json()
        .build()
        .join()) {
    // ingest...
}

// Arrow Flight
try (ZerobusArrowStream arrowStream = sdk.streamBuilder()
        .table("catalog.schema.table")
        .oauth(clientId, clientSecret)
        .arrow(schema)
        .build()
        .join()) {
    // ingest...
}

// Avro (Beta; record objects need Java 11+ and org.apache.avro:avro)
try (ZerobusAvroStream avroStream = sdk.streamBuilder()
        .table("catalog.schema.table")
        .oauth(clientId, clientSecret)
        .avro(schemaJson)
        .build()
        .join()) {
    // ingest...
}
```

Stream configuration is set directly on the builder (for example `.maxInflightRecords(50000)`,
`.recovery(true)`, `.recoveryRetries(5)`). Arrow-specific options such as `.maxInflightBatches(...)`
and `.ipcCompression(...)` are available after calling `.arrow(...)`.

> **Note:** `createJsonStream`, `createProtoStream`, and `createArrowStream` are deprecated in favor
> of `streamBuilder()` and will be removed in the next major release.

### Protocol Buffers Examples

Best for production systems with type safety and schema validation:

```bash
# Single record ingestion
cd examples
SDK_JAR=$(ls ../target/zerobus-ingest-sdk-*-jar-with-dependencies.jar | head -n 1)

# Generate proto class and compile examples
protoc --java_out=proto proto/air_quality.proto
javac -d . -cp "$SDK_JAR" \
  proto/com/databricks/zerobus/examples/proto/AirQualityProto.java \
  proto/SingleRecordExample.java \
  proto/BatchIngestionExample.java

# Run single record example
java -cp ".:$SDK_JAR" \
  com.databricks.zerobus.examples.proto.SingleRecordExample

# Run batch example
java -cp ".:$SDK_JAR" \
  com.databricks.zerobus.examples.proto.BatchIngestionExample
```

### JSON Examples

Best for rapid prototyping and flexible schemas. No Protocol Buffer types required:

```bash
cd examples
SDK_JAR=$(ls ../target/zerobus-ingest-sdk-*-jar-with-dependencies.jar | head -n 1)
javac -d . -cp "$SDK_JAR" \
  json/SingleRecordExample.java \
  json/BatchIngestionExample.java
java -cp ".:$SDK_JAR" \
  com.databricks.zerobus.examples.json.SingleRecordExample
```

**Clean JSON API** - use the stream builder for a simplified experience:

```java
try (ZerobusJsonStream stream = sdk.streamBuilder()
        .table(tableName)
        .oauth(clientId, clientSecret)
        .json()
        .build()
        .join()) {
    stream.ingestRecordOffset("{\"field\": \"value\"}");
    stream.flush();
}
```

See [`examples/README.md`](https://github.com/databricks/zerobus-sdk/blob/main/java/examples/README.md) for detailed documentation.

### Arrow Flight Examples

Best for columnar data, wide/numeric schemas, or applications that already produce Apache Arrow `VectorSchemaRoot` batches (Spark, pandas via PyArrow bridges, columnar gateways). Requires the `arrow-vector` and `arrow-memory-netty` dependencies plus the JDK 9+ `--add-opens` flags (see [Dependencies](#dependencies) and [`examples/arrow/README.md`](https://github.com/databricks/zerobus-sdk/blob/main/java/examples/arrow/README.md)):

```bash
cd examples
ARROW_CP=$(echo ../target/arrow-deps/*.jar | tr ' ' ':')
javac -d . -cp "../target/classes:$ARROW_CP" arrow/ArrowIngestionExample.java
java --add-opens=java.base/java.nio=ALL-UNNAMED \
     --add-opens=java.base/java.nio=org.apache.arrow.memory.core \
     -cp ".:../target/zerobus-ingest-sdk-*-jar-with-dependencies.jar:$ARROW_CP" \
     com.databricks.zerobus.examples.arrow.ArrowIngestionExample
```

The bundled example opens three streams in sequence — one per IPC compression codec (`NONE`, `LZ4_FRAME`, `ZSTD`) — and ingests 10 batches × 10 rows on each, demonstrating the full `ingestBatch` → `waitForOffset` → `flush` → `close` lifecycle.

```java
Schema schema = new Schema(Arrays.asList(
    Field.nullable("device_name", ArrowType.LargeUtf8.INSTANCE),
    Field.nullable("temp", new ArrowType.Int(32, true))));

try (ZerobusArrowStream stream = sdk.streamBuilder()
        .table(tableName)
        .oauth(clientId, clientSecret)
        .arrow(schema)
        .build()
        .join();
     VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
    // populate batch...
    stream.ingestBatch(batch);
    stream.flush();
}
```

### Avro Examples

*(Beta.)* Best when your data is already Avro-native. Declare the writer schema as JSON, then ingest
`GenericRecord` objects (encoded against the schema) or pre-encoded Avro datums (`byte[]`). Ingesting
`GenericRecord`s requires **Java 11+** and the `org.apache.avro:avro` dependency; the `byte[]` path
needs neither.

```java
String schemaJson = "{\"type\":\"record\",\"name\":\"Order\",\"fields\":["
    + "{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"customer\",\"type\":\"string\"}]}";
Schema schema = new Schema.Parser().parse(schemaJson);

try (ZerobusAvroStream stream = sdk.streamBuilder()
        .table(tableName)
        .oauth(clientId, clientSecret)
        .avro(schemaJson)
        .build()
        .join()) {
    for (Order order : orders) {
        GenericRecord record = new GenericData.Record(schema);
        record.put("id", order.id);
        record.put("customer", order.customer);
        stream.ingestRecordOffset(record);     // GenericRecord, or a pre-encoded byte[]
    }
    stream.flush();                            // confirm durability once, not per record
}
```

A pre-encoded `byte[]` must be a **bare** Avro binary datum written with the writer schema. Framed
forms — Avro container files, single-object encoding, and Confluent-framed bytes — are not accepted.

Build records with the Java value each Avro type expects. Date/time, `decimal`, and `uuid` logical
types also accept their raw underlying primitive.

| Avro type | Java value |
|-----------|------------|
| boolean / int / long / float / double | `Boolean` / `Integer` / `Long` / `Float` / `Double` |
| string | `String` |
| bytes | `java.nio.ByteBuffer` |
| record / array / map | `GenericRecord` / `java.util.List` / `java.util.Map<String,?>` |
| enum | `GenericData.EnumSymbol` |
| fixed | `GenericData.Fixed` |
| union | the branch value (resolved by its Java type); `null` for a null branch |
| date | `java.time.LocalDate` |
| time-millis / time-micros | `java.time.LocalTime` |
| timestamp-millis / timestamp-micros | `java.time.Instant` |
| local-timestamp-millis / local-timestamp-micros | `java.time.LocalDateTime` |
| decimal | `java.math.BigDecimal` |
| uuid | `java.util.UUID` |

Notes: a `BigDecimal` may have fewer fractional digits than the schema scale but not more (Avro
won't round) and must fit the precision. Schema defaults are **not** applied to unset fields of a
`GenericData.Record` — set every field, or use `GenericRecordBuilder`. Each record's schema (nested
records included) must match the writer schema: field order matters and the namespace must match,
though metadata such as `avro.java.string` or docs is ignored.

---

## Persistent Streams (Beta)

A persistent (Eos) stream records its identity and committed offset on the server. After a
restart, you resume the same stream by its stream ID.

Persistent streams support JSON and Protocol Buffer records. They authenticate with OAuth or a
custom `HeadersProvider`. They do not support Arrow Flight, Avro, or external-IdP federation.

> **Beta.** The persistent stream API can change in a minor release.

```java
PersistentStreamBuilder.PersistentJsonStreamBuilder builder = sdk.persistentStreamBuilder()
        .table("catalog.schema.events")
        .oauth(clientId, clientSecret)
        .json();

// First run: create a stream. The server assigns the stream ID.
// Later runs: resume the stream with the saved stream ID.
String savedId = System.getenv("ZEROBUS_PERSISTENT_STREAM_ID");
ZerobusPersistentJsonStream stream;
if (savedId != null) {
    stream = builder.resume(savedId).join(); // use the same table and record format
    System.out.println(stream.getResumeWatermark()); // committed offset, or Optional.empty
} else {
    stream = builder.build().join();
    System.out.println("Save this stream ID to resume later: " + stream.getStreamId());
}

// Each ingestRecordOffset() call uses one offset, so records.get(i) has offset i.
// The records up to the committed offset are already in the table: send only the rest.
long next = stream.getResumeWatermark().map(w -> w + 1).orElse(0L);
for (long i = next; i < records.size(); i++) {
    stream.ingestRecordOffset(records.get((int) i));
}
stream.flush();
stream.close(); // ends this connection only; the stream stays available to resume
```

Run the program once with no stream ID. Save the printed stream ID. After a restart, run it
again with the saved ID. `getResumeWatermark()` is the offset before the first record this stream
numbers, captured when it opened: the committed offset on a resume, `seed - 1` on a create with a
seed above 0 (also on a resume of such a stream before its first commit), and empty otherwise. A
new stream without a seed is empty. The snippet uses one builder for `build()` and `resume()`, so
that builder must not call `offsetIdSeed()`: `resume()` throws `IllegalStateException` when a seed
is set.

For Protocol Buffer records, call `compiledProto(descriptorProto)` instead of `json()`. It returns
a builder for a `ZerobusPersistentProtoStream`.

To start a new stream at an offset other than 0, call `offsetIdSeed(seed)` on the builder before
`build()`. The seed must be from 0 to 2^62. The first record of the new stream gets offset `seed`,
and, for a seed above 0, `getResumeWatermark()` returns `seed - 1`. Only `build()` uses the seed:
`resume()` throws `IllegalStateException` when a seed is set, even when it is 0, because a resumed
stream continues after its committed offset. Each `ingestRecordOffset()` or `ingestRecordsOffset()`
call takes the next offset from `seed` on; a batch takes one offset for all its records. To replay
by your source's numbers, send one record per `ingestRecordOffset()` call, or keep your own map from
batch offsets to source positions. A server without seed support ignores a seed above 0, and the
stream then fails on its first record. A resume of that stream returns an empty watermark and
numbers from 0, so stop there instead of replaying by your source's numbers, as
`examples/json/PersistentStreamExample.java` does. Call `resume()` on a builder that has no
`offsetIdSeed()`, as the recovery steps below do.

### Recovering after a failure

Save the stream ID as soon as `build()` returns, before you ingest any record. If the process
stops before you save it, you cannot resume the stream.

A persistent stream has no `getUnackedRecords()` and no `recreateStream()`. To recover, follow
these steps:

1. Close the failed stream with `close()`. Try-with-resources does this for you. If the failure
   left records unacknowledged, `close()` throws it; the native stream is released either way. A
   `flush()` or `waitForOffset()` timeout does not close the stream.
2. Call `resume(streamId)` with the same table and record format, on a builder without
   `offsetIdSeed()`.
3. Read `getResumeWatermark()`. This is the last offset the server committed, or empty if it
   committed nothing. For a stream created with a seed above 0, it is `seed - 1` until the first
   record commits.
4. Send again every record that your source holds after that offset. If `getResumeWatermark()`
   is empty, send again every record; for a stream you created with a seed above 0, an empty
   watermark means the server ignored the seed, so stop instead (see above).

The SDK does not store your records. Your application must know which of its records match
which offsets, for example by storing its own source position with each batch.

Use one process per stream ID. The SDK does not check whether another client has resumed the
same stream.

`PersistentStreamBuilder` has the same shared setters as `StreamBuilder`: `table`, `oauth`,
`headersProvider`, `recovery`, `recoveryTimeoutMs`, `recoveryBackoffMs`, `recoveryRetries`,
`createRetries`, `serverLackOfAckTimeoutMs`, `flushTimeoutMs`, `maxInflightRecords`, and
`ackCallback`. Unset values use the SDK defaults. Of `oauth` and `headersProvider`, the last call
wins.

`createRetries` sets the retries of the first open, which is `build()` or `resume()`. While it is
unset, a persistent `build()` is retried up to `recoveryRetries` times when `recovery` is on, and
makes one attempt when it is off. A retry of `build()` is not idempotent: the create request
carries no client-supplied ID, so if the server creates the stream and its response is lost, the
retry creates a second stream and you never receive the first one. A retry of `resume(streamId)`
reuses the stream ID and is safe. To make `build()` a single attempt, set `createRetries(0)` on
the builder. That also makes `resume()` on the same builder a single attempt, so call `resume()`
on a builder without it. Reconnects of an open stream keep following `recoveryRetries`.

Give `resume()` enough retries to outlast the earlier session: right after a crash, a resume can be
refused until that session closes. With the default backoff, 30 retries wait 60 to 120 s.

```java
PersistentStreamBuilder.PersistentJsonStreamBuilder createBuilder =
    sdk.persistentStreamBuilder().table(table).oauth(id, secret).createRetries(0).json();
PersistentStreamBuilder.PersistentJsonStreamBuilder resumeBuilder =
    sdk.persistentStreamBuilder().table(table).oauth(id, secret).createRetries(30).json();
```

See [`setCreateRetries`](#set-create-retries) for retry timing and attempt timeouts.

`ZerobusPersistentJsonStream` and `ZerobusPersistentProtoStream` have the same
`ingestRecordOffset()` and `ingestRecordsOffset()` overloads as `ZerobusJsonStream` and
`ZerobusProtoStream`, and also `waitForOffset()`, `flush()`, `close()`, `isClosed()`,
`getStreamId()`, and `getResumeWatermark()`. They have no `getUnacked*()` methods and no
future-based `ingestRecord()`.

See [`examples/json/PersistentStreamExample.java`](examples/json/PersistentStreamExample.java). It
reads the optional `ZEROBUS_PERSISTENT_STREAM_ID` and `ZEROBUS_OFFSET_ID_SEED` environment variables.

---

## Authentication

OAuth client credentials are the default authentication mechanism. To authenticate with a
personal access token, use `personalAccessToken(...)` (see
[Personal access token](#personal-access-token-private-preview)). For custom identity providers or
externally managed credentials, implement `HeadersProvider`:

```java
HeadersProvider provider = () -> {
    Map<String, String> headers = new HashMap<>();
    headers.put("authorization", "Bearer " + fetchToken());
    headers.put("x-databricks-zerobus-table-name", tableName);
    return headers;
};

try (ZerobusJsonStream stream = sdk.streamBuilder()
        .table(tableName)
        .headersProvider(provider)
        .json()
        .build()
        .join()) {
    // ingest...
}
```

A `user-agent` value returned by a `HeadersProvider` is sent before the SDK value in the same
header. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and
the server drops a non-ASCII `user-agent`. If it holds a `producer/` token, the server uses that
token, not the one set with `producerId(...)`.

The same provider works with the builder's `compiledProto()`, `avro()`, and `arrow()` format
selectors.
Providers may override `invalidate()` to clear cached credentials after an authentication
rejection. Implementations must be thread-safe because the SDK can invoke them from internal
threads during creation and recovery.

### External-IdP federation (e.g. Entra ID)

Use `federatedAuth(FederatedToken)` to authenticate with a token from an external identity
provider instead of a Databricks OAuth secret. You provide an `IdpTokenSupplier` that returns the
current IdP token. The SDK exchanges it for a Zerobus-scoped Databricks token (RFC 8693 token
exchange), caches the exchanged token, and refreshes it before it expires. The federation policy
must already be configured in Databricks.

```java
IdpTokenSupplier idpToken = () -> fetchEntraIdToken(); // return the current IdP access token

// Account-level federation: no Databricks service principal. The identity is synced into
// Databricks through automatic identity management.
FederatedToken auth = FederatedToken.accountLevel(idpToken);

// Workload identity federation: a Databricks service principal with a federation policy and no
// secret, named by its client ID.
FederatedToken workloadAuth = FederatedToken.workloadIdentity(idpToken, spClientId);

try (ZerobusJsonStream stream = sdk.streamBuilder()
        .table(tableName)
        .federatedAuth(auth)
        .json()
        .build()
        .join()) {
    // ingest...
}
```

`federatedAuth` works with every format selector (`json()`, `compiledProto()`, `avro()`, and
`arrow()`), and `recreateStream` reuses the stream's `FederatedToken`.

- **Reuse one `FederatedToken` per identity.** Exchanged Databricks tokens are cached per table.
  For account-level federation the cache is per `FederatedToken` instance, so a new instance, even
  with the same supplier, mints its own token. For workload identity federation it is per service
  principal client ID, so two instances with the same client ID share a token.
- **The supplier is called only when a token must be minted** (on a cache miss or a proactive
  refresh), not on every request. It runs on an SDK thread, so it may call the identity provider
  over the network, but a slow supplier delays stream creation and recovery.
- **Errors:** an exception from `getToken()` is treated as retryable. Throw
  `NonRetriableException` for a permanent failure. Returning `null` or an empty string, or
  throwing an `Error`, is also a non-retryable error.
- **Set timeouts on the IdP request.** The SDK can't interrupt `getToken()`, and the recovery
  timeout does not bound it. Set connect and read timeouts on the IdP request so a hung call can't
  stall stream creation. While a call is stuck, the stream waits for it instead of starting
  another one.
- Implementations must be thread-safe: the SDK may call the supplier concurrently for streams on
  different tables.

See [`examples/json/FederatedAuthExample.java`](examples/json/FederatedAuthExample.java) for a
complete example.

### Personal access token (Private Preview)

> **Private Preview.** PAT authentication for Zerobus requires server-side enablement.

Use `personalAccessToken(String)` to authenticate with a Databricks personal access token (PAT).
Create the PAT with the `zerobus` API scope in the workspace that the Zerobus endpoint belongs to.
The SDK sends it as a bearer token when it creates or recovers a stream. It does not exchange,
cache, or refresh the token. Once the token expires or is revoked, creating or recovering a stream
fails with `NonRetriableException`.

```java
String token = System.getenv("DATABRICKS_TOKEN");

try (ZerobusJsonStream stream = sdk.streamBuilder()
        .table(tableName)
        .personalAccessToken(token)
        .json()
        .build()
        .join()) {
    for (String record : records) {
        stream.ingestRecordOffset(record); // queue only; do not wait per record
    }
    stream.flush(); // wait once for all pending acknowledgments
}
```

`personalAccessToken` works with the `json()`, `compiledProto()`, and `avro()` format selectors,
and `recreateStream` reuses the stream's token. Arrow Flight streams do not support PAT
authentication yet: `arrow(...).build()` throws `IllegalStateException`, so use `oauth(...)`,
`federatedAuth(...)`, or a `HeadersProvider` for them. The `ZerobusSdk` constructor still needs the
workspace URL, but PAT authentication does not use it.

`personalAccessToken` throws `NullPointerException` for a `null` token and
`IllegalArgumentException` for a blank one. Of `oauth(...)`, `headersProvider(...)`,
`federatedAuth(...)`, and `personalAccessToken(...)`, the last call wins. The SDK never logs the
token.

See [`examples/json/PatAuthExample.java`](examples/json/PatAuthExample.java) for a complete example.

### TLS Configuration

By default the SDK trusts the operating system's CA certificates. To trust a private CA, present a
client certificate for mutual TLS, or check the server certificate against a different name, pass
`TlsOptions` to a `ZerobusSdk` built with `ZerobusSdk.builder()`. These settings apply to the gRPC connection to the Zerobus endpoint only. OAuth and federated token
requests to the workspace URL trust the operating system's CA certificates and the SDK's bundled
public roots, ignore TlsOptions, and present no client certificate. A workspace behind a private CA
must therefore be trusted by the operating system.

```java
TlsOptions tls = TlsOptions.builder()
    .trustSystemRoots(false)
    .addCaCertificateFile("/etc/zerobus/ca.pem")
    .clientIdentityFiles("/etc/zerobus/tls.crt", "/etc/zerobus/tls.key")
    .domainName("zerobus.example.com")
    .build();

try (ZerobusSdk sdk = ZerobusSdk.builder()
        .serverEndpoint(serverEndpoint)
        .unityCatalogEndpoint(workspaceUrl)
        .tlsOptions(tls)
        .build()) {
    // Create streams with sdk.streamBuilder()
}
```

- `trustSystemRoots(false)` trusts only the CA certificates you add. At least one CA certificate
  is required in that case.
- `addCaCertificatePem(...)` and `clientIdentityPem(certPem, keyPem)` take PEM text instead of
  paths. Use them when the certificates come from a secret store rather than the file system.
- `domainName(...)` checks the server certificate against a name other than the endpoint host. Pass
  a DNS name or an IP address, for example `zerobus.example.com`, not a URL. A value with a scheme,
  a port, a path or query, brackets, whitespace, or a control character fails with
  `IllegalArgumentException` when the builder is called. Another malformed name can pass this check
  but fail with a `NonRetriableException` that names the value when the SDK sets up TLS for a new
  connection.

Certificate files are read each time the SDK opens a connection, so a rotated certificate takes
effect without restarting the process. Replace the certificate and its key together, for example by
writing both into a new directory and switching a symbolic link to it, as Kubernetes secret volumes
do. Use absolute paths.

A missing or unreadable file fails stream creation with a `NonRetriableException` that names the
file, and the SDK does not retry it. Rotating by deleting a file and then writing its replacement can
therefore fail a stream that is created or recovered during the gap. Switch to the new files with a
single rename or symbolic link change instead. Content the SDK cannot use, such as a file with no
certificate, fails with a `ZerobusException`, which is retried, because a rotation may be in
progress.

With `connectionPerStream(true)`, each new stream reads the files again and reports any failure.
With `connectionPerStream(false)`, JSON, protobuf and Avro streams share one channel, and the next
stream of those formats reads changed files again. If the SDK cannot apply the new settings locally,
that stream keeps the previous channel without reporting the failure, until local setup succeeds; a
readable certificate or key that the server rejects in the handshake fails the stream. Arrow streams
open their own channel and always read the files themselves.

### Binary Headers

A `HeadersProvider` header whose name ends in `-bin` is sent as binary gRPC metadata. Its value must
be the standard base64 encoding of the bytes, padded or unpadded. The SDK decodes the value before
sending it:

```java
HeadersProvider provider = () -> {
    Map<String, String> headers = new HashMap<>();
    headers.put("authorization", "Bearer " + fetchToken());
    headers.put("x-databricks-zerobus-table-name", tableName);
    headers.put("x-context-bin", Base64.getEncoder().encodeToString(contextBytes));
    return headers;
};
```

Any other header value is sent as ASCII text. Names beginning with `grpc-` and ending in `-bin` are
reserved for gRPC and are rejected.

### OAuth tokens for other clients

`ZerobusSdk.getToken()` mints the same table-scoped OAuth token the SDK uses for its streams
and returns an `OAuthToken` with `getAccessToken()` and `getExpiresAt()` (empty if the server
reported no lifetime). Use it to authenticate clients of Zerobus' other
[API protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols), such as
REST, OpenTelemetry, MQTT, or Kafka. It doesn't cache: every call mints a new token, so call it
from the client's refresh hook.

For example, a `kafka-clients` producer writing to Zerobus'
[Kafka-compatible endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-kafka) can
authenticate with SASL/OAUTHBEARER through a login callback handler:

```java
// Producer config: sasl.mechanism=OAUTHBEARER, sasl.login.callback.handler.class=ZerobusLoginCallbackHandler.
// configure() reads the getToken arguments; close() is a no-op.
public class ZerobusLoginCallbackHandler implements AuthenticateCallbackHandler {
    @Override
    public void handle(Callback[] callbacks) throws IOException, UnsupportedCallbackException {
        for (Callback callback : callbacks) {
            if (!(callback instanceof OAuthBearerTokenCallback)) throw new UnsupportedCallbackException(callback);
            OAuthToken token;
            try {
                token = ZerobusSdk.getToken(workspaceUrl, tableName, clientId, clientSecret, workspaceId);
            } catch (ZerobusException e) {
                throw new IOException(e);
            }
            long lifetimeMs = token.getExpiresAt().orElseThrow(() -> new IOException("no expiry")).toEpochMilli();
            ((OAuthBearerTokenCallback) callback).token(new OAuthBearerToken() {
                public String value() { return token.getAccessToken(); }
                public long lifetimeMs() { return lifetimeMs; }
                public String principalName() { return clientId; }
                public Set<String> scope() { return Collections.emptySet(); }
                public Long startTimeMs() { return null; }
            });
        }
    }
}
```

See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the workspace URL and workspace ID, and the Zerobus Kafka documentation linked above for the
rest of the producer setup.

---

## API Styles

The SDK provides two ingestion styles:

| Style | Status | Best For | Overhead |
|-------|--------|----------|----------|
| **Offset-Based** | Recommended | All use cases | Minimal - no object allocation |
| **Future-Based** | Deprecated | Legacy code | CompletableFuture per record |

`ZerobusArrowStream` is offset-based as well, but `ingestBatch(VectorSchemaRoot)` returns `Optional<Long>` (empty for null or zero-row batches) rather than a bare `long`.

### Offset-Based API (Recommended)

Use `ZerobusProtoStream` or `ZerobusJsonStream` for all new code. They use offset-based returns that avoid `CompletableFuture` allocation overhead.

> Each `ingestRecordOffset()` call returns as soon as the record is queued; the SDK sends
> it and tracks its acknowledgment in the background. The idiomatic flow is to ingest in a
> loop, then confirm durability **once** — with `flush()`, or by passing the last offset to
> `waitForOffset()` (acks are ordered, so the last offset confirms every prior record). See
> [Acknowledgments and throughput](#acknowledgments-and-throughput) for the full picture.

```java
try (ZerobusProtoStream stream = sdk.streamBuilder()
        .table(tableName)
        .oauth(clientId, clientSecret)
        .compiledProto(AirQuality.getDescriptor().toProto())
        .build()
        .join()) {
    long lastOffset = -1;

    // Ingest in a loop
    for (int i = 0; i < 1000000; i++) {
        AirQuality record = AirQuality.newBuilder()
            .setDeviceName("sensor-" + (i % 100))
            .setTemp(20 + i % 15)
            .setHumidity(50 + i % 40)
            .build();

        // Returns immediately after queuing
        lastOffset = stream.ingestRecordOffset(record);
    }

    // Confirm all records are acknowledged
    stream.waitForOffset(lastOffset);
}
```

### Future-Based API (Deprecated)

> **Deprecated:** Use the offset-based API instead for better performance.

The future-based API is still available for backward compatibility but will be removed in a future release:

```java
// DEPRECATED - use ingestRecordOffset() instead.
// Each ingestRecord() waits for queue space but not for the ack; keep every future
// and join them once after the loop to confirm durability (joining after every
// record limits throughput).
try {
    List<CompletableFuture<Void>> futures = new ArrayList<>();
    for (int i = 0; i < 1000; i++) {
        AirQuality record = AirQuality.newBuilder()
            .setDeviceName("sensor-" + i)
            .setTemp(20 + i % 15)
            .build();

        futures.add(stream.ingestRecord(record));  // Deprecated; waits for queue space, not for the ack
    }
    CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();  // wait once, after the loop
} finally {
    try {
        stream.close();  // throws if a failure left records unacknowledged
    } finally {
        sdk.close();
    }
}
```

**Migration:**
```java
// Before (deprecated ZerobusStream): wait once after the loop
List<CompletableFuture<Void>> futures = new ArrayList<>();
for (AirQuality record : records) {
    futures.add(stream.ingestRecord(record));
}
CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

// After (recommended ZerobusProtoStream): queue, then flush once
for (AirQuality record : records) {
    stream.ingestRecordOffset(record);
}
stream.flush();

// Batch ingestion:
stream.ingestRecordsOffset(batch);
stream.flush();
```

---

## Choose Your Serialization Format

| Format | Best For | Pros | Cons |
|--------|----------|------|------|
| **Protocol Buffers** | Production systems | Type-safe, compact, fast | Requires schema compilation |
| **JSON** | Prototyping, flexible schemas | Human-readable, no compilation, clean API | Larger payload, slower |
| **Arrow Flight** | Columnar/analytics workloads, wide/numeric schemas, applications that already produce Arrow data | High throughput, native Apache Arrow types, IPC compression (ZSTD by default; LZ4 or none optional) | Requires `arrow-vector` + `arrow-memory-netty` deps and JDK 9+ `--add-opens` flags |

### JSON Streams (Recommended for JSON)

Use the stream builder for a clean API that doesn't require Protocol Buffer types:

```java
try (ZerobusJsonStream stream = sdk.streamBuilder()
        .table("catalog.schema.table")
        .oauth(clientId, clientSecret)
        .json()
        .build()
        .join()) {
    stream.ingestRecordOffset("{\"device_name\": \"sensor-1\", \"temp\": 25}");

    Gson gson = new Gson();
    Map<String, Object> data = new HashMap<>();
    data.put("device_name", "sensor-2");
    data.put("temp", 26);
    stream.ingestRecordOffset(data, gson::toJson);

    List<String> batch = Arrays.asList(
        "{\"device_name\": \"sensor-1\", \"temp\": 25}",
        "{\"device_name\": \"sensor-2\", \"temp\": 26}"
    );
    stream.ingestRecordsOffset(batch);
    stream.flush();
}
```

With custom configuration set directly on the builder:

```java
try (ZerobusJsonStream stream = sdk.streamBuilder()
        .table(tableName)
        .oauth(clientId, clientSecret)
        .maxInflightRecords(50000)
        .json()
        .build()
        .join()) {
    // ingest...
}
```

## Configuration

### Application Name

Pass an application name to the `ZerobusSdk` constructor to name your client and its version,
conventionally `"<product>/<version>"`. The SDK appends it to the `user-agent` of its Zerobus gRPC
requests, so the server can attribute the traffic to your application. The gRPC library adds its
own suffix after the SDK value:

```java
try (ZerobusSdk sdk = new ZerobusSdk(serverEndpoint, workspaceUrl, "my-app/1.0")) {
    // user-agent: zerobus-sdk-java/<version> my-app/1.0 <gRPC library suffix>
}
```

`ZerobusSdkBuilder.applicationName(String)` sets the same value. With a producer id, the header is
`zerobus-sdk-java/<version> producer/<id> my-app/1.0`. Pass `null` to omit the name. See
[ZerobusSdk](#zerobussdk) and [ZerobusSdkBuilder](#zerobussdkbuilder).

### Stream Configuration Options

| Option | Default | Description |
|--------|---------|-------------|
| `maxInflightRecords` | 1000000 | Maximum number of unacknowledged records. Minimum 1. The `streamBuilder()` setters throw `IllegalArgumentException` for 0; 0 from the legacy `StreamConfigurationOptions` makes stream creation fail with a non-retryable exception. A negative value from the legacy `StreamConfigurationOptions` `setMaxInflightRecords` reaches the native core as a huge value and makes stream creation fail with a non-retryable exception, and so does a value whose memory cannot be reserved. On Linux, the OS can still kill the process later if it overcommits memory |
| `recovery` | true | Enable automatic stream recovery. With `false`, a lost stream is not reconnected and `recoveryRetries` is ignored, so the first open is not retried either unless `createRetries` is set |
| `recoveryTimeoutMs` | 15000 | Timeout for recovery operations (ms) |
| `recoveryBackoffMs` | 2000 | Base delay between retry attempts (ms); plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s |
| `recoveryRetries` | 4 | Maximum number of recovery attempts. Also bounds the first open unless `createRetries` is set |
| `createRetries` | unset | Retries for the first open of a stream, whether or not `recovery` is on. Unset uses `recoveryRetries` when `recovery` is on, and no retries when it is off. `0` fails a refused open at once, including an auth rejection. Reconnects still follow `recovery` and `recoveryRetries`. A stream opened by `recreateStream` is a first open too. See [`setCreateRetries`](#set-create-retries) for retry timing and attempt timeouts. |
| `flushTimeoutMs` | 300000 | Timeout for flush operations (ms) |
| `serverLackOfAckTimeoutMs` | 60000 | Server acknowledgment timeout (ms). Minimum 1. The `streamBuilder()` setters throw `IllegalArgumentException` for 0; 0 from the legacy `StreamConfigurationOptions` makes stream creation fail with a non-retryable exception |
| `ackCallback` | None | Callback invoked on record acknowledgment |

### Arrow Stream Configuration Options

Used with `ZerobusArrowStream`. Build via `ArrowStreamConfigurationOptions.builder()`.

| Option | Default | Description |
|--------|---------|-------------|
| `maxInflightBatches` | 1000 | Maximum number of unacknowledged Arrow batches. A negative value reaches the native core as a huge value and makes stream creation fail with a non-retryable exception |
| `recovery` | true | Enable automatic stream recovery. With `false`, a lost stream is not reconnected and `recoveryRetries` is ignored, so the first open is not retried either unless `createRetries` is set |
| `recoveryTimeoutMs` | 15000 | Timeout for recovery operations (ms) |
| `recoveryBackoffMs` | 2000 | Base delay between retry attempts (ms); plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s; a server-initiated rotation waits 0.5 to 1.5 times this value |
| `recoveryRetries` | 4 | Maximum number of recovery attempts. Also bounds the first open unless `createRetries` is set |
| `createRetries` | unset | Retries for the first open of a stream, whether or not `recovery` is on. Unset uses `recoveryRetries` when `recovery` is on, and no retries when it is off. `0` fails a refused open at once, including an auth rejection. Reconnects still follow `recovery` and `recoveryRetries`. A stream opened by `recreateArrowStream` is a first open too. See [`setCreateRetries`](#set-create-retries) for retry timing and attempt timeouts. |
| `serverLackOfAckTimeoutMs` | 60000 | Server acknowledgment timeout (ms). Minimum 1: 0 makes stream creation fail with a non-retryable exception |
| `flushTimeoutMs` | 300000 | Timeout for flush operations (ms) |
| `connectionTimeoutMs` | 30000 | Timeout for establishing a gRPC connection (ms) |
| `ipcCompression` | `IPCCompressionType.ZSTD` | Arrow IPC compression codec on the wire (`NONE`, `LZ4_FRAME`, `ZSTD`). Pass `NONE` to send uncompressed payloads |
| `streamPausedMaxWaitTimeMs` | `-1` | Max time to wait in the paused state during graceful close. `-1` = full server duration, `0` = immediate recovery, `>0` = `min(this, server_duration)` ms |

`ackCallback` is not supported for Arrow Flight streams. Configuring it on `StreamBuilder` before calling `ArrowStreamBuilder.build()` throws `IllegalStateException`.

## Logging

The Databricks Zerobus Ingest SDK for Java uses the standard [SLF4J logging framework](https://www.slf4j.org/). The SDK uses `slf4j-api`, which must be on your classpath. An SLF4J implementation brings it in. **You need to add an SLF4J implementation** to your classpath to see log output.

### Adding a Logging Implementation

**Option 1: Using slf4j-simple** (simplest for getting started)

Add to your Maven dependencies:
```xml
<dependency>
    <groupId>org.slf4j</groupId>
    <artifactId>slf4j-simple</artifactId>
    <version>2.0.17</version>
</dependency>
```

Control log levels with system properties:
```bash
java -Dorg.slf4j.simpleLogger.log.com.databricks.zerobus=debug -cp "lib/*:out" com.example.ZerobusClient
```

Available log levels: `trace`, `debug`, `info`, `warn`, `error`

**Option 2: Using Logback** (recommended for production)

Add to your Maven dependencies:
```xml
<dependency>
    <groupId>ch.qos.logback</groupId>
    <artifactId>logback-classic</artifactId>
    <version>1.4.14</version>
</dependency>
```

Create `logback.xml` in your resources directory:
```xml
<configuration>
    <appender name="STDOUT" class="ch.qos.logback.core.ConsoleAppender">
        <encoder>
            <pattern>%d{HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n</pattern>
        </encoder>
    </appender>

    <logger name="com.databricks.zerobus" level="DEBUG"/>

    <root level="INFO">
        <appender-ref ref="STDOUT"/>
    </root>
</configuration>
```

**Option 3: Using Log4j 2**

Add to your Maven dependencies:
```xml
<dependency>
    <groupId>org.apache.logging.log4j</groupId>
    <artifactId>log4j-slf4j-impl</artifactId>
    <version>2.20.0</version>
</dependency>
```

Create `log4j2.xml` in your resources directory:
```xml
<Configuration>
    <Appenders>
        <Console name="Console" target="SYSTEM_OUT">
            <PatternLayout pattern="%d{HH:mm:ss.SSS} [%t] %-5level %logger{36} - %msg%n"/>
        </Console>
    </Appenders>
    <Loggers>
        <Logger name="com.databricks.zerobus" level="debug"/>
        <Root level="info">
            <AppenderRef ref="Console"/>
        </Root>
    </Loggers>
</Configuration>
```

### No Logging Implementation

If you don't add an SLF4J implementation, you'll see a warning like:
```
SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder".
SLF4J: Defaulting to no-operation (NOP) logger implementation
```

The SDK will still work, but no log messages will be output.

### What Gets Logged

At the **DEBUG** level, the SDK logs:
- Stream lifecycle events (creation, closure)
- SDK initialization

At the **INFO** level, the SDK logs:
- Native library loading
- Stream flush completion
- Stream closure

At the **WARN** level, the SDK logs:
- Deprecation warnings
- A recreate that failed after the caller stopped waiting for its future (for example after
  `cancel`), with the table name
- A recreated stream that the SDK could not close after the caller stopped waiting for its
  future, with the table name

At the **ERROR** level, the SDK logs:
- Native library loading failures
- A new stream that the SDK could not close after the caller stopped waiting for its create
  future (for example after `cancel`), with the table name; the SDK then destroys the stream

> **Note:** Most detailed logging (token generation, gRPC, retries) is handled internally by the native Rust SDK and uses its own logging configuration.

## Error Handling

The SDK throws two types of exceptions:

- `ZerobusException`: Retriable errors (e.g., network issues, temporary server errors)
- `NonRetriableException`: Non-retriable errors (e.g., invalid credentials, missing table, closed stream)

A call on a stream the user closed throws `NonRetriableException`. A call on a stream that failed on its own throws that failure — `NonRetriableException` for a terminal cause, a retryable `ZerobusException` for a transient one — and the stream stays closed, so recover with `recreateStream(...)` (Arrow: `recreateArrowStream(...)`) rather than retrying the call. Each stream can be recreated once; a second recreate of it fails with `NonRetriableException`, so recreate the stream that the successful recreate returned. A recreate whose new stream fails to open or to take the replay, or whose returned future you complete (for example with `cancel` or `orTimeout`) before the new stream opens, can be retried. A failed replay may already have re-sent records, so a retry can write them twice. Completing the returned future after replay starts does not stop replay. Recreate the source again to learn the outcome. If `get(timeout, unit)` times out, cancel the future; if `cancel` returns false, join it and close the stream. If the error says "the stream is already being recreated", try again later. If it says "the stream was already recreated", replay and flush succeeded, and the SDK closed the new stream, so create a new stream for later records. Otherwise, the call can replay the records; some may be written twice if the first replay sent them before failing. `flush()` and `waitForOffset()` throw that failure only while the records they wait for are still unacknowledged; once those are acknowledged they return normally, and the next ingest call throws it. The failure also goes to `AckCallback.onError()` (not Arrow). For a persistent stream, follow [Recovering after a failure](#recovering-after-a-failure). (Persistent streams still report a closed stream as a generic `NonRetriableException("Stream is closed")`.)

```java
try {
    stream.ingestRecordOffset(record);
} catch (NonRetriableException e) {
    // Terminal (bad data or credentials): fix the cause; do not retry. If the stream is closed,
    // recreateStream(...) would fail the same way, so don't loop on it.
    throw e;
} catch (ZerobusException e) {
    if (stream.isClosed()) {
        // Transient, but the stream failed and stays closed: recover with recreateStream(...)
        // (Arrow: recreateArrowStream(...)); retrying this call won't help. e is the real cause.
        // recreateStream(...) replays only records the old stream accepted; this record was
        // never queued, so ingest it again on the new stream.
    } else {
        // Retriable error on an open stream: retry with backoff.
    }
    throw e;
}
```

## API Reference

### ZerobusSdk

Main entry point for the SDK.

**Constructors:**
```java
ZerobusSdk(String serverEndpoint, String unityCatalogEndpoint)
ZerobusSdk(String serverEndpoint, String unityCatalogEndpoint, boolean connectionPerStream)
ZerobusSdk(String serverEndpoint, String unityCatalogEndpoint, String applicationName)
ZerobusSdk(String serverEndpoint, String unityCatalogEndpoint, String applicationName, boolean connectionPerStream)
```
- `serverEndpoint` - The Zerobus gRPC endpoint from the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
- `unityCatalogEndpoint` - Your Databricks workspace URL, used for Unity Catalog and OAuth
- `applicationName` (optional) - Application identifier appended to the HTTP `user-agent` header, conventionally `"<product>/<version>"` (e.g. `"my-app/1.0"`). Pass `null` to omit.
- `connectionPerStream` (optional) - Gives each JSON/protobuf stream a dedicated
  gRPC connection. Constructors without this argument default to `true`; pass
  `false` to share one HTTP/2 connection. Arrow Flight streams are unaffected.

HTTP/2 multiplexes logical streams over one TCP connection. On high-throughput
workloads over the public internet, packet loss and TCP retransmissions can
cause head-of-line blocking across every stream on that connection, reducing
aggregate throughput. Dedicated connections isolate that loss. For many
smaller, low-throughput streams, pass `false`; shared multiplexing is
recommended there to reduce connection overhead.

**Static methods:**

```java
ZerobusSdkBuilder builder()
```
Returns a [`ZerobusSdkBuilder`](#zerobussdkbuilder) for setting the endpoints, the application name,
the producer id, the connection mode, and [TLS options](#tls-configuration). The constructors above remain available
and create an SDK with the same defaults.

**Methods:**

```java
StreamBuilder streamBuilder()
```
Returns a fluent [`StreamBuilder`](#streambuilder) for creating JSON, Protocol Buffer, or Arrow Flight streams. This is the recommended way to create streams.

```java
PersistentStreamBuilder persistentStreamBuilder()
```
Returns a [`PersistentStreamBuilder`](#persistentstreambuilder-beta) for creating or resuming a persistent stream. _Beta._ See [Persistent Streams](#persistent-streams-beta).

```java
<RecordType extends Message> CompletableFuture<ZerobusStream<RecordType>> createStream(
    TableProperties<RecordType> tableProperties,
    String clientId,
    String clientSecret,
    StreamConfigurationOptions options
)
```
Creates a new Protocol Buffer ingestion stream with custom configuration. Returns a CompletableFuture that completes when the stream is ready. _Deprecated — use [`streamBuilder()`](#streambuilder)._

```java
<RecordType extends Message> CompletableFuture<ZerobusStream<RecordType>> createStream(
    TableProperties<RecordType> tableProperties,
    String clientId,
    String clientSecret
)
```
Creates a new Protocol Buffer ingestion stream with default configuration. Returns a CompletableFuture that completes when the stream is ready. _Deprecated — use [`streamBuilder()`](#streambuilder)._

```java
CompletableFuture<ZerobusJsonStream> createJsonStream(
    String tableName,
    String clientId,
    String clientSecret
)
```
Creates a new JSON ingestion stream with default configuration. No Protocol Buffer types required. _Deprecated — use [`streamBuilder()`](#streambuilder)._

```java
CompletableFuture<ZerobusJsonStream> createJsonStream(
    String tableName,
    String clientId,
    String clientSecret,
    StreamConfigurationOptions options
)
```
Creates a new JSON ingestion stream with custom configuration. No Protocol Buffer types required. _Deprecated — use [`streamBuilder()`](#streambuilder)._

```java
CompletableFuture<ZerobusProtoStream> recreateStream(ZerobusProtoStream closedStream)
```
Recreates a Proto stream from a closed stream, re-ingesting unacknowledged records and flushing.
Each stream can be recreated once, so its records are not replayed twice. A second
recreate of the same stream, or one that starts while another runs, completes
exceptionally with a `NonRetriableException`; recreate the returned stream instead.
A recreate whose new stream fails to open or to take the replay, or whose returned future is completed (for example with `cancel` or `orTimeout`)
before the new stream opens, can be retried. A failed replay may already
have re-sent records, so a retry can write them twice. Completing the returned future
after replay starts does not stop replay. Recreate the source again to learn the outcome. If `get(timeout, unit)` times out, cancel the future; if `cancel` returns false, join it and close the stream. If the error says "the stream is already being recreated",
try again later. If it says "the stream was already recreated", replay and flush succeeded,
and the SDK closed the new stream, so create a new stream for later records.
Otherwise, the call can replay the records; some may be written twice if the first replay
sent them before failing.

```java
CompletableFuture<ZerobusJsonStream> recreateStream(ZerobusJsonStream closedStream)
```
Recreates a JSON stream from a closed stream, re-ingesting unacknowledged records and flushing.
Each stream can be recreated once, so its records are not replayed twice. A second
recreate of the same stream, or one that starts while another runs, completes
exceptionally with a `NonRetriableException`; recreate the returned stream instead.
A recreate whose new stream fails to open or to take the replay, or whose returned future is completed (for example with `cancel` or `orTimeout`)
before the new stream opens, can be retried. A failed replay may already
have re-sent records, so a retry can write them twice. Completing the returned future
after replay starts does not stop replay. Recreate the source again to learn the outcome. If `get(timeout, unit)` times out, cancel the future; if `cancel` returns false, join it and close the stream. If the error says "the stream is already being recreated",
try again later. If it says "the stream was already recreated", replay and flush succeeded,
and the SDK closed the new stream, so create a new stream for later records.
Otherwise, the call can replay the records; some may be written twice if the first replay
sent them before failing.

```java
CompletableFuture<ZerobusArrowStream> createArrowStream(
    String tableName,
    org.apache.arrow.vector.types.pojo.Schema schema,
    String clientId,
    String clientSecret
)
```
Creates a new Arrow Flight ingestion stream with default configuration. Requires `arrow-vector` + `arrow-memory-netty` on the classpath. _Deprecated — use [`streamBuilder()`](#streambuilder)._

```java
CompletableFuture<ZerobusArrowStream> createArrowStream(
    String tableName,
    org.apache.arrow.vector.types.pojo.Schema schema,
    String clientId,
    String clientSecret,
    ArrowStreamConfigurationOptions options
)
```
Same as above with custom configuration. _Deprecated — use [`streamBuilder()`](#streambuilder)._

```java
CompletableFuture<ZerobusArrowStream> recreateArrowStream(ZerobusArrowStream closedStream)
```
Recreates an Arrow stream from a closed stream, re-ingesting unacknowledged batches and flushing.
Each stream can be recreated once, so its batches are not replayed twice. A second
recreate of the same stream, or one that starts while another runs, completes
exceptionally with a `NonRetriableException`; recreate the returned stream instead.
A recreate whose new stream fails to open or to take the replay, or whose returned future is completed (for example with `cancel` or `orTimeout`)
before the new stream opens, can be retried. A failed replay may already
have re-sent batches, so a retry can write them twice. Completing the returned future
after replay starts does not stop replay. Recreate the source again to learn the outcome. If `get(timeout, unit)` times out, cancel the future; if `cancel` returns false, join it and close the stream. If the error says "the stream is already being recreated",
try again later. If it says "the stream was already recreated", replay and flush succeeded,
and the SDK closed the new stream, so create a new stream for later records.
Otherwise, the call can replay the batches; some may be written twice if the first replay
sent them before failing.

```java
static OAuthToken getToken(
    String workspaceUrl,
    String tableName,
    String clientId,
    String clientSecret,
    String workspaceId
) throws ZerobusException
```
Mints a table-scoped OAuth token and its expiry. See [OAuth tokens for other clients](#oauth-tokens-for-other-clients).

---

### ZerobusSdkBuilder

Fluent builder for `ZerobusSdk`, returned by [`ZerobusSdk.builder()`](#zerobussdk). Only
`serverEndpoint` is required.

- `serverEndpoint(String)` - The Zerobus gRPC endpoint. Required.
- `unityCatalogEndpoint(String)` - The Databricks workspace URL, used for Unity Catalog and OAuth.
  Streams that use a `HeadersProvider` can omit it.
- `applicationName(String)` - Application identifier for the `user-agent` header. Pass `null` to omit. The SDK value in the header becomes `zerobus-sdk-java/<version>[ producer/<id>][ <applicationName>]`.
- `producerId(String)` - Producer id: the name of the application or component that writes the data. Unlike `applicationName`, which names the client software and its version (for example `my-app/1.0`), the producer id is a stable name for the writer, with no version. The SDK sends it as a `producer/<id>` token in the `user-agent` header, after the SDK prefix and before the application name: `zerobus-sdk-java/<version>[ producer/<id>][ <applicationName>]`. Pass `null` or a blank value to omit; the last call wins. After trimming, it must be at most 128 bytes of ASCII letters, digits and ``!#$%&'*+-.^_`|~/``; otherwise `build()` throws `NonRetriableException`. `build()` also throws it if a producer id is set and the application name is not ASCII. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `user-agent`. If it holds a `producer/` token, the server uses that token, not the one set with `producerId(String)`. A `user-agent` value returned by a `HeadersProvider` is sent before the SDK value in the same header.
- `connectionPerStream(boolean)` - Dedicated connection per JSON/protobuf stream. Defaults to `true`.
- `tlsOptions(TlsOptions)` - TLS settings. Defaults to the operating system's CA certificates.
- `build()` - Creates the SDK. Throws `IllegalStateException` if the server endpoint is not set, or `NonRetriableException` if a setting is invalid. `NonRetriableException` is not declared; use `catch (Exception e)` and check `e instanceof NonRetriableException`.

---

### TlsOptions

Immutable TLS settings, created with `TlsOptions.builder()` and passed to
`ZerobusSdkBuilder.tlsOptions(...)`. See [TLS Configuration](#tls-configuration).

- `trustSystemRoots(boolean)` - Also trust the operating system's CA certificates. Defaults to `true`.
- `addCaCertificatePem(String)`, `addCaCertificateFile(String)` - Trust more CA certificates, as PEM text or a PEM file. Call more than once to add several.
- `clientIdentityPem(String certPem, String keyPem)`, `clientIdentityFiles(String certPath, String keyPath)` - Client certificate chain and key for mutual TLS.
- `domainName(String)` - Server name to check the certificate against. Rejects a pasted URL.
- `build()` - Returns the options. Throws `IllegalStateException` if `trustSystemRoots(false)` is set without a CA certificate.

`toString()` reports counts and the kind of client identity. It never includes certificate or key material.

---

### StreamBuilder

Fluent builder for creating streams, returned by [`ZerobusSdk.streamBuilder()`](#zerobussdk). Set the table, authentication, and stream configuration, then select a record format to obtain a typed sub-builder whose `build()` returns the matching stream type.

```java
StreamBuilder table(String tableName)
StreamBuilder oauth(String clientId, String clientSecret)
StreamBuilder headersProvider(HeadersProvider headersProvider)
StreamBuilder federatedAuth(FederatedToken federatedToken)
StreamBuilder personalAccessToken(String token)  // Private Preview; JSON/proto/Avro (not Arrow)
StreamBuilder recovery(boolean recovery)
StreamBuilder recoveryTimeoutMs(int ms)
StreamBuilder recoveryBackoffMs(int ms)
StreamBuilder recoveryRetries(int n)
StreamBuilder createRetries(int n)               // unset: first open uses recoveryRetries (recovery on) or no retries (off)
StreamBuilder serverLackOfAckTimeoutMs(int ms)
StreamBuilder flushTimeoutMs(int ms)
StreamBuilder maxInflightRecords(int n)          // JSON/proto/Avro (not Arrow)
StreamBuilder ackCallback(AckCallback callback)  // JSON/proto/Avro (not Arrow)

// Format selection -> typed sub-builder:
JsonStreamBuilder  json()
ProtoStreamBuilder compiledProto(DescriptorProto descriptorProto)
AvroStreamBuilder  avro(String schemaJson)       // Beta; GenericRecord ingestion needs Java 11 + org.apache.avro:avro
ArrowStreamBuilder arrow(Schema schema)
```

Each sub-builder exposes `build()`:

```java
CompletableFuture<ZerobusJsonStream>  StreamBuilder.JsonStreamBuilder.build()
CompletableFuture<ZerobusProtoStream> StreamBuilder.ProtoStreamBuilder.build()
CompletableFuture<ZerobusAvroStream>  StreamBuilder.AvroStreamBuilder.build()
CompletableFuture<ZerobusArrowStream> StreamBuilder.ArrowStreamBuilder.build()
```

`ArrowStreamBuilder` additionally supports `maxInflightBatches(int)`, `connectionTimeoutMs(long)`, `ipcCompression(IPCCompressionType)`, and `streamPausedMaxWaitTimeMs(long)`.

Configuring `ackCallback` before calling `ArrowStreamBuilder.build()` throws `IllegalStateException` because Arrow Flight streams do not support ACK callbacks. Authenticating with `personalAccessToken` (Private Preview) also makes `ArrowStreamBuilder.build()` throw `IllegalStateException`, because Arrow Flight streams do not support PAT authentication yet.

---

### ZerobusProtoStream

Stream for Protocol Buffer ingestion with method-level generics. Use `ZerobusSdk.streamBuilder()` to create instances.

**Single Record Methods:**

```java
<T extends Message> long ingestRecordOffset(T record) throws ZerobusException
```
Ingests a Protocol Buffer message and returns the offset immediately.

```java
long ingestRecordOffset(byte[] encodedBytes) throws ZerobusException
```
Ingests pre-encoded bytes and returns the offset immediately.

**Batch Methods:**

```java
<T extends Message> Optional<Long> ingestRecordsOffset(Iterable<T> records) throws ZerobusException
```
Ingests multiple messages and returns the batch offset.

```java
Optional<Long> ingestRecordsOffset(List<byte[]> encodedRecords) throws ZerobusException
```
Ingests multiple pre-encoded byte arrays and returns the batch offset.

**Recovery Methods:**

```java
List<byte[]> getUnackedRecords() throws ZerobusException
```
Returns unacknowledged records as raw byte arrays.

```java
<T extends Message> List<T> getUnackedRecords(Parser<T> parser) throws ZerobusException
```
Returns unacknowledged records parsed into messages.

```java
List<EncodedBatch> getUnackedBatches() throws ZerobusException
```
Returns unacknowledged records grouped by batch.

**Lifecycle Methods:** `waitForOffset()`, `flush()`, `close()`, `isClosed()`, `getTableName()`, `getOptions()`

---

### ZerobusJsonStream

Stream for JSON ingestion with method-level generics. Use `ZerobusSdk.streamBuilder().json()` to create instances.

**Single Record Methods:**

```java
<T> long ingestRecordOffset(T object, JsonSerializer<T> serializer) throws ZerobusException
```
Ingests an object serialized to JSON and returns the offset immediately.

```java
long ingestRecordOffset(String json) throws ZerobusException
```
Ingests a JSON string and returns the offset immediately.

**Batch Methods:**

```java
<T> Optional<Long> ingestRecordsOffset(Iterable<T> objects, JsonSerializer<T> serializer) throws ZerobusException
```
Ingests multiple objects as JSON and returns the batch offset.

```java
Optional<Long> ingestRecordsOffset(Iterable<String> jsonStrings) throws ZerobusException
```
Ingests multiple JSON strings and returns the batch offset.

**Recovery Methods:**

```java
List<String> getUnackedRecords() throws ZerobusException
```
Returns unacknowledged records as JSON strings.

```java
<T> List<T> getUnackedRecords(JsonDeserializer<T> deserializer) throws ZerobusException
```
Returns unacknowledged records deserialized into objects.

```java
List<EncodedBatch> getUnackedBatches() throws ZerobusException
```
Returns unacknowledged records grouped by batch.

**Lifecycle Methods:** `waitForOffset()`, `flush()`, `close()`, `isClosed()`, `getTableName()`, `getOptions()`

---

### ZerobusAvroStream

Stream for Avro ingestion (Beta). Use `ZerobusSdk.streamBuilder().avro(schemaJson)` to create instances. Ingesting `GenericRecord`s requires Java 11+ and `org.apache.avro:avro` on the classpath; the pre-encoded `byte[]` path needs neither.

**Single Record Methods:**

```java
long ingestRecordOffset(GenericRecord record) throws ZerobusException
```
Encodes a record against the writer schema and returns the offset immediately.

```java
long ingestRecordOffset(byte[] encodedBytes) throws ZerobusException
```
Ingests a bare, pre-encoded Avro datum (no container/single-object/Confluent framing) and returns the offset immediately.

**Batch Methods:**

```java
Optional<Long> ingestRecordsOffset(Iterable<? extends GenericRecord> records) throws ZerobusException
Optional<Long> ingestRecordsOffset(List<byte[]> encodedRecords) throws ZerobusException
```
Ingests a batch of records (encoded) or bare pre-encoded datums and returns the batch offset.

**Recovery Methods:**

```java
List<byte[]> getUnackedRecords() throws ZerobusException
List<EncodedBatch> getUnackedBatches() throws ZerobusException
```
Returns unacknowledged records as raw Avro datums, or grouped by batch.

**Lifecycle Methods:** `waitForOffset()`, `flush()`, `close()`, `isClosed()`, `getTableName()`, `getOptions()`

---

### ZerobusArrowStream

Stream for Apache Arrow Flight ingestion of `VectorSchemaRoot` batches. Use `ZerobusSdk.streamBuilder().arrow()` to create instances. Requires `arrow-vector` + `arrow-memory-netty` on the classpath and JDK 9+ `--add-opens` flags (see [Dependencies](#dependencies)).

**Batch Ingestion:**

```java
Optional<Long> ingestBatch(VectorSchemaRoot batch) throws ZerobusException
```
Serializes the batch to Arrow IPC, queues it for transmission, and returns the assigned offset. Returns an empty `Optional` if the batch is `null` or has zero rows. The batch's schema must match the schema used to create the stream.

**Recovery:**

```java
List<byte[]> getUnackedBatches() throws ZerobusException
```
Returns unacknowledged batches as serialized Arrow IPC byte arrays. After the stream is closed, returns cached data captured at close time. Each element can be re-ingested into a recreated stream, or deserialized with `ArrowStreamReader`.

**Lifecycle Methods:** `waitForOffset()`, `flush()`, `close()`, `isClosed()`, `getTableName()`, `getOptions()`

---

### PersistentStreamBuilder (Beta)

Builder for persistent streams, returned by [`ZerobusSdk.persistentStreamBuilder()`](#zerobussdk). It has the same shared setters as [`StreamBuilder`](#streambuilder), without `federatedAuth`, and also has a setter of its own, `offsetIdSeed`. See [Persistent Streams](#persistent-streams-beta).

```java
PersistentStreamBuilder table(String tableName)
PersistentStreamBuilder oauth(String clientId, String clientSecret)
PersistentStreamBuilder headersProvider(HeadersProvider headersProvider)
PersistentStreamBuilder recovery(boolean recovery)
PersistentStreamBuilder recoveryTimeoutMs(int ms)
PersistentStreamBuilder recoveryBackoffMs(int ms)
PersistentStreamBuilder recoveryRetries(int n)
PersistentStreamBuilder createRetries(int n)      // unset: build()/resume() use recoveryRetries (recovery on) or one attempt (off); a retried build() can orphan a stream
PersistentStreamBuilder serverLackOfAckTimeoutMs(int ms)
PersistentStreamBuilder flushTimeoutMs(int ms)
PersistentStreamBuilder maxInflightRecords(int n)
PersistentStreamBuilder offsetIdSeed(long seed) // create only: first offset, 0 to 2^62
PersistentStreamBuilder ackCallback(AckCallback callback)

// Format selection -> typed sub-builder:
PersistentJsonStreamBuilder  json()
PersistentProtoStreamBuilder compiledProto(DescriptorProto descriptorProto)
```

Each sub-builder has `build()`, which opens a new stream, and `resume(String streamId)`, which reconnects to an existing stream:

```java
CompletableFuture<ZerobusPersistentJsonStream>  PersistentJsonStreamBuilder.build()
CompletableFuture<ZerobusPersistentJsonStream>  PersistentJsonStreamBuilder.resume(String streamId)
CompletableFuture<ZerobusPersistentProtoStream> PersistentProtoStreamBuilder.build()
CompletableFuture<ZerobusPersistentProtoStream> PersistentProtoStreamBuilder.resume(String streamId)
```

---

### ZerobusPersistentJsonStream / ZerobusPersistentProtoStream (Beta)

Persistent streams for JSON and Protocol Buffer ingestion. Use [`PersistentStreamBuilder`](#persistentstreambuilder-beta) to create or resume instances.

**Ingestion:** the same `ingestRecordOffset()` and `ingestRecordsOffset()` overloads as [`ZerobusJsonStream`](#zerobusjsonstream) and [`ZerobusProtoStream`](#zerobusprotostream).

**Stream identity:**

```java
String getStreamId()
```
Returns the stream ID. Save it to resume the stream later.

```java
Optional<Long> getResumeWatermark()
```
Returns the offset before the first record this stream numbers, captured when it opened: the committed offset on a resume, `seed - 1` on a create with a seed above 0 (also on a resume of such a stream before its first commit), and empty otherwise. The value does not change after the stream opens.

**Lifecycle Methods:** `waitForOffset()`, `flush()`, `close()`, `isClosed()`, `getTableName()`, `getOptions()`. `close()` ends this connection only; the stream stays available to resume. There are no `getUnacked*()` methods.

---

### ArrowStreamConfigurationOptions

Configuration options for `ZerobusArrowStream`. Build via `ArrowStreamConfigurationOptions.builder()`. See [Arrow Stream Configuration Options](#arrow-stream-configuration-options) for the full table of fields and defaults.

**Static Methods:**

```java
static ArrowStreamConfigurationOptions getDefault()
static ArrowStreamConfigurationOptionsBuilder builder()
```

**Builder methods (chainable):**

```java
setMaxInflightBatches(int)
setRecovery(boolean)
setRecoveryTimeoutMs(long)
setRecoveryBackoffMs(long)
setRecoveryRetries(int)
setCreateRetries(int)
setServerLackOfAckTimeoutMs(long)
setFlushTimeoutMs(long)
setConnectionTimeoutMs(long)
setIpcCompression(IPCCompressionType)
setStreamPausedMaxWaitTimeMs(long)
build()
```

Example:

```java
ArrowStreamConfigurationOptions options = ArrowStreamConfigurationOptions.builder()
    .setMaxInflightBatches(2000)
    .setIpcCompression(IPCCompressionType.LZ4_FRAME)
    .setRecovery(true)
    .setRecoveryRetries(5)
    .build();
```

---

### IPCCompressionType (Enum)

Selects the Arrow IPC compression codec applied to each batch on the wire. Set via `ArrowStreamConfigurationOptions.builder().setIpcCompression(...)`.

**Values:**

- `NONE` — No compression.
- `LZ4_FRAME` — LZ4 frame compression. Fast, modest ratio.
- `ZSTD` — Zstandard (default). Higher ratio at higher CPU cost.

Compression trades client CPU for fewer bytes on the wire. Pass `NONE` if client CPU, not network bandwidth, limits throughput.

---

### ZerobusStream\<RecordType\> (Deprecated)

Legacy stream with class-level generics and Future-based API. Use `ZerobusProtoStream` instead.

**Methods:**

```java
CompletableFuture<Void> ingestRecord(RecordType record) throws ZerobusException
```
Ingests a record and returns a Future that completes on acknowledgment. It waits for queue space before it returns, but not for the acknowledgment.

**Lifecycle Methods:** `waitForOffset()`, `flush()`, `close()`, `isClosed()`

**Accessors:**

```java
TableProperties<RecordType> getTableProperties()
StreamConfigurationOptions getOptions()
String getClientId()
String getClientSecret()
```

---

### TableProperties\<RecordType\>

Configuration for the target table.

**Constructor:**
```java
TableProperties(String tableName, RecordType defaultInstance)
```
- `tableName` - Fully qualified table name (e.g., `catalog.schema.table`)
- `defaultInstance` - Protobuf message default instance (e.g., `MyMessage.getDefaultInstance()`)

**Methods:**

```java
String getTableName()
```
Returns the table name.

```java
Message getDefaultInstance()
```
Returns the protobuf message default instance.

---

### StreamConfigurationOptions

Configuration options for stream behavior.

**Static Methods:**

```java
static StreamConfigurationOptions getDefault()
```
Returns default configuration options.

```java
static StreamConfigurationOptionsBuilder builder()
```
Returns a new builder for creating custom configurations.

---

### StreamConfigurationOptions.StreamConfigurationOptionsBuilder

Builder for creating `StreamConfigurationOptions`.

**Methods:**

```java
StreamConfigurationOptionsBuilder setMaxInflightRecords(int maxInflightRecords)
```
Sets the maximum number of unacknowledged records (default: 1000000).

```java
StreamConfigurationOptionsBuilder setRecovery(boolean recovery)
```
Enables or disables automatic stream recovery (default: true). With `false`, a lost stream is not reconnected and `recoveryRetries` is ignored, so the first open is not retried either unless `createRetries` is set.

```java
StreamConfigurationOptionsBuilder setRecoveryTimeoutMs(int recoveryTimeoutMs)
```
Sets the recovery operation timeout in milliseconds (default: 15000).

```java
StreamConfigurationOptionsBuilder setRecoveryBackoffMs(int recoveryBackoffMs)
```
Sets the base delay between stream creation and recovery retries in milliseconds (default: 2000). Each wait is this value plus random jitter of up to the same amount, so it lies between this value and twice this value. A longer server RetryInfo delay, or a token endpoint's `Retry-After` after a 408 or 429 (honored up to 60 s), takes the place of this value in both, so a 60 s delay waits 60 to 120 s.

```java
StreamConfigurationOptionsBuilder setRecoveryRetries(int recoveryRetries)
```
Sets the maximum number of recovery attempts (default: 4). Unless `setCreateRetries` is set, it also bounds the retries of the first open of a stream when recovery is enabled.

<a id="set-create-retries"></a>

```java
StreamConfigurationOptionsBuilder setCreateRetries(int createRetries)
```
Sets the number of retries for the first open of a stream, whether or not recovery is enabled. The first open is the connection made when the stream is created. Unset by default, so the first open uses `recoveryRetries` when recovery is on and makes a single attempt when it is off. `0` fails a refused open at once, including an auth rejection, without the one-time credential refresh. Reconnects still follow `recovery` and `recoveryRetries`. A stream opened by `recreateStream` is a first open too. Each retry waits `recoveryBackoffMs` to twice that (2-4 s by default). A longer server RetryInfo delay, or a token endpoint's `Retry-After` after a 408 or 429 (honored up to 60 s), takes its place in both. Without a longer server delay, `n` retries wait `n` to `2n` times `recoveryBackoffMs`, plus up to `n+1` attempts, each bounded by `recoveryTimeoutMs` (15 s by default). For example, 30 retries with the default backoff wait 60 to 120 s, in addition to up to 31 attempts of up to 15 s each. Throws `IllegalArgumentException` if negative.

```java
StreamConfigurationOptionsBuilder setFlushTimeoutMs(int flushTimeoutMs)
```
Sets the flush operation timeout in milliseconds (default: 300000).

```java
StreamConfigurationOptionsBuilder setServerLackOfAckTimeoutMs(int serverLackOfAckTimeoutMs)
```
Sets the server acknowledgment timeout in milliseconds (default: 60000).

```java
StreamConfigurationOptionsBuilder setAckCallback(AckCallback ackCallback)
```
Sets a callback to be invoked when records are acknowledged by the server.

```java
StreamConfigurationOptionsBuilder setAckCallback(Consumer<IngestRecordResponse> ackCallback)
```
**Deprecated:** This callback is no longer invoked by the native Rust backend. Use `setAckCallback(AckCallback)` instead.

```java
StreamConfigurationOptions build()
```
Builds and returns the `StreamConfigurationOptions` instance.

---

### IngestRecordResponse (Deprecated)

> **Deprecated:** This type is only used by the deprecated `Consumer<IngestRecordResponse>` callback, which is no longer invoked by the native Rust backend. Use `AckCallback` instead.

Server acknowledgment response containing durability information.

**Methods:**

```java
long getDurabilityAckUpToOffset()
```
Returns the offset up to which all records have been durably written.

---

### StreamState (Enum)

Represents the lifecycle state of a stream.

> **Note:** The native Rust backend does not expose detailed stream states. The deprecated `ZerobusStream.getState()` method only returns `OPENED` or `CLOSED`.

**Values:**
- `UNINITIALIZED` - Stream created but not yet initialized
- `OPENED` - Stream is open and accepting records
- `FLUSHING` - Stream is flushing pending records
- `RECOVERING` - Stream is recovering from a failure
- `CLOSED` - Stream has been gracefully closed
- `FAILED` - Stream has failed and cannot be recovered

---

### ZerobusException

Base exception for retriable errors.

**Constructors:**
```java
ZerobusException(String message)
ZerobusException(String message, Throwable cause)
```

---

### NonRetriableException

Exception for non-retriable errors (extends `ZerobusException`). Also thrown by an operation that requires an open stream when the stream is closed.

**Constructors:**
```java
NonRetriableException(String message)
NonRetriableException(String message, Throwable cause)
```

---

### JsonSerializer\<T\> (Functional Interface)

Interface for serializing objects to JSON strings. Defined in `ZerobusJsonStream`.

```java
String serialize(T object)
```

**Usage with Gson:**
```java
Gson gson = new Gson();
stream.ingestRecordOffset(myObject, gson::toJson);
```

---

### JsonDeserializer\<T\> (Functional Interface)

Interface for deserializing JSON strings to objects. Defined in `ZerobusJsonStream`.

```java
T deserialize(String json)
```

**Usage with Gson:**
```java
List<MyData> unacked = stream.getUnackedRecords(json -> gson.fromJson(json, MyData.class));
```

---

### FederatedToken

Authenticates a stream by federating an external IdP token. Pass it to `StreamBuilder.federatedAuth()`. Instances are immutable. Exchanged tokens are cached per table, and per instance for account-level federation or per client ID for workload identity federation. See [External-IdP federation](#external-idp-federation-eg-entra-id).

```java
static FederatedToken accountLevel(IdpTokenSupplier idpTokenSupplier)
static FederatedToken workloadIdentity(IdpTokenSupplier idpTokenSupplier, String clientId)
```

---

### IdpTokenSupplier (Functional Interface)

Supplies the current external IdP token for `FederatedToken`. Called only when a Databricks token must be minted. Implementations must be thread-safe.

```java
String getToken() throws Exception  // throw NonRetriableException for permanent failures
```

---

### AckCallback (Interface)

Callback interface for acknowledgment notifications. The callback is invoked once per logical
ingest submission, so a batch ingest call produces one callback rather than one per record.

```java
void onAck(long offsetId)
```
Called when a logical ingest submission is acknowledged. Records up to `offsetId` are durable.

```java
void onError(long offsetId, String errorMessage)
```
Called when an error occurs for the logical ingest submission at `offsetId`.

**Track durability progress without blocking.** Register an `AckCallback` to observe
acknowledgments as they arrive on a background thread while you keep ingesting — a natural
fit for high-throughput or long-running streams where you want progress notifications
rather than blocking on `flush()` or `waitForOffset()`:

```java
AckCallback callback = new AckCallback() {
    @Override public void onAck(long offsetId) {
        // records up to offsetId are durable (watermark is monotonic)
    }
    @Override public void onError(long offsetId, String errorMessage) {
        System.err.println("Error at offset " + offsetId + ": " + errorMessage);
    }
};

try (ZerobusProtoStream stream = sdk.streamBuilder()
        .table(tableName)
        .oauth(clientId, clientSecret)
        .ackCallback(callback)
        .compiledProto(descriptor)
        .build()
        .join()) {
    for (AirQuality record : records) {
        stream.ingestRecordOffset(record);
    }
    stream.flush(); // wait for durability; callbacks may still be running
}
```

Implementations must be thread-safe and lightweight (callbacks run on internal
processing threads). `close()` waits at most five seconds for in-flight
callbacks; remaining callbacks may still be pending when it returns.

**What a callback may do.** Keep callbacks to quick, non-blocking work such as logging,
updating metrics, or incrementing counters, and hand anything else (I/O, retries,
re-ingesting records) to another thread or executor. Streams are not thread-safe, so that
thread must not call the stream concurrently with others: queue the work for the thread
that owns the stream, or guard every call with your own lock. A callback must not call
stream or SDK methods that block on native work: `ingestRecordOffset`,
`ingestRecordsOffset`, the deprecated `ZerobusStream.ingestRecord`, `ingestBatch` (Arrow),
`waitForOffset`, `flush`, `close`, `getUnackedRecords`, `getUnackedBatches`,
`ZerobusSdk.recreateStream`, and `recreateArrowStream`. Called from a callback, these
throw `IllegalStateException`. A callback should not throw; if it does, the exception is
normally logged at ERROR level through SLF4J (if logging itself fails, it is dropped) and
later callbacks are still delivered. You may call `isClosed()` from a callback; it returns
without waiting and returns `true` while the stream is closing. It can return `true` before
`close()` returns. Wait for `close()` to return before recreating the stream or calling
`getUnacked*()`.

## Best Practices

1. **Reuse SDK instances**: Create one `ZerobusSdk` instance per application
2. **Stream lifecycle**: Wrap the SDK and each stream in try-with-resources. Streams hold native resources that the garbage collector does not release.
3. **Use offset-based API for high throughput**: `ingestRecordOffset()` avoids `CompletableFuture` overhead
4. **Ingest in a loop, then `flush()`**: Confirm durability once after a batch with `flush()` (or `waitForOffset()` on the last offset, since acks are ordered). Use per-record waits only when a specific record must be confirmed before continuing.
5. **Batch records when possible**: Use `ingestRecordsOffset()` for multiple records
6. **Configure `maxInflightRecords`**: Adjust based on your throughput and memory requirements
7. **Implement proper error handling**: Distinguish between retriable and non-retriable errors
8. **Use `AckCallback` for monitoring**: Track acknowledgment progress without blocking the ingest loop
9. **Proto generation**: Use the built-in `GenerateProto` tool to generate proto files from table schemas
10. **Choose the right API**:
    - `ingestRecordOffset()` + final `flush()` / `waitForOffset(lastOffset)` → High throughput (recommended)
    - `ingestRecordOffset()` + `waitForOffset()` per record → When a specific record must be confirmed before continuing
    - `ingestRecord().join()` → Deprecated; prefer the offset-based API
11. **Thread safety**: `ZerobusSdk` and streams are not thread-safe. Synchronize externally if more than one thread uses the same instance. `isClosed()` is safe to call concurrently with another stream operation.
12. **Recovery**: Use `recreateStream()` on a closed stream to re-ingest unacknowledged records. Each stream can be recreated once; recreate the returned stream after that. A recreate that failed to open or to replay can be retried, but a failed replay may already have re-sent records, so the retry can write them twice. Inspect `getUnackedBatches()` after close when you need the payloads yourself.

## Community and Contributing

This is an open source project. We welcome contributions, feedback, and bug reports.

- **[Contributing Guide](https://github.com/databricks/zerobus-sdk/blob/main/java/CONTRIBUTING.md)**: Java-specific development setup and workflow.
- **[General Contributing Guide](https://github.com/databricks/zerobus-sdk/blob/main/CONTRIBUTING.md)**: Pull request process, commit requirements, and policies.
- **[Changelog](https://github.com/databricks/zerobus-sdk/blob/main/java/CHANGELOG.md)**: See the history of changes in the SDK.
- **[Security Policy](https://github.com/databricks/zerobus-sdk/blob/main/SECURITY.md)**: Read about our security process and how to report vulnerabilities.
- **[Developer Certificate of Origin (DCO)](https://github.com/databricks/zerobus-sdk/blob/main/DCO)**: Understand the agreement for contributions.
- **[Open Source Attributions](https://github.com/databricks/zerobus-sdk/blob/main/java/NOTICE)**: See a list of the open source libraries we use.

## License

This SDK is licensed under the Apache License 2.0. See [LICENSE](LICENSE) for the full text.
