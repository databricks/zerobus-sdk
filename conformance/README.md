# Conformance scenarios

The suite runs each SDK against a mock server and checks its behaviour. A scenario is one behaviour contract. The runner replays it across every SDK, transport, and format it applies to.

This guide shows how to read a scenario, how to run one, and how to read the result.

## Read a scenario

A scenario is a function with a `@scenario` decorator. The body is a list of steps and checks. The decorator says where the scenario runs.

### The `@scenario` decorator

```python
@scenario()
@scenario(applies=gate(formats=["proto"], transports=["grpc"], sdks=["rust", "python"]))
```

- `applies` is a gate. A gate filters three dimensions: `formats`, `transports`, and `sdks`.
- A dimension you list restricts the scenario to those values. A dimension you leave out is a wildcard.
- `@scenario()` has no gate. It runs on every cell that is valid, supported, and wired.
- `formats("proto")` is short for `gate(formats=["proto"])`.
- The schema also limits the format. If the schema has no artifact for a format, that cell is `N-A`.

| decorator | runs on |
|---|---|
| `@scenario()` | every valid, supported, and wired cell |
| `gate(formats=["proto", "json"], transports=["grpc"])` | proto and json over gRPC, any SDK |
| `gate(formats=["proto"], sdks=["rust", "python", "purego", "cpp"])` | proto only, those 4 SDKs, any transport they support |

An `sdks=[…]` list is almost always a deliberate exclusion. Read the comment next to the gate for the reason. For example, the other SDKs mis-handle the input and join the gate after a fix.

## Run a scenario

Run every command from the repository root.

### 1. Prepare the orchestrator

If your network blocks public registries, point pip, cargo, Go and Maven at your mirror first.

Make the orchestrator virtual environment once:

```sh
python3 -m venv conformance/orchestrator/.venv
conformance/orchestrator/.venv/bin/pip install -e conformance/orchestrator
```

### 2. Build the harness

The runner builds the Rust harness and the mock on each run. Build the other harnesses first. If a harness is absent, the runner stops and prints its build command.

**rust** — do nothing. The runner builds it.

**python**

```sh
cd python && make dev && .venv/bin/python -m maturin develop --features testing && ../conformance/harness/python/scripts/gen_stubs.sh
```

**typescript**

```sh
cd typescript && npm install && npm run build:testing && cd ../conformance/harness/typescript && npm install && npm run build
```

**purego**

```sh
cd conformance/harness/purego && go build -tags testing -o bin/zerobus-testing-harness-purego .
```

**java** — needs a JDK and Maven. If your default `java` can't build this, point `JAVA_HOME` at a JDK (and keep it set when you run the test), e.g.:

```sh
export JAVA_HOME=/path/to/jdk      # e.g. /usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
```

Then build the native library and the harness:

```sh
(cd rust && cargo build --release -p zerobus-jni --features testing,avro)
mkdir -p java/src/main/resources/native/linux-x86_64
cp rust/target/release/libzerobus_jni.so java/src/main/resources/native/linux-x86_64/
mvn -f java install -DskipTests -Dgpg.skip=true -Dzerobus.skipNativeLibCheck=true
mvn -f conformance/harness/java package -Dzerobus.sdk.version=$(sed -n 's:^  <version>\(.*\)</version>$:\1:p' java/pom.xml | head -n1)
```

**dotnet** — install the .NET SDK at `~/.dotnet` with `dotnet-install.sh` (no sudo). Set these before building and running (the native library does not load without `LD_LIBRARY_PATH`, and `dotnet` must be on `PATH`):

```sh
export PATH="$HOME/.dotnet:$PATH"
export DOTNET_ROOT="$HOME/.dotnet"
export LD_LIBRARY_PATH="$PWD/dotnet/src/Zerobus/runtimes/linux-x64/native"
```

Then build:

```sh
bash dotnet/build_native.sh
(cd conformance/harness/dotnet && dotnet build)
```

**cpp** — install the gRPC C++ development packages first (they are not in the base image):

```sh
sudo apt-get update
sudo apt-get install -y libgrpc++-dev protobuf-compiler-grpc
```

Then build the harness. If a local `protoc` (version 33) shadows `libprotobuf-dev` (version 3.21), add `-DProtobuf_PROTOC_EXECUTABLE=/usr/bin/protoc` to the first command.

```sh
cmake -S conformance/harness/cpp -B conformance/harness/cpp/build
cmake --build conformance/harness/cpp/build
```

### 3. Run

```sh
./conformance/test run --sdk <sdk> --scenario <name> --transport <grpc|arrow_flight> --format <proto|json|avro|arrow>
```

- A scenario name is the function name. The loader walks every file under `conformance/scenarios/`.
- Leave out `--transport` or `--format` to run every valid combination for the SDK.
- Logs go to `conformance/.runs/`.

Example:

```sh
./conformance/test run --sdk rust --scenario empty_record --transport grpc --format proto
```

## Read the results

The summary prints one row per cell, then a totals line:

```
  STATE    TRANSPORT  FORMAT  DETAIL
  PASS     grpc       proto   4 checks
```

Each cell lands in one state:

| state | meaning |
|---|---|
| `PASS` | the scenario ran and every check held |
| `FAIL` | the scenario ran, but a check missed; the SDK behaved wrong |
| `ERROR` | an infra fault (a harness or mock RPC failed, or a build, launch, or timeout); not a wrong behaviour |
| `N-A` | valid and supported, but the gate or the schema excludes this cell, or the cell takes only pre-encoded bytes (.NET proto) and the scenario ingests record objects |
| `UNSUPPORTED` | the SDK does not ship this transport or format |
| `NOT-WIRED` | the SDK ships it, but the harness does not implement this slice yet |
| `INVALID` | the transport and format are not a valid pair |

Read these distinctions:

- `UNSUPPORTED` vs `NOT-WIRED` — the SDK cannot, or the harness is not wired yet. Only `NOT-WIRED` is work on our side.
- `FAIL` vs `ERROR` — a wrong SDK behaviour, or a broken harness or mock. A `FAIL` is a real finding. An `ERROR` means fix the infra and run again.
- There is no "expected divergence" state. A cross-SDK divergence shows as `PASS` on the SDKs that behave and `FAIL` on the one that does not.
