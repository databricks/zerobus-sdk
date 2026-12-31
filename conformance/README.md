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
| `gate(formats=["json"], sdks=["rust", "python", "java", "cpp", "purego", "dotnet"])` | json on every SDK but TypeScript — a JavaScript number cannot hold an integer past 2^53 |

A scenario runs on every SDK by default. The static capability list (Layer A) and the checked behaviour (Layer B) already say what each SDK should do — including the errors and absences we expect. List `sdks` only to exclude an SDK on purpose, for a reason we document: a bug pending a fix, or a known limitation. Do not use it to hide a missing capability - the create-step check proves that per cell.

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

The runner prints one row per cell, then a totals line. The `STATE` column is the **final outcome** — the one result you read:

```
  STATE    TRANSPORT  FORMAT  DETAIL
  PASS     grpc       proto   4 checks
```

The orchestrator builds the final outcome from two layers. You do not read either layer on its own.

- **Layer A — orchestrator cell state.** What the orchestrator decides from the static capability table, before any stream opens.
- **Layer B — harness RPC outcome.** What the harness answers when a stream does open.

### Layer A: orchestrator cell state

The orchestrator places each cell from the capability table:

| Layer A | the orchestrator's call |
|---|---|
| `INVALID` | the transport and format are not a real pair |
| `UNSUPPORTED` | the SDK does not ship this transport or format |
| `N-A` | a scenario gate or the schema leaves this cell out |
| `NOT-WIRED` | the SDK ships it; the harness has no path yet |
| *runs* | the table says this cell executes |

The first four settle the cell alone — no stream opens. Only *runs* reaches Layer B. For a *runs* cell, Layer A also holds one expectation: the table says the create's **mode** is wired, or not.

### Layer B: harness RPC outcome

When a cell runs, the orchestrator opens the stream and the harness answers:

| Layer B | meaning |
|---|---|
| `ok` | the stream opened |
| `unwired` | the harness has no path for this mode |
| `sdk-error` | the SDK refused |
| `crash` | the harness process failed |

A "mode" is a capability above transport and format: a proto object stream, or a JSON object stream. An SDK with no path for a mode must answer `unwired`. It must not fall back to another path.

### Final outcome: the combination you read

A settled cell reads as its Layer-A state: `INVALID`, `UNSUPPORTED`, `N-A`, or `NOT-WIRED`. Only `NOT-WIRED` is our work.

A cell that runs reads as the combination of Layer A's expectation (is the mode wired?) and Layer B's answer:

| Layer A expects | Layer B | final outcome | what it means — what to do |
|---|---|---|---|
| mode wired | `ok` | run body → `PASS`/`FAIL` (`ERROR` on an infra fault) | normal. A `FAIL` is an SDK bug — read the diff |
| mode wired | `unwired` | `FAIL` | the harness lost a wired path — fix the harness |
| mode wired | `sdk-error` | `FAIL` | the SDK refused a stream it should open |
| mode not wired | `unwired` | `PASS` | the absence is proven — nothing to do |
| mode not wired | `ok` | `FAIL` | a capability appeared — update the table, wire the body |
| mode not wired | `sdk-error` | `FAIL` | the harness called the SDK instead of answering `unwired` |
| either | `crash` | `FAIL` | the harness (SDK) process exited during the cell |

A harness process that exits during a cell is the SDK crashing (the harness is a thin pass-through), so it is a `FAIL`, not infra. Everything else that goes wrong — a build or launch failure, an RPC failure from a still-live harness, a mock RPC failure, a timeout — is `ERROR`: infra, not an SDK bug. Fix the infra and rerun.
