# Lina Connector for Mule 4

Use one `mule-plugin` dependency to validate or transform a Mule event with
[Lina](https://github.com/zenDevNomad/lina-lang). The connector bundles
**[Lina 0.2.0](https://github.com/zenDevNomad/lina-lang/releases/tag/v0.2.0)**
on all five platforms. Each configuration starts its own pool of long-lived
`lina serve` processes and exchanges data with them over private pipes. No JNI library,
separate service or CLI installation is required.

## Try the orders app

Use Java 17 and the included Maven wrapper (`mvnw.cmd` on Windows). The
wrapper downloads Maven 3.9.9 and checks its SHA-256 digest. The Mule extension
plugin uses a resolver API that is missing in Maven 3.10.2.
The connector declares Mule 4.9.0 as its minimum.
The example runs MUnit on Mule 4.9.23. The connector tests use Mule 4.11.7.

```sh
./mvnw clean install
./mvnw -f examples/orders-api/pom.xml clean package
```

The first command installs the connector into your local Maven repository.
The second command tests and packages [the sample app](examples/orders-api). Its
[flow](examples/orders-api/src/main/mule/orders-api.xml) accepts a JSON order,
checks the contract, normalizes customer keys and calculates tax. For example,
an order with `subtotal` 100 and `app.taxRate` 0.20 returns `totalWithTax` 120.
A nonnumeric subtotal raises `LINA:TYPE_ERROR`.

Add the dependency below to your app and rebuild it. Leave `serveBinary` unset
to use the bundled engine. Build agents also need the updated artifact in
their local or configured Maven repository.

```xml
<dependency>
  <groupId>de.ralsr.lina</groupId>
  <artifactId>mule-lina-connector</artifactId>
  <version>0.2.0</version>
  <classifier>mule-plugin</classifier>
</dependency>
```

## Validate and transform

Declare the `lina` namespace and schema as in the sample app. Place the
configuration at the top level and the operations inside a flow.

```xml
<lina:config name="Lina_Config"/>

<flow name="process-order">
  <lina:check config-ref="Lina_Config" target="validation"
              scriptResource="lina/validate-order.lina"/>
  <lina:transform config-ref="Lina_Config">
    <lina:script><![CDATA[{
      id: payload.orderId,
      customer: mapKeysDeep(payload.customer, (key) -> camelize(key))
    }]]></lina:script>
  </lina:transform>
</flow>
```

The [validation script](examples/orders-api/src/main/resources/lina/validate-order.lina)
declares the input contract. Both operations replace the payload by default.
`target="validation"` saves the result in `vars.validation` so the transform
receives the original order. Use a repeatable stream when multiple processors
need to read it. `compileOnly="true"` checks just the script. With
`failOnError="false"`, validation failures return a result with `valid=false`.

Supply an inline script or a `scriptResource` relative to `src/main/resources`.
Expressions without a header default to JSON output. Scripts can reference
`payload`, `attributes` and `vars`. To compute several values for downstream
processors, return an object with `target="computed"` and read its fields,
for example `#[vars.computed.id]`.

Module imports use the deployed application root and then `lina/`.
Worker processes ignore the host’s `LINA_PATH`.
For example, `import applyTax from modules::pricing` loads
[modules/pricing.lina](examples/orders-api/src/main/resources/modules/pricing.lina).
For a literal `prop("app.taxRate")`, operation properties take precedence over
configuration defaults and Mule application properties. Use explicit properties
for names computed at runtime. Disable `resolveMuleProperties` when a script
should only see explicitly supplied properties.

## Streaming and operating limits

```lina
%lina 0.1
input payload application/json streaming=true
output application/json
---
(payload filter (order) -> order.subtotal >= 100)
  map (order) -> { id: order.orderId, amount: order.subtotal }
```

The connector sends streams and byte arrays to workers in binary chunks.
Small in-memory inputs can travel in a single frame without Base64
conversion. You can also request this transport with `streaming="true"` on
the operation or a streaming input or deferred output directive. The execution
plan determines whether records can be processed incrementally. A global sort,
for example, can still require the whole input. See the
[streaming guide](https://lina.ralsr.de/tools/cli/#streaming).

The connector completes the transform before returning the result. JSON
results up to 2 MiB use a repeatable byte array. Explicit streaming, other
formats and larger results return an `InputStream`. On the chunked path the
connector spills output above 2 MiB to a temporary file and removes it when
the returned stream closes. Mule may additionally buffer repeatable streams.
Nested JSON variables keep their media type and are decoded as JSON. Each
nested JSON byte array or repeatable stream is limited to 2 MiB. Prefer the payload for large data. Transform attributes report
the output type, byte count, duration and whether the plan streamed.

Transform uses a Mule completion callback. Compilation, resource loading and
worker calls run on Mule’s I/O scheduler. Check remains blocking.

For eligible inline scripts, the worker compiles a plan that the connector
caches and runs in Java. These plans can filter an array of objects, select
fields from a single object and count array items. A single value can also
use one addition, subtraction or multiplication per output field. Both
operands must be signed 32-bit integers. Other arithmetic goes to the worker.
The input must be UTF-8 JSON in a byte array or a JDK `ByteArrayInputStream`.
Input and output must each fit in 8 KiB.

Keep the default limits enabled. The connector supports this path with a
30-second timeout, 64 MiB memory budget and call depth of 500. If the plan
cannot satisfy the configured limits, the worker handles the original request.
Explicit streaming, custom event expressions and unsupported inputs also use
the worker. The worker request timeout applies independently to worker calls.

The transform's `executionTimeMs` starts when Mule calls the operation.
Measure the full flow to include scheduling delays and output consumption.

Each configuration starts one worker per two processors visible to Mule,
rounded up, with a minimum of four and a maximum of six by default. Set
`servePoolSize` explicitly to choose a different count. An unexpected
worker exit can fail an event. The pool replaces the process and never replays
a streamed request. Workers share the host's available CPU, disk, memory and
OS permissions with Mule. Configure host limits and size the pool accordingly.
Lina execution limits do not bound total process memory.

| Configuration group | Settings |
| --- | --- |
| General | `modulePaths`, `resolveMuleProperties`, `defaultProperties` |
| Language and security | `languageVersion`, `defaultOutputMediaType`, `autoHeader`, `defaultTimeZone`, `untrusted`, `fixedClockIso`, `randomSeed`, `captureLogsInAttributes` |
| Limits | `timeoutMs`, `maxMemoryBytes`, `maxSteps`, `maxCallDepth`, `maxStringBytes`, `maxCollectionLen`, `maxOutputBytes`, `maxJsonDepth`, `scriptCacheSize` |
| Worker pool | `servePoolSize`, `serveRequestTimeoutMs`, `serveBorrowTimeoutMs`, `serveRetries`, `serveModuleDirectories`, `serveBinary` |

Handle failures with `LINA:SYNTAX`, `LINA:COMPILATION`, `LINA:TYPE_ERROR`,
`LINA:FORMAT_ERROR`, `LINA:TIMEOUT`, `LINA:LIMIT_EXCEEDED`, `LINA:RUNTIME` or
`LINA:BACKEND`. The default execution, worker request and pool borrow timeouts
are each 30 seconds.

## Deployment and verification

The JAR includes Linux and macOS workers for x86-64 and ARM64, and a Windows
x86-64 worker. The runtime must allow child processes and writable temporary
storage. Check the rules of your deployment environment before using the
connector on a managed platform. Each configuration extracts one executable
into its own private temporary directory and removes it on disposal.
If the temporary filesystem disallows execution, set `serveBinary` to an
absolute executable path on an approved filesystem. The executable must support
[Lina serve protocol 2](https://github.com/zenDevNomad/lina-lang/blob/main/docs/serve.md).
Initialization fails if the worker cannot start or speaks a different protocol.

[workers.json](src/main/resources/META-INF/lina-native/workers.json) records
the Lina version, source revision or snapshot digest, and SHA-256 digest of
every bundled worker. The CI matrix checks the contents of the packaged JAR
and exercises both inline and chunked transforms on each target. Run the same
check locally with Python 3.11 or later.

```sh
python3 scripts/workers.py verify target/*-mule-plugin.jar
```

To bundle a published release, put the five native archives listed in
`../lina-lang/website/src/generated/downloads.json` in `../lina-lang/target/downloads/`.
Run `python3 scripts/workers.py bundle ../lina-lang --release`. It checks each
archive and CLI against the release manifest and copies the original binaries
and notices. Rebuild the JAR and run the verification command above.

To compile the workers from source, check out a clean Lina revision next
to this repository. On macOS, install the five Rust targets listed in
[scripts/workers.py](scripts/workers.py), Cargo Auditable, Cargo Zigbuild,
Zig, MinGW-w64 and Cargo About. Run `python3 scripts/workers.py bundle ../lina-lang`,
then repeat the build and verification steps. Review the manifest and notices
with the binaries.

For an unpublished local candidate, run `python3 scripts/workers.py bundle ../lina-lang --snapshot`.
This builds from a temporary copy of the workspace sources, including new files
that Git has yet to track. The manifest records their combined SHA-256 digest
in `sourceSha256` and leaves `revision` null.

## Benchmarks

The [small-request chart](https://lina.ralsr.de/benchmarks/flows/#small-requests)
compares throughput, latency and memory as the JSON payload changes.
The [warm flow results](https://lina.ralsr.de/benchmarks/flows/#warm-flows) compare
the [actual Transform Message and Lina flows](src/test/resources/bench-mule-config.xml)
in one warm Mule instance. The optional benchmark profile supplies Mule EE
components to the test runtime only. Benchmarking requires Maven access to
the Mule EE dependencies. The orders sample uses the community runtime. In the sibling Lina repository, run
`node website/scripts/run-benchmarks.mjs --with-mule` with the tools listed on
the benchmark page. Each timer includes consumption of the entire output.
The harness checks both outputs per case and publishes CLI and Mule ratios
separately.

### Concurrent and sustained load

From the sibling Lina repository, use Java 17, Node.js and a Unix host with
`ps`. The same Mule EE dependencies are required. The benchmark runs locally
and takes about 18 minutes. Add `--smoke` for a short wiring check.

```sh
node website/scripts/run-load-benchmarks.mjs
```

The report goes to this connector's `target/mule-load.json`. To refresh the
website snapshot, pass `website/src/generated/load-benchmarks.json` as the output path.
The harness starts a fresh Mule JVM for each engine and workload. Lina uses
the default pool size. The harness verifies the observed worker count against
the connector's default. Each client waits for the full result before sending
the next request. We check the reference response against a JavaScript filter,
then verify the CRC32C of every response while consuming it.

The three sizes use 25, 50,000 and 250,000 orders. The largest uses streaming.
At each size, 1, 4 and 8 clients run for 15 seconds each after a six-second
warmup. A separate five-minute run uses four clients and repeats 90 small
requests, nine batches and one stream per 100 requests. The report includes
throughput, latency percentiles in milliseconds and sampled resident memory.
Memory covers the test JVM plus its workers, sampled together every 250 ms.
Shared pages may count twice and short peaks can fall between samples.
These synthetic flows exclude HTTP, external services and cold startup.

## License

[Apache License 2.0](LICENSE). The [worker bundle](src/main/resources/META-INF/lina-native)
contains the Lina license and third-party notices.
