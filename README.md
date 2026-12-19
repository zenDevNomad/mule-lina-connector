# Lina Connector for Mule 4

Use one `mule-plugin` dependency to validate or transform a Mule event with
[Lina](https://github.com/zenDevNomad/lina-lang). The connector comes with the
native engine. Each configuration starts its own pool of long-lived `lina serve`
processes and exchanges data with them over private pipes. No JNI library,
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
The second tests and packages [the sample app](examples/orders-api). Its
[flow](examples/orders-api/src/main/mule/orders-api.xml) accepts a JSON order,
checks the contract, normalizes customer keys and calculates tax. For example,
an order with `subtotal` 100 and `app.taxRate` 0.20 returns `totalWithTax` 120.
A nonnumeric subtotal raises `LINA:TYPE_ERROR`.

After installation, add this dependency to your app. Build agents also need the
artifact in their local or configured Maven repository.

```xml
<dependency>
  <groupId>de.ralsr.lina</groupId>
  <artifactId>mule-lina-connector</artifactId>
  <version>0.1.0</version>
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

The connector sends stream payloads and byte arrays of at least 64 KiB in
binary chunks. You can also request this transport with `streaming="true"` on
the operation or a streaming input or deferred output directive. The execution
plan determines whether records can be processed incrementally. A global sort,
for example, can still require the whole input. See the
[streaming guide](https://lina.ralsr.de/guide/streaming/).

The connector completes the transform before returning an `InputStream`.
On the chunked path it spills output above 2 MiB to a temporary file and
removes the file when the returned stream closes. Mule may additionally buffer
repeatable streams. Streams nested in variables must be repeatable and at most
2 MiB each. Prefer the payload for large data. Transform attributes report
the output type, byte count, duration and whether the plan streamed.

The worker pool defaults to four processes per configuration. An unexpected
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
the Lina source revision and SHA-256 digest of every bundled worker. The CI
matrix checks the contents of the packaged JAR and exercises a chunked
transform on each target. Run the same check locally with Python 3.11 or later.

```sh
python3 scripts/workers.py verify target/*-mule-plugin.jar
```

To update the bundle, check out a clean Lina source revision next to this
repository. On macOS, install the five Rust targets listed in
[scripts/workers.py](scripts/workers.py), Cargo Auditable, Cargo Zigbuild,
Zig, MinGW-w64 and Cargo About. Run `python3 scripts/workers.py bundle ../lina-lang`,
then repeat the build and verification steps. Review the manifest and notices
with the binaries.

## Benchmarks

The [benchmark results](https://lina.ralsr.de/benchmarks/#warm-flows) compare
the [actual Transform Message and Lina flows](src/test/resources/bench-mule-config.xml)
in one warm Mule instance. The optional benchmark profile supplies Mule EE
components to the test runtime only. Benchmarking requires Maven access to
the Mule EE dependencies. The orders sample uses the community runtime. In the sibling Lina repository, run
`node website/scripts/run-benchmarks.mjs --with-mule` with the tools listed on
the benchmark page. Each timer includes consumption of the entire output.
The harness checks both outputs per case and publishes CLI and Mule ratios
separately.

## License

[Apache License 2.0](LICENSE). The [worker bundle](src/main/resources/META-INF/lina-native)
contains the Lina license and third-party notices.
