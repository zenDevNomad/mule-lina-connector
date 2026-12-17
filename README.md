# Lina Connector for Mule 4

Run [Lina](https://lina-lang.up.railway.app/) data transformations natively inside **Mule 4**, **Anypoint Studio**, and **Anypoint Code Builder (ACB)** — with zero native dependencies out of the box.

## Highlights

- **Zero-install pure-Java WebAssembly backend (default)** — `lina_capi.wasm` is ahead-of-time compiled to Java 17 bytecode via [Chicory](https://chicory.dev/). No `.dylib`/`.so`/`.dll` files, no `--enable-native-access`, works seamlessly across Anypoint Studio, Anypoint Code Builder, CloudHub 2.0, Runtime Fabric, and on-prem Mule 4.
- **Optional native `lina serve` worker pool (`backend="SERVE"`)** — switch a single attribute on `<lina:config>` to delegate to a managed pool of native `lina serve` worker processes for peak native throughput on self-managed / container runtimes.
- **Superior developer UX in Studio & ACB**:
  - **Auto-header mode**: omit `%lina 0.1` / `output` / `---` for quick inline expressions (`{ total: sum(payload.items map $.price) }`).
  - **First-class external `.lina` files** (`scriptResource="lina/orders.lina"`): in **Anypoint Code Builder (VS Code)**, install the Lina VS Code extension (`lina-lsp`) for full autocomplete, live diagnostics, type hover, go-to-definition, and formatting on every `.lina` file in `src/main/resources/lina/`.
  - **Per-call output format override**: reuse one `.lina` script and emit `application/json`, `application/csv`, `application/xml`, or `application/yaml` via `outputMediaType`.
  - **Automatic Mule integration**: preserves Mule payload MIME types, unwraps `CursorStreamProvider` streams for chaining, converts Mule `attributes` POJOs (e.g. HTTP headers/queryParams) structurally, bridges Mule `<configuration-properties>` into `lina::Runtime::prop(...)`, and routes Lina `log(...)` calls to Mule's SLF4J logger (and optionally `attributes.logMessages`).
- **Four focused operations**:
  1. `<lina:transform>` — inline script or `.lina` file transformation with `payload`, `attributes`, `vars`, `extraInputs`, and `properties`.
  2. `<lina:transform-variables>` — multi-target transform evaluating multiple named scripts against the same inputs in a single step.
  3. `<lina:stream-transform>` — constant-memory streaming `InputStream -> InputStream` pipeline over JSON arrays, NDJSON, CSV, or XML.
  4. `<lina:check>` — validate payloads against typed Lina contracts (`input payload: Order`) or run compile-only script checks.
- **Typed Mule error handling**: maps Lina diagnostics with full caret-rendered source context to `LINA:SYNTAX`, `LINA:COMPILATION`, `LINA:TYPE_ERROR`, `LINA:FORMAT_ERROR`, `LINA:TIMEOUT`, `LINA:LIMIT_EXCEEDED`, `LINA:RUNTIME`, and `LINA:BACKEND`.

---

## Requirements

- **Java 17** (or Java 21 / 25)
- **Mule Runtime 4.6+** (tested on Mule 4.11.7)
- **Maven 3.9+** (for building from source)

---

## Build & Install Locally

```bash
mvn clean install
```

This runs Chicory's AOT compiler on `wasm/lina_capi.wasm`, compiles the Java 17 connector, runs the embedded Mule 4 functional test suite, and installs `de.ralsr.lina:mule-lina-connector:0.1.0:mule-plugin` into your local `~/.m2/repository`.

Add it to any Mule 4 application's `pom.xml`:

```xml
<dependency>
  <groupId>de.ralsr.lina</groupId>
  <artifactId>mule-lina-connector</artifactId>
  <version>0.1.0</version>
  <classifier>mule-plugin</classifier>
</dependency>
```

Refresh dependencies in **Anypoint Studio** or **Anypoint Code Builder** and the **Lina** module (with its icon and 4 operations) appears directly in your Mule Palette.

---

## Configuration (`<lina:config>`)

```xml
<mule xmlns="http://www.mulesoft.org/schema/mule/core"
      xmlns:lina="http://www.mulesoft.org/schema/mule/lina"
      xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
      xsi:schemaLocation="
        http://www.mulesoft.org/schema/mule/core http://www.mulesoft.org/schema/mule/core/current/mule.xsd
        http://www.mulesoft.org/schema/mule/lina http://www.mulesoft.org/schema/mule/lina/current/mule-lina.xsd">

  <configuration-properties file="app.properties"/>

  <lina:config name="Lina_Config"
               backend="WASM"
               resolveMuleProperties="true"
               languageVersion="0.1"
               defaultOutputMediaType="application/json"
               autoHeader="true"
               defaultTimeZone="UTC"
               untrusted="false"
               timeoutMs="30000"
               maxMemoryBytes="67108864"
               maxCallDepth="500"
               scriptCacheSize="256"
               captureLogsInAttributes="false">
    <lina:module-paths>
      <lina:module-path value="lina"/>
    </lina:module-paths>
  </lina:config>

</mule>
```

Configuration tabs in Anypoint Studio & ACB:

| Tab | Key Settings |
|---|---|
| **General** | `backend` (`WASM` \| `SERVE`), `modulePaths`, `resolveMuleProperties`, `defaultProperties` |
| **Language & Security** | `languageVersion`, `defaultOutputMediaType`, `autoHeader`, `defaultTimeZone`, `untrusted`, `fixedClockIso`, `randomSeed`, `captureLogsInAttributes` |
| **Limits** | `timeoutMs`, `maxMemoryBytes`, `maxSteps`, `maxCallDepth`, `maxStringBytes`, `maxCollectionLen`, `maxOutputBytes`, `maxJsonDepth`, `scriptCacheSize` |
| **Serve Backend** | `serveBinary`, `servePoolSize`, `serveRequestTimeoutMs`, `serveBorrowTimeoutMs`, `serveRetries`, `serveModuleDirectories` |

---

## Operation Examples

### 1. Inline Transform (with Auto-Header)

```xml
<lina:transform config-ref="Lina_Config">
  <lina:script><![CDATA[{
  customer: upper(payload.customer),
  total: sum(payload.items map $.price)
}]]></lina:script>
</lina:transform>
```

### 2. External `.lina` Script + Modules + Attributes + Variables + Extra Inputs

```xml
<lina:transform config-ref="Lina_Config"
                scriptResource="lina/orders.lina"
                attributes="#[attributes]"
                vars="#[vars]">
  <lina:extra-inputs>
    <lina:extra-input key="customers" value="#[vars.customerDirectory]"/>
  </lina:extra-inputs>
</lina:transform>
```

Inside `src/main/resources/lina/orders.lina`:

```lina
%lina 0.1
output application/json
import applyTax from lib::pricing
import prop from lina::Runtime
---
{
  orderId: payload.orderId,
  currency: prop("app.currency") default "EUR",
  requestId: attributes.headers."x-request-id",
  total: applyTax(payload.subtotal, (prop("app.taxRate") default "0.20") as Number)
}
```

### 3. Multi-Target Transform (`<lina:transform-variables>`)

```xml
<lina:transform-variables config-ref="Lina_Config" target="computed">
  <lina:targets>
    <lina:target key="greeting" value='"Hello, " ++ payload.name'/>
    <lina:target key="total" value="sum(payload.scores)"/>
    <lina:target key="stats" value="{ count: sizeOf(payload.scores), max: max(payload.scores) }"/>
  </lina:targets>
</lina:transform-variables>
```

Downstream expressions can directly access `#[vars.computed.greeting]` and `#[vars.computed.stats.max]`.

### 4. Constant-Memory Streaming (`<lina:stream-transform>`)

```xml
<lina:stream-transform config-ref="Lina_Config"
                       scriptResource="lina/stream-filter.lina"/>
```

### 5. Contract Validation (`<lina:check>`)

```xml
<lina:check config-ref="Lina_Config"
            scriptResource="lina/validate-order.lina"
            failOnError="true"/>
```

---

## Using the Optional Native `lina serve` Backend

When running on Docker, Kubernetes, Runtime Fabric, or on-prem servers where the native `lina` CLI is installed:

```xml
<lina:config name="Lina_Native_Config"
             backend="SERVE"
             serveBinary="/usr/local/bin/lina"
             servePoolSize="4"
             serveRequestTimeoutMs="30000">
  <lina:serve-module-directories>
    <lina:serve-module-directory value="${mule.home}/apps/${app.name}/lina"/>
  </lina:serve-module-directories>
</lina:config>
```

---

## Refreshing `wasm/lina_capi.wasm`

To update the embedded Lina engine from a newer `lina-lang` checkout:

```bash
cd ../lina-lang
cargo build --package lina-capi --target wasm32-wasip1 --profile wasm
cp target/wasm32-wasip1/wasm/lina_capi.wasm ../mule-lina-connector/wasm/lina_capi.wasm
cd ../mule-lina-connector
mvn clean test package
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
