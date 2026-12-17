# Lina Connector for MuleSoft

Run [Lina](https://lina.ralsr.de/) data transformations natively inside **Mule Runtime**, **Anypoint Studio**, and **Anypoint Code Builder (ACB)** — with zero native dependencies out of the box.

## Highlights

- **Zero-install pure-Java WebAssembly backend (default)** — `lina_capi.wasm` is ahead-of-time compiled to Java 17 bytecode via [Chicory](https://chicory.dev/). No `.dylib`/`.so`/`.dll` files, no `--enable-native-access`, works seamlessly across Anypoint Studio, Anypoint Code Builder, CloudHub 2.0, Runtime Fabric, and on-prem Mule Runtime.
- **Optional native `lina serve` worker pool (`backend="SERVE"`)** — switch a single attribute on `<lina:config>` to delegate to a managed pool of native `lina serve` worker processes for peak native throughput on self-managed / container runtimes.
- **Zero-boilerplate Mule integration**:
  - `payload`, `attributes`, and `vars` are bound automatically on every operation (just like DataWeave).
  - Module imports resolve from `src/main/resources` by default (matching DataWeave, e.g. `import applyTax from modules::pricing`), with `src/main/resources/lina/` as a fallback.
  - **Auto-header mode**: omit `%lina 0.1` / `output` / `---` for quick inline expressions (`{ total: sum(payload.items map $.price) }`).
  - **First-class external `.lina` files** (`scriptResource="lina/orders.lina"`): in **Anypoint Code Builder (VS Code)**, install the Lina VS Code extension (`lina-lsp`) for full autocomplete, live diagnostics, type hover, go-to-definition, and formatting.
  - **Per-call output format override**: reuse one `.lina` script and emit `application/json`, `application/csv`, `application/xml`, or `application/yaml` via `outputMediaType`.
  - **Mule properties & logging**: bridges `<configuration-properties>` into `lina::Runtime::prop(...)`, preserves Mule MIME types, unwraps `CursorStreamProvider` streams for chaining, and routes Lina `log(...)` calls to SLF4J.
- **Two focused operations**:
  1. `<lina:transform>` — inline script or `.lina` file transformation, with automatic constant-memory streaming (`InputStream -> InputStream`) over JSON arrays, NDJSON, CSV, or XML when the script declares `streaming=true` / `deferred=true` or when `streaming="true"` is set.
  2. `<lina:check>` — validate payloads against typed Lina contracts (`input payload: Order`) or run compile-only script checks.
- **Typed Mule error handling**: maps Lina diagnostics with full caret-rendered source context to `LINA:SYNTAX`, `LINA:COMPILATION`, `LINA:TYPE_ERROR`, `LINA:FORMAT_ERROR`, `LINA:TIMEOUT`, `LINA:LIMIT_EXCEEDED`, `LINA:RUNTIME`, and `LINA:BACKEND`.

---

## Requirements

- **Java 17** (or Java 21 / 25)
- **Mule Runtime 4.6+** (tested on Mule Runtime 4.11.7)
- **Maven 3.9+** (for building from source)

---

## Build & Install Locally

```bash
mvn clean install
```

Add the dependency to any Mule application's `pom.xml`:

```xml
<dependency>
  <groupId>de.ralsr.lina</groupId>
  <artifactId>mule-lina-connector</artifactId>
  <version>0.1.0</version>
  <classifier>mule-plugin</classifier>
</dependency>
```

Refresh dependencies in **Anypoint Studio** or **Anypoint Code Builder** and the **Lina** module (with its icon, `Transform`, and `Check / Validate` operations) appears directly in your Mule Palette.

---

## Quick Start

### 1. Minimal Configuration (`<lina:config>`)

```xml
<configuration-properties file="app.properties"/>

<lina:config name="Lina_Config"/>
```

That's it — pure-Java WebAssembly (`backend="WASM"`), Mule `<configuration-properties>` bridging, auto-header mode, and `src/main/resources` module resolution are all enabled by default.

### 2. Inline or External Transform

```xml
<!-- External .lina file (payload, attributes, vars, and prop() are available automatically) -->
<lina:transform config-ref="Lina_Config" scriptResource="lina/orders.lina"/>

<!-- Quick inline script (auto-header omits %lina / output / ---) -->
<lina:transform config-ref="Lina_Config">
  <lina:script><![CDATA[{
  customer: upper(payload.customer),
  total: sum(payload.items map $.price)
}]]></lina:script>
</lina:transform>
```

### 3. Setting Variables (Mule Java SDK Single-Output Note)

> **Important Mule SDK note:** Unlike MuleSoft's built-in internal `ee:transform` processor, third-party Mule Java SDK extensions can only return a single `Result` per operation and cannot directly write multiple top-level `vars.*` slots.

To store a transformation result in a flow variable without modifying `payload`, use Mule's standard **`target`** attribute (**Advanced -> Target Variable**):

```xml
<!-- Single top-level variable -> #[vars.greeting] (payload stays intact) -->
<lina:transform config-ref="Lina_Config" target="greeting">
  <lina:script><![CDATA["Hello, " ++ payload.name]]></lina:script>
</lina:transform>

<!-- Multiple derived values in one step -> #[vars.computed.total], #[vars.computed.isVip] -->
<lina:transform config-ref="Lina_Config" target="computed">
  <lina:script><![CDATA[{
  greeting: "Hello, " ++ payload.name,
  total: sum(payload.items map $.price),
  isVip: payload.tier == "GOLD"
}]]></lina:script>
</lina:transform>
```

### 4. Constant-Memory Streaming

Just like DataWeave, streaming uses the regular `<lina:transform>` operation — set `streaming=true` on `input payload` or `deferred=true` on `output` in your script (or enable `streaming="true"` on `<lina:transform>` under **Advanced**):

```xml
<lina:transform config-ref="Lina_Config"
                scriptResource="lina/stream-filter.lina"/>
```

```lina
%lina 0.1
input payload application/json streaming=true
output application/json
---
(payload filter (item) -> item.amount >= 50)
  map (item) -> { id: item.id, doubled: item.amount * 2 }
```

### 5. Contract Validation (`<lina:check>`)

```xml
<lina:check config-ref="Lina_Config"
            scriptResource="lina/validate-order.lina"
            failOnError="true"/>
```

---

## Advanced Configuration Reference

Configuration tabs in Anypoint Studio & ACB:

| Tab | Key Settings |
|---|---|
| **General** | `backend` (`WASM` \| `SERVE`), `modulePaths` (optional custom classpath subfolders; defaults to `src/main/resources` first, then `lina/`), `resolveMuleProperties`, `defaultProperties` |
| **Language & Security** | `languageVersion`, `defaultOutputMediaType`, `autoHeader`, `defaultTimeZone`, `untrusted`, `fixedClockIso`, `randomSeed`, `captureLogsInAttributes` |
| **Limits** | `timeoutMs`, `maxMemoryBytes`, `maxSteps`, `maxCallDepth`, `maxStringBytes`, `maxCollectionLen`, `maxOutputBytes`, `maxJsonDepth`, `scriptCacheSize` |
| **Serve Backend** | `serveBinary`, `servePoolSize`, `serveRequestTimeoutMs`, `serveBorrowTimeoutMs`, `serveRetries`, `serveModuleDirectories` |

### Optional Native `lina serve` Backend

```xml
<lina:config name="Lina_Native_Config"
             backend="SERVE"
             serveBinary="/usr/local/bin/lina"
             servePoolSize="4"
             serveRequestTimeoutMs="30000"/>
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
