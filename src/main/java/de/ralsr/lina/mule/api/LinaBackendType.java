package de.ralsr.lina.mule.api;

/**
 * Execution backend for the Mule 4 Lina connector.
 */
public enum LinaBackendType {
    /**
     * Pure-Java WebAssembly (Chicory AOT bytecode). Zero native libraries,
     * runs anywhere Java 17+ runs (Anypoint Studio, Anypoint Code Builder,
     * CloudHub 2.0, Runtime Fabric, on-prem).
     */
    WASM,

    /**
     * Pooled native {@code lina serve} worker processes communicating over
     * framed stdio JSON-RPC. Requires the {@code lina} binary on the host.
     */
    SERVE
}
