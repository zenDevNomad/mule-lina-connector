package de.ralsr.lina.mule.api;

import org.mule.runtime.extension.api.error.ErrorTypeDefinition;

/**
 * Fine-grained Mule error types raised by Lina operations ({@code LINA:SYNTAX},
 * {@code LINA:TYPE_ERROR}, {@code LINA:TIMEOUT}, etc.).
 */
public enum LinaErrorType implements ErrorTypeDefinition<LinaErrorType> {
    /** Syntax / parse error ({@code LP*}). */
    SYNTAX,

    /** Compilation, module resolution, or static analysis error ({@code LC*}). */
    COMPILATION,

    /** Type mismatch, assertion failure, or contract check error. */
    TYPE_ERROR,

    /** Input or output data format parsing/serialization error ({@code LF*}). */
    FORMAT_ERROR,

    /** Script execution exceeded the configured timeout or was cancelled ({@code LR011}). */
    TIMEOUT,

    /** Script execution exceeded a memory, step, call-depth, or output limit ({@code LR010}). */
    LIMIT_EXCEEDED,

    /** Runtime evaluation error ({@code LR*}). */
    RUNTIME,

    /** Connector configuration, resource loading, or backend worker error. */
    BACKEND
}
