package de.ralsr.lina.mule.internal;

import de.ralsr.lina.mule.api.LinaErrorType;
import org.mule.runtime.extension.api.annotation.Configurations;
import org.mule.runtime.extension.api.annotation.Extension;
import org.mule.runtime.extension.api.annotation.dsl.xml.Xml;
import org.mule.runtime.extension.api.annotation.error.ErrorTypes;
import org.mule.sdk.api.annotation.JavaVersionSupport;
import org.mule.sdk.api.meta.JavaVersion;

/**
 * Mule 4 extension for the Lina data transformation language.
 *
 * <p>Runs Lina transformations directly inside Mule 4 using either the built-in
 * pure-Java WebAssembly (Chicory AOT) runtime or an optional pooled
 * {@code lina serve} native sidecar backend.
 */
@Extension(name = "Lina")
@Xml(prefix = "lina")
@JavaVersionSupport({JavaVersion.JAVA_17, JavaVersion.JAVA_21, JavaVersion.JAVA_25})
@ErrorTypes(LinaErrorType.class)
@Configurations(LinaConfiguration.class)
public class LinaExtension {
}
