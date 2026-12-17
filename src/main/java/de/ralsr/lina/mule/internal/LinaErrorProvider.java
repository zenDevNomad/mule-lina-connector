package de.ralsr.lina.mule.internal;

import de.ralsr.lina.mule.api.LinaErrorType;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Set;
import org.mule.runtime.extension.api.annotation.error.ErrorTypeProvider;
import org.mule.runtime.extension.api.error.ErrorTypeDefinition;

/**
 * Declares all {@code LINA:*} error types for Anypoint Studio, Anypoint Code
 * Builder, and Mule error-handling validation.
 */
public class LinaErrorProvider implements ErrorTypeProvider {

    private static final Set<ErrorTypeDefinition> ERROR_TYPES =
            new HashSet<>(EnumSet.allOf(LinaErrorType.class));

    @Override
    public Set<ErrorTypeDefinition> getErrorTypes() {
        return ERROR_TYPES;
    }
}
