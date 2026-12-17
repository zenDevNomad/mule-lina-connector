package de.ralsr.lina.mule.internal;

import org.mule.metadata.api.model.MetadataType;
import org.mule.runtime.api.metadata.MetadataContext;
import org.mule.runtime.api.metadata.resolving.OutputTypeResolver;

/**
 * Declares DataSense output metadata for {@code lina:transform-variables} in
 * Anypoint Studio and Anypoint Code Builder.
 */
public class LinaTargetsOutputResolver implements OutputTypeResolver<Object> {

    @Override
    public String getCategoryName() {
        return "LinaTargets";
    }

    @Override
    public MetadataType getOutputType(MetadataContext context, Object key) {
        return context.getTypeBuilder().objectType().build();
    }
}
