package de.ralsr.lina.mule.internal;

import org.mule.metadata.api.model.MetadataType;
import org.mule.runtime.api.metadata.MetadataContext;
import org.mule.runtime.api.metadata.resolving.OutputTypeResolver;

/** Buffered byte arrays and repeatable streams both carry serialized bytes. */
public final class LinaOutputResolver implements OutputTypeResolver<Void> {
    @Override
    public String getCategoryName() {
        return "Lina";
    }

    @Override
    public String getResolverName() {
        return "LinaBinary";
    }

    @Override
    public MetadataType getOutputType(MetadataContext context, Void key) {
        return context.getTypeBuilder().binaryType().build();
    }
}
