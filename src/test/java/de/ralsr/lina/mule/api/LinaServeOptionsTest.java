package de.ralsr.lina.mule.api;

import static org.junit.Assert.assertEquals;

import org.junit.Test;

public class LinaServeOptionsTest {
    @Test
    public void defaultPoolGrowsOnlyOnLargerHosts() {
        assertEquals(4, LinaServeOptions.defaultPoolSize(1));
        assertEquals(4, LinaServeOptions.defaultPoolSize(8));
        assertEquals(5, LinaServeOptions.defaultPoolSize(9));
        assertEquals(5, LinaServeOptions.defaultPoolSize(10));
        assertEquals(6, LinaServeOptions.defaultPoolSize(11));
        assertEquals(6, LinaServeOptions.defaultPoolSize(128));
    }

    @Test
    public void explicitSizesAreIndependentOfTheDefaultBounds() {
        var options = new LinaServeOptions();
        assertEquals(LinaServeOptions.defaultPoolSize(Runtime.getRuntime().availableProcessors()),
                options.getServePoolSize());
        options.setServePoolSize(1);
        assertEquals(1, options.getServePoolSize());
        options.setServePoolSize(8);
        assertEquals(8, options.getServePoolSize());
    }
}
