package de.ralsr.lina.mule.internal;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

import de.ralsr.lina.mule.api.LinaMetadata;
import org.mule.runtime.api.scheduler.Scheduler;
import org.mule.runtime.api.scheduler.SchedulerService;
import org.mule.runtime.extension.api.exception.ModuleException;
import org.mule.runtime.extension.api.runtime.operation.Result;
import org.mule.runtime.extension.api.runtime.process.CompletionCallback;

/** Tests control when the scheduled work runs. */
final class TransformCallback implements CompletionCallback<Object, LinaMetadata> {
    int calls;
    private Result<Object, LinaMetadata> result;
    private Throwable error;

    static LinaConfiguration configuration(Scheduler scheduler) {
        var config = new LinaConfiguration();
        config.schedulerService = mock(SchedulerService.class);
        when(config.schedulerService.ioScheduler()).thenReturn(scheduler);
        config.getServeOptions().setServePoolSize(1);
        return config;
    }

    static LinaConfiguration synchronousConfiguration() {
        var scheduler = mock(Scheduler.class);
        doAnswer(call -> {
            call.getArgument(0, Runnable.class).run();
            return null;
        }).when(scheduler).execute(any());
        return configuration(scheduler);
    }

    @Override
    public void success(Result<Object, LinaMetadata> response) {
        calls++;
        result = response;
    }

    @Override
    public void error(Throwable failure) {
        calls++;
        error = failure;
    }

    Result<Object, LinaMetadata> result() {
        assertEquals(1, calls);
        if (error != null) {
            throw new AssertionError(error);
        }
        assertNotNull(result);
        return result;
    }

    ModuleException error() {
        assertEquals(1, calls);
        assertNull(result);
        assertTrue(error instanceof ModuleException);
        return (ModuleException) error;
    }
}
