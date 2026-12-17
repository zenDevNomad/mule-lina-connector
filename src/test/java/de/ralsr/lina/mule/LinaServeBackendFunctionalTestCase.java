package de.ralsr.lina.mule;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;

import de.ralsr.lina.mule.api.LinaMetadata;
import java.io.File;
import java.net.URL;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mule.functional.junit4.MuleArtifactFunctionalTestCase;
import org.mule.runtime.api.event.Event;
import org.mule.runtime.api.message.Message;

/**
 * Functional test for the optional native {@code backend="SERVE"} worker pool.
 * Runs automatically when a native {@code lina} binary is installed locally.
 */
public class LinaServeBackendFunctionalTestCase extends MuleArtifactFunctionalTestCase {

    private static String resolvedBinary;

    @BeforeClass
    public static void locateLinaBinary() throws Exception {
        resolvedBinary = findLinaBinary();
        Assume.assumeTrue("Native 'lina' binary not installed; skipping SERVE backend test", resolvedBinary != null);
        System.setProperty("lina.test.binary", resolvedBinary);
        URL linaDir = LinaServeBackendFunctionalTestCase.class.getClassLoader().getResource("lina");
        if (linaDir != null) {
            File linaFile = new File(linaDir.toURI());
            System.setProperty("lina.test.moduleDir", linaFile.getAbsolutePath());
            System.setProperty("lina.test.resourcesDir", linaFile.getParentFile().getAbsolutePath());
        }
    }

    @Override
    protected String getConfigFile() {
        return "test-mule-serve-config.xml";
    }

    @Test
    public void nativeServePoolTransform() throws Exception {
        Event event = flowRunner("serve-transform-flow").run();
        Message message = event.getMessage();

        String json = String.valueOf(event.getVariables().get("rawOutput").getValue());
        assertThat(json, containsString("\"orderId\": \"SRV-1\""));
        assertThat(json, containsString("\"service\": \"order-api-serve\""));
        assertThat(json, containsString("\"currency\": \"EUR\""));
        assertThat(json, containsString("\"region\": \"US\""));
        assertThat(json, containsString("\"requestId\": \"srv-req-1\""));
        assertThat(json, containsString("\"customerName\": \"Alan Turing\""));
        assertThat(json, containsString("\"totalWithTax\": 60"));

        LinaMetadata meta = (LinaMetadata) message.getAttributes().getValue();
        assertThat(meta.getBackend(), is("SERVE"));
        assertThat(meta.getLogMessages().isEmpty(), is(false));
    }

    private static String findLinaBinary() {
        String prop = System.getProperty("lina.test.binary");
        if (prop != null && new File(prop).canExecute()) {
            return prop;
        }
        String[] candidates = {
            "/opt/homebrew/bin/lina",
            "/usr/local/bin/lina",
            System.getProperty("user.home") + "/.local/bin/lina"
        };
        for (String candidate : candidates) {
            if (new File(candidate).canExecute()) {
                return candidate;
            }
        }
        return null;
    }
}
