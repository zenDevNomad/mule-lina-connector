package de.ralsr.lina.mule;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.fail;

import de.ralsr.lina.mule.api.LinaMetadata;
import de.ralsr.lina.mule.api.LinaValidationResult;
import java.util.List;
import java.util.Map;
import org.junit.Test;
import org.mule.functional.junit4.MuleArtifactFunctionalTestCase;
import org.mule.runtime.api.event.Event;
import org.mule.runtime.api.exception.MuleException;
import org.mule.runtime.api.message.Message;
import org.mule.runtime.api.meta.model.operation.ExecutionType;

/**
 * End-to-end functional tests running real Mule 4 flows against the Lina
 * connector's process-isolated bundled native worker pool (including streaming).
 */
public class LinaConnectorFunctionalTestCase extends MuleArtifactFunctionalTestCase {

    @Override
    protected String getConfigFile() {
        return "test-mule-config.xml";
    }

    @Test
    public void transformUsesACallbackAndCheckRemainsBlocking() {
        var config = muleContext.getExtensionManager().getExtension("Lina").orElseThrow()
                .getConfigurationModel("config").orElseThrow();
        assertThat(config.getOperationModel("transform").orElseThrow().isBlocking(), is(false));
        assertThat(config.getOperationModel("check").orElseThrow().getExecutionType(), is(ExecutionType.BLOCKING));
    }

    @Test
    public void malformedJsonRaisesFormatError() throws Exception {
        var extension = muleContext.getExtensionManager().getExtension("Lina").orElseThrow();
        assertThat(extension.getErrorModels().stream().anyMatch(error ->
                "LINA".equals(error.getNamespace()) && "FORMAT_ERROR".equals(error.getType())), is(true));
        var event = flowRunner("malformed-json-flow").run();
        assertThat(event.getMessage().getPayload().getValue(), is("LINA:FORMAT_ERROR"));
    }

    @Test
    public void inlineAutoHeaderTransform() throws Exception {
        Event event = flowRunner("inline-auto-header-flow").run();
        Message message = event.getMessage();

        String body = varString(event, "rawOutput");
        assertThat(body, containsString("\"customer\": \"ADA\""));
        assertThat(body, containsString("\"itemCount\": 2"));
        assertThat(body, containsString("\"total\": 35.5"));
        assertThat(varString(event, "outputMime"), containsString("application/json"));

        LinaMetadata meta = (LinaMetadata) message.getAttributes().getValue();
        assertThat(meta, is(notNullValue()));
        assertThat(meta.getBackend(), is("NATIVE"));
        assertThat(meta.getScriptName(), is("inline.lina"));
        assertThat(meta.isStreamed(), is(false));
        assertThat(meta.getOutputBytes(), greaterThan(0L));
    }

    @Test
    public void perCallCsvOutputOverride() throws Exception {
        Event event = flowRunner("csv-override-flow").run();

        String csv = varString(event, "rawOutput");
        assertThat(csv, containsString("sku,count"));
        assertThat(csv, containsString("A1,2"));
        assertThat(csv, containsString("B2,5"));
        assertThat(varString(event, "outputMime"), containsString("application/csv"));
    }

    @Test
    public void externalScriptWithDefaultModulesVarsAttributesAndMuleProperties() throws Exception {
        Event event = flowRunner("external-script-and-module-flow").run();
        Message message = event.getMessage();

        String json = varString(event, "rawOutput");
        assertThat(json, containsString("\"orderId\": \"ORD-99\""));
        assertThat(json, containsString("\"service\": \"order-api\""));
        assertThat(json, containsString("\"currency\": \"EUR\""));
        assertThat(json, containsString("\"region\": \"DACH\""));
        assertThat(json, containsString("\"requestId\": \"req-123\""));
        assertThat(json, containsString("\"customerName\": \"Grace Hopper\""));
        assertThat(json, containsString("\"discounted\": 90"));
        assertThat(json, containsString("\"totalWithTax\": 120"));

        LinaMetadata meta = (LinaMetadata) message.getAttributes().getValue();
        assertThat(meta.getScriptName(), is("lina/orders.lina"));
        assertThat(meta.getLogMessages().isEmpty(), is(false));
        assertThat(meta.getLogMessages().get(0), containsString("processing order"));
    }

    @Test
    public void deterministicClockSeedAndMergedProperties() throws Exception {
        Event first = flowRunner("deterministic-and-props-flow").run();
        Event second = flowRunner("deterministic-and-props-flow").run();

        String json1 = varString(first, "rawOutput");
        String json2 = varString(second, "rawOutput");

        assertThat(json1, containsString("2026-06-01T12:00:00Z"));
        assertThat(json1, containsString("\"env\": \"test-native\""));
        assertThat(json1, containsString("\"callOverride\": \"canary\""));
        // Deterministic seed + fixed clock produce byte-identical output across runs
        assertThat(json2, equalTo(json1));
    }

    @Test
    public void targetVariableKeepsPayloadIntactAndBridgesDownstream() throws Exception {
        Event event = flowRunner("target-variable-flow").run();

        // Original payload stayed untouched after <lina:transform target="computed">
        assertThat(varString(event, "originalPayload"), containsString("\"name\":\"Lina\""));
        assertThat(varString(event, "dwGreeting"), equalTo("Hello, Lina"));
        assertThat(varString(event, "dwMax"), equalTo("30"));

        // Downstream <lina:transform> read vars.computed.* directly
        String downstream = varString(event, "downstreamOutput");
        assertThat(downstream, containsString("\"fromVar\": \"Hello, Lina\""));
        assertThat(downstream, containsString("\"doubledTotal\": 120"));
    }

    @Test
    public void streamTransformAndChaining() throws Exception {
        Event event = flowRunner("stream-transform-flow").run();

        String json = varString(event, "rawOutput");
        assertThat(json, containsString("\"id\": 2"));
        assertThat(json, containsString("\"doubled\": 100"));
        assertThat(json, containsString("\"id\": 3"));
        assertThat(json, containsString("\"doubled\": 250"));

        LinaMetadata meta = (LinaMetadata) event.getVariables().get("streamMeta").getValue();
        assertThat(meta.isStreamed(), is(true));
        assertThat(meta.getScriptName(), is("lina/stream-filter.lina"));

        // Verify chained downstream lina:transform transparently read Mule's CursorStreamProvider
        String chained = varString(event, "chainedOutput");
        assertThat(chained, containsString("\"chainedCount\": 2"));
        assertThat(chained, containsString("\"totalDoubled\": 350"));
    }

    @Test
    public void streamingWorksWithDeferredOutputAndStreamingAttribute() throws Exception {
        Event deferredEvent = flowRunner("stream-deferred-flow").run();
        assertThat(varString(deferredEvent, "rawOutput"), containsString("\"amount\": 75"));
        LinaMetadata deferredMeta = (LinaMetadata) deferredEvent.getVariables().get("streamMeta").getValue();
        assertThat(deferredMeta.isStreamed(), is(true));

        Event attrEvent = flowRunner("stream-attribute-flow").run();
        assertThat(varString(attrEvent, "rawOutput"), containsString("\"amount\": 80"));
        LinaMetadata attrMeta = (LinaMetadata) attrEvent.getVariables().get("streamMeta").getValue();
        assertThat(attrMeta.isStreamed(), is(true));
    }

    @Test
    public void checkValidationPassesAndFailsWithTypedErrors() throws Exception {
        Event validEvent = flowRunner("check-valid-flow").run();
        LinaValidationResult valid = (LinaValidationResult) validEvent.getMessage().getPayload().getValue();
        assertThat(valid.isValid(), is(true));
        assertThat(valid.getOutputMediaType(), is("application/json"));

        Event invalidSoftEvent = flowRunner("check-invalid-no-fail-flow").run();
        LinaValidationResult invalidSoft = (LinaValidationResult) invalidSoftEvent.getMessage().getPayload().getValue();
        assertThat(invalidSoft.isValid(), is(false));
        assertThat(invalidSoft.getSummary(), containsString("amount"));

        Event compileOnlyEvent = flowRunner("check-compile-only-flow").run();
        LinaValidationResult compiled = (LinaValidationResult) compileOnlyEvent.getMessage().getPayload().getValue();
        assertThat(compiled.isValid(), is(true));
        assertThat(compiled.getDeclaredInputs(), hasItem("payload"));

        try {
            flowRunner("check-invalid-fail-flow").run();
            fail("Expected LINA:TYPE_ERROR when check failOnError=true");
        } catch (MuleException expected) {
            assertThat(expected.getMessage(), containsString("amount"));
        }
    }

    @Test
    public void syntaxAndLimitErrorsMapToTypedMuleErrors() throws Exception {
        try {
            flowRunner("syntax-error-flow").run();
            fail("Expected LINA:SYNTAX error");
        } catch (MuleException expected) {
            assertThat(expected.getMessage(), containsString("LP"));
        }

        try {
            flowRunner("limit-exceeded-flow").run();
            fail("Expected LINA:LIMIT_EXCEEDED error");
        } catch (MuleException expected) {
            assertThat(expected.getMessage(), containsString("LR010"));
        }
    }

    @Test
    public void checkTargetPreservesTheOrderForTheFollowingTransform() throws Exception {
        Event event = flowRunner("validate-then-transform-flow").run();
        LinaValidationResult result = (LinaValidationResult) event.getVariables().get("validation").getValue();
        assertThat(result.isValid(), is(true));
        assertThat(varString(event, "rawOutput"), containsString("\"totalWithTax\": 120"));
    }

    @Test
    public void outputSizeIsEnforcedByTheWorker() throws Exception {
        try {
            flowRunner("output-limit-flow").run();
            fail("Expected the configured output limit to reject the transform");
        } catch (MuleException expected) {
            assertThat(expected.getMessage(), containsString("LR010"));
        }
    }

    @Test
    public void rc2StdlibWorksInMule() throws Exception {
        Event event = flowRunner("stdlib-rc2-flow").run();
        String json = varString(event, "rawOutput");
        assertThat(json, containsString("\"cleanName\": \"Ada Lovelace\""));
        assertThat(json, containsString("\"slug\": \"uber-order-42\""));
        assertThat(json, containsString("\"maskedCard\": \"************4242\""));
        assertThat(json, containsString("\"validEmail\": true"));
        assertThat(json, containsString("\"shipBy\": \"2026-06-08\""));
        assertThat(json, containsString("\"shipCity\": \"Graz\""));
    }

    @Test
    public void explicitEventInputsAreResolvedEvenIfTheScriptDoesNotUseThem() throws Exception {
        for (String flow : List.of("fail-optional-input", "fail-compile-override")) {
            Event event = flowRunner(flow).run();
            assertThat(flow, varString(event, "kind"), is("MULE:EXPRESSION"));
        }
        String json = varString(flowRunner("override-vars").run(), "rawOutput");
        assertThat(json, containsString("\"currency\": \"eur\""));
        assertThat(json, containsString("\"lang\": \"de\""));
    }

    private static String varString(Event event, String name) {
        return String.valueOf(event.getVariables().get(name).getValue());
    }
}
