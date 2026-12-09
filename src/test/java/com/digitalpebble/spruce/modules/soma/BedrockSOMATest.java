// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce.modules.soma;

import com.digitalpebble.spruce.Column;
import com.digitalpebble.spruce.ReportFormat;
import com.digitalpebble.spruce.Utils;
import com.digitalpebble.spruce.modules.soma.BedrockSOMA.TokenType;
import com.digitalpebble.spruce.modules.soma.BedrockSOMA.Usage;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static com.digitalpebble.spruce.SpruceColumn.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Runs the module against a mock of the SOMA API. Each test uses its own models so that it stays
 * isolated from the cache shared across instances.
 */
class BedrockSOMATest {

    private MockWebServer server;
    private BedrockSOMA module;

    @BeforeEach
    void setUp() throws IOException {
        server = new MockWebServer();
        server.start(0);
        module = module(null, Map.of("token", "config-token"));
    }

    @AfterEach
    void tearDown() throws IOException {
        server.shutdown();
    }

    private BedrockSOMA module(String environmentToken, Map<String, Object> params) {
        BedrockSOMA soma = new BedrockSOMA() {
            @Override
            String getenv(String name) {
                return environmentToken;
            }
        };
        soma.init(params);
        soma.url = "http://localhost:" + server.getPort();
        return soma;
    }

    /** Server energy of 100, 10 and 1000 Wh, embodied of 0.02, 0.01 and 0.03 kg per million tokens. */
    private static MockResponse factors(boolean classAssumed) {
        return new MockResponse().setBody("""
                {"data": {"class_assumed": %s, "factor_version": "soma-ai-ef-test", "energy": {"by_token_type": {
                  "input": {"gpu_wh": 1, "server_wh": 100, "facility_wh": 2, "kg_co2e": {"embodied": 0.02, "training": 5}},
                  "cached_input": {"gpu_wh": 1, "server_wh": 10, "facility_wh": 2, "kg_co2e": {"embodied": 0.01, "training": 5}},
                  "output": {"gpu_wh": 1, "server_wh": 1000, "facility_wh": 2, "kg_co2e": {"embodied": 0.03, "training": 5}}
                }}}}""".formatted(classAssumed));
    }

    private Map<Column, Object> enrich(String productCode, Double amount, String unit, String usageType) {
        StructType schema = Utils.getSchema(module);
        Object[] values = new Object[schema.length()];
        // in the order of columnsNeeded
        values[0] = productCode;
        values[1] = amount;
        values[2] = unit;
        values[3] = usageType;
        Row row = new GenericRowWithSchema(values, schema);
        Map<Column, Object> enriched = new HashMap<>();
        module.enrich(row, enriched);
        return enriched;
    }

    @ParameterizedTest
    @CsvSource({
            // 2 million tokens
            "input-tokens,                 0.2,  40",
            "cache-read-input-token-count, 0.02, 20",
            "cache-write-input-token-count, 0.2, 40",
            "output-tokens,                2.0,  60"})
    void appliesTheFactorsOfTheTokenType(String suffix, double energyKwh, double embodiedG) {
        server.enqueue(factors(false));

        Map<Column, Object> enriched = enrich("AmazonBedrock", 2000d, "1K tokens", "USE1-Types-" + suffix);

        assertEquals(energyKwh, ENERGY_USED.getDouble(enriched), 1e-9);
        assertEquals(embodiedG, EMBODIED_EMISSIONS.getDouble(enriched), 1e-9);
        assertEquals("soma-ai-ef-test", SAEF_VERSION.getString(enriched));
        assertFalse(enriched.containsKey(COVERAGE_GAP));
    }

    @Test
    void fetchesTheFactorsOfAModelOnce() throws InterruptedException {
        server.enqueue(factors(false));

        enrich("AmazonBedrock", 1d, "1K tokens", "USE1-vendor.once:0-mantle-input-tokens-standard");
        enrich("AmazonBedrock", 1d, "1K tokens", "EUW2-vendor.once:0-mantle-output-tokens-flex");
        // another partition
        module = module(null, Map.of("token", "config-token"));
        enrich("AmazonBedrock", 1d, "1K tokens", "USE1-vendor.once:0-mantle-cache-read-tokens-standard");

        assertEquals(1, server.getRequestCount());
        RecordedRequest request = server.takeRequest();
        assertEquals("/api/v1/ai-factors", request.getRequestUrl().encodedPath());
        assertEquals("vendor.once:0", request.getRequestUrl().queryParameter("model"));
        assertEquals("Bearer config-token", request.getHeader("Authorization"));
    }

    @Test
    void flagsTheModelsThatSomaDoesNotRecognise() {
        server.enqueue(factors(true));

        for (int i = 0; i < 2; i++) {
            Map<Column, Object> enriched = enrich("AmazonBedrock", 1d, "1K tokens", "USE1-Unrecognised-output-tokens");
            assertEquals(Map.of(COVERAGE_GAP, "model=Unrecognised"), enriched);
        }
        assertEquals(1, server.getRequestCount());
    }

    @Test
    void flagsTheModelsWithoutFactorsPerTextToken() {
        // an embedding model, then a type of model that SOMA does not support
        server.enqueue(new MockResponse().setBody("{\"data\": {\"model_type\": \"embedding_text\", \"units\": []}}"));
        server.enqueue(new MockResponse().setResponseCode(422).setBody("{\"error\": \"unsupported_modality\"}"));

        assertEquals(Map.of(COVERAGE_GAP, "model=Embedding"),
                enrich("AmazonBedrock", 1d, "1K tokens", "USE1-Embedding-input-tokens"));
        assertEquals(Map.of(COVERAGE_GAP, "model=Music"),
                enrich("AmazonBedrock", 1d, "1K tokens", "USE1-Music-input-tokens"));
    }

    @Test
    void retriesWhenTheRateLimitIsExceeded() {
        server.enqueue(new MockResponse().setResponseCode(429).setHeader("Retry-After", "0"));
        server.enqueue(factors(false));

        assertTrue(enrich("AmazonBedrock", 1d, "1K tokens", "USE1-Limited-output-tokens").containsKey(ENERGY_USED));
        assertEquals(2, server.getRequestCount());
    }

    @ParameterizedTest
    @ValueSource(ints = {500, 502, 503})
    void retriesOnAServerError(int code) {
        server.enqueue(new MockResponse().setResponseCode(code).setHeader("Retry-After", "0"));
        server.enqueue(factors(false));

        assertTrue(enrich("AmazonBedrock", 1d, "1K tokens", "USE1-ServerError" + code + "-output-tokens").containsKey(ENERGY_USED));
        assertEquals(2, server.getRequestCount());
    }

    @Test
    void givesUpWhenTheRateLimitStaysExceeded() {
        for (int i = 0; i < 5; i++) {
            server.enqueue(new MockResponse().setResponseCode(429).setHeader("Retry-After", "0"));
        }

        assertThrows(IllegalStateException.class,
                () -> enrich("AmazonBedrock", 1d, "1K tokens", "USE1-AlwaysLimited-output-tokens"));
        assertEquals(5, server.getRequestCount());
    }

    @ParameterizedTest
    @CsvSource({"7, 7", "3600, 60", ", 10", "'Tue, 08 Dec 2026 10:00:00 GMT', 10"})
    void readsHowLongToWait(String retryAfter, long expected) {
        assertEquals(expected, BedrockSOMA.retrySeconds(retryAfter));
    }

    @Test
    void readsFocusReports() {
        module.bindReportFormat(ReportFormat.FOCUS);
        server.enqueue(factors(false));

        Map<Column, Object> enriched = enrich("AmazonBedrock", 2000d, "1000 Tokens", "USE1-Focus-output-tokens");

        assertEquals(2.0, ENERGY_USED.getDouble(enriched), 1e-9);
    }

    @Test
    void theEnvironmentTakesPrecedenceOverTheConfiguration() throws InterruptedException {
        module = module("env-token", Map.of("token", "config-token"));
        server.enqueue(factors(false));

        enrich("AmazonBedrock", 1d, "1K tokens", "USE1-Environment-output-tokens");

        assertEquals("Bearer env-token", server.takeRequest().getHeader("Authorization"));
    }

    @Test
    void failsWithoutAToken() {
        assertThrows(IllegalStateException.class, () -> module(null, Map.of()));
    }

    @Test
    void failsOnAnErrorAndDoesNotCacheIt() {
        server.enqueue(new MockResponse().setResponseCode(401));
        server.enqueue(new MockResponse().setBody("{\"data\": {\"class_assumed\": false}}"));
        server.enqueue(factors(false));

        for (int i = 0; i < 2; i++) {
            assertThrows(IllegalStateException.class,
                    () -> enrich("AmazonBedrock", 1d, "1K tokens", "USE1-Error-output-tokens"));
        }
        assertTrue(enrich("AmazonBedrock", 1d, "1K tokens", "USE1-Error-output-tokens").containsKey(ENERGY_USED));
    }

    @ParameterizedTest
    @CsvSource({
            "AmazonEC2, 1, USE1-Skipped-output-tokens",
            "AmazonBedrock, , USE1-Skipped-output-tokens",
            "AmazonBedrock, 0, USE1-Skipped-output-tokens",
            "AmazonBedrock, 1, "})
    void skipsTheOtherRows(String productCode, Double amount, String usageType) {
        assertTrue(enrich(productCode, amount, "1K tokens", usageType).isEmpty());
        assertEquals(0, server.getRequestCount());
    }

    @Test
    void flagsUnknownUsageTypesAndUnits() {
        assertEquals(Map.of(COVERAGE_GAP, "usage_type=USE1-Guardrail-Units"),
                enrich("AmazonBedrock", 1d, "1K tokens", "USE1-Guardrail-Units"));
        assertEquals(Map.of(COVERAGE_GAP, "pricing_unit=Units"),
                enrich("AmazonBedrock", 1d, "Units", "USE1-Unit-output-tokens"));
        assertEquals(0, server.getRequestCount());
    }

    @ParameterizedTest
    @CsvSource({
            "EUW2-Mistral7B-output-tokens, Mistral7B, OUTPUT",
            "EU-Qwen3-32B-input-tokens-batch, Qwen3-32B, INPUT",
            "USE1-google.gemma-4-31b-mantle-output-tokens-standard, google.gemma-4-31b, OUTPUT",
            "USE1-xai.grok-4.7-mantle-cache-read-tokens-standard, xai.grok-4.7, CACHED_INPUT",
            "USE1-anthropic.claude-haiku-4-5-mantle-cache-write-tokens-1h-standard, anthropic.claude-haiku-4-5, INPUT",
            "USE1-Nova2.0Lite-cache-read-input-token-count-flex-cross-region-global, Nova2.0Lite, CACHED_INPUT",
            "USE1-Nova2.0Omni-text-output-tokens-priority, Nova2.0Omni, OUTPUT",
            "USE1-Claude4Sonnet-input-tokens-long-context-cross-region-global, Claude4Sonnet, INPUT"})
    void parsesUsageTypes(String usageType, String model, TokenType tokenType) {
        assertEquals(new Usage(model, tokenType), BedrockSOMA.parseUsageType(usageType));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "nodash",
            "USE1-Nova2.0Omni-input-audio-token-count",
            // reserved capacity
            "USE1-Claude4.5Sonnet-reserved-1-month-input-tokens-per-minute-cross-region-geo",
            // AWS Marketplace, without the model
            "USE1-MP:USE1_CacheReadInputTokenCount_Global-Units"})
    void doesNotParseOtherUsageTypes(String usageType) {
        assertNull(BedrockSOMA.parseUsageType(usageType));
    }

    @Test
    void leavesTheVersionEmptyWithoutOne() {
        assertNull(BedrockSOMA.version(com.fasterxml.jackson.databind.node.MissingNode.getInstance()));
        assertNull(BedrockSOMA.version(com.fasterxml.jackson.databind.node.TextNode.valueOf(" ")));
    }

    @ParameterizedTest
    @CsvSource({"1K tokens, 1000", "1k tokens, 1000", "1000 Tokens, 1000", "1M tokens, 1000000", "1K TPM Hour, 0", ", 0"})
    void readsTheNumberOfTokensPerUnit(String unit, double expected) {
        assertEquals(expected, BedrockSOMA.tokensPerUnit(unit));
    }
}
