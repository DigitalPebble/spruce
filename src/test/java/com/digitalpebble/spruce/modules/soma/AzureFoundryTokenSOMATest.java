// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce.modules.soma;

import com.digitalpebble.spruce.Column;
import com.digitalpebble.spruce.Utils;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static com.digitalpebble.spruce.SpruceColumn.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Runs the module against a mock of the SOMA API. Each test uses its own model so that it stays
 * isolated from the cache shared across instances.
 */
class AzureFoundryTokenSOMATest {

    private MockWebServer server;
    private AzureFoundryTokenSOMA module;

    @BeforeEach
    void setUp() throws IOException {
        server = new MockWebServer();
        server.start(0);
        BedrockSOMA soma = new BedrockSOMA() {
            @Override
            String getenv(String name) {
                return null;
            }
        };
        soma.url = "http://localhost:" + server.getPort();
        module = new AzureFoundryTokenSOMA();
        module.setSoma(soma);
        module.init(Map.of("token", "config-token"));
    }

    @AfterEach
    void tearDown() throws IOException {
        server.shutdown();
    }

    /** Server energy of 100 and 1000 Wh, embodied of 0.02 and 0.03 kg per million tokens, for input and output. */
    private static MockResponse factors(boolean classAssumed) {
        return new MockResponse().setBody("""
                {"data": {"class_assumed": %s, "factor_version": "soma-ai-ef-test", "energy": {"by_token_type": {
                  "input": {"server_wh": 100, "kg_co2e": {"embodied": 0.02}},
                  "cached_input": {"server_wh": 10, "kg_co2e": {"embodied": 0.01}},
                  "output": {"server_wh": 1000, "kg_co2e": {"embodied": 0.03}}
                }}}}""".formatted(classAssumed));
    }

    private Map<Column, Object> enrich(String category, String meter, Double quantity, String unit) {
        StructType schema = Utils.getSchema(module);
        Object[] values = new Object[schema.length()];
        // in the order of columnsNeeded
        values[0] = category;
        values[1] = meter;
        values[2] = quantity;
        values[3] = unit;
        Row row = new GenericRowWithSchema(values, schema);
        Map<Column, Object> enriched = new HashMap<>();
        module.enrich(row, enriched);
        return enriched;
    }

    @Test
    void appliesTheOutputFactors() throws InterruptedException {
        server.enqueue(factors(false));

        // 2 million tokens
        Map<Column, Object> enriched = enrich("Azure OpenAI", "Zeta 5 outpt Glbl 1M Tokens", 2d, "1M");

        assertEquals(2.0, ENERGY_USED.getDouble(enriched), 1e-9);
        assertEquals(60, EMBODIED_EMISSIONS.getDouble(enriched), 1e-9);
        assertEquals("soma-ai-ef-test", SAEF_VERSION.getString(enriched));
        RecordedRequest request = server.takeRequest();
        assertEquals("zeta-5", request.getRequestUrl().queryParameter("model"));
        assertEquals("Bearer config-token", request.getHeader("Authorization"));
    }

    @Test
    void appliesTheInputFactorsAndTheUnit() {
        server.enqueue(factors(false));

        // 2 million tokens
        Map<Column, Object> enriched = enrich("Foundry Models", "Eta 5 mini inp Gl 1K Tokens", 2000d, "1K");

        assertEquals(0.2, ENERGY_USED.getDouble(enriched), 1e-9);
        assertEquals(40, EMBODIED_EMISSIONS.getDouble(enriched), 1e-9);
    }

    @Test
    void flagsTheModelsThatSomaDoesNotRecognise() {
        server.enqueue(factors(true));

        assertEquals(Map.of(COVERAGE_GAP, "model=theta-9"),
                enrich("Azure OpenAI", "Theta 9 outpt Glbl 1M Tokens", 1d, "1M"));
    }

    @Test
    void flagsTheUnitsThatAreNotTokens() {
        assertEquals(Map.of(COVERAGE_GAP, "token_unit=1 Hour"),
                enrich("Azure OpenAI", "Iota 1 outpt Glbl 1M Tokens", 1d, "1 Hour"));
        assertEquals(0, server.getRequestCount());
    }

    @Test
    void ignoresOtherMetersAndCategories() {
        assertTrue(enrich("Virtual Machines", "Zeta 5 outpt Glbl 1M Tokens", 1d, "1M").isEmpty());
        assertTrue(enrich("Azure OpenAI", "Zeta 5 PTU Hour", 1d, "1 Hour").isEmpty());
        assertTrue(enrich("Azure OpenAI", "Zeta 5 outpt Glbl 1M Tokens", 0d, "1M").isEmpty());
        assertEquals(0, server.getRequestCount());
    }
}
