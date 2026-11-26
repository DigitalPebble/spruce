// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce.modules.ecologits;

import okhttp3.OkHttpClient;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Runs the generator against a mock of the Azure Retail Prices API. Product and meter names
 * are ones it returned for the service "Foundry Models" on 2026-11-25, except where a test
 * says otherwise.
 */
public class AzureFoundryMappingGeneratorTest {

    private static final String MAPPING = """
            label,provider,model_name
            gpt 5,openai,gpt-5
            """;

    private static final String COEFFICIENTS = """
            provider,model_name,energy_kwh,gwp_embodied_kgco2eq,adpe_embodied_kgsbeq
            openai,gpt-5,1.0e-03,5.0e-04,1.0e-09
            openai,gpt-5-mini,1.0e-03,5.0e-04,1.0e-09
            openai,gpt-6-sol,1.0e-03,5.0e-04,1.0e-09
            openai,gpt-5.1-codex-mini,1.0e-03,5.0e-04,1.0e-09
            huggingface_hub,openai/gpt-oss-120b,1.0e-03,5.0e-04,1.0e-09
            huggingface_hub,openai/gpt-5-mini,1.0e-03,5.0e-04,1.0e-09
            mistralai,mistral-large-4,1.0e-03,5.0e-04,1.0e-09
            """;

    @TempDir
    Path directory;

    private MockWebServer server;
    private Path mapping;

    @BeforeEach
    void setUp() throws IOException {
        server = new MockWebServer();
        server.start();
        mapping = Files.writeString(directory.resolve("mapping.csv"), MAPPING);
    }

    @AfterEach
    void tearDown() throws IOException {
        server.shutdown();
    }

    /** Enqueues one page of the API, made of (productName, meterName) pairs. */
    private void enqueuePage(String nextPageLink, String... productsAndMeters) {
        List<String> items = new ArrayList<>();
        for (int i = 0; i < productsAndMeters.length; i += 2) {
            items.add("{\"productName\":\"" + productsAndMeters[i] + "\",\"meterName\":\"" + productsAndMeters[i + 1] + "\"}");
        }
        String next = nextPageLink == null ? "null" : "\"" + nextPageLink + "\"";
        server.enqueue(new MockResponse().setBody("{\"Items\":[" + String.join(",", items) + "],\"NextPageLink\":" + next + "}"));
    }

    private List<String> update() throws IOException {
        Path coefficients = Files.writeString(directory.resolve("coefficients.csv"), COEFFICIENTS);
        return new AzureFoundryMappingGenerator(server.url("/prices").toString(), new OkHttpClient())
                .update(mapping, coefficients);
    }

    @Test
    void testAddsEntries() throws IOException {
        enqueuePage(null,
                "Azure OpenAI GPT5", "GPT 5 Mini outpt Glbl 1M Tokens",
                // the meter name leaves out "GPT"
                "Azure OpenAI GPT6", "6-sol LongCo Opt Std Gl 1M Tokens",
                // EcoLogits lists gpt-oss-120b under huggingface_hub
                "Azure OpenAI OSS Models", "gpt-oss-120B Outp DZone Tokens");

        assertEquals(List.of("6-sol,openai,gpt-6-sol", "gpt 5 mini,openai,gpt-5-mini",
                "gpt-oss-120b,huggingface_hub,openai/gpt-oss-120b"), update());
        assertEquals(MAPPING + "6-sol,openai,gpt-6-sol\ngpt 5 mini,openai,gpt-5-mini\n"
                + "gpt-oss-120b,huggingface_hub,openai/gpt-oss-120b\n", Files.readString(mapping));
    }

    @Test
    void testReadsAllPages() throws IOException {
        enqueuePage(server.url("/page2").toString(), "Azure OpenAI GPT5", "GPT 5 outpt Glbl 1M Tokens");
        enqueuePage(null, "Azure OpenAI GPT5", "GPT 5 Mini outpt Glbl 1M Tokens");

        assertEquals(List.of("gpt 5 mini,openai,gpt-5-mini"), update());
    }

    // a second page without NextPageLink, or whose Items is not an array
    @ParameterizedTest
    @ValueSource(strings = {"{\"Items\":[]}", "{\"Items\":{},\"NextPageLink\":null}"})
    void testFailsOnUnexpectedPage(String secondPage) throws IOException {
        enqueuePage(server.url("/page2").toString(), "Azure OpenAI GPT5", "GPT 5 Mini outpt Glbl 1M Tokens");
        server.enqueue(new MockResponse().setBody(secondPage));

        assertThrows(IOException.class, this::update);
        assertEquals(MAPPING, Files.readString(mapping));
    }

    @Test
    void testAddsNothingWithoutMatch() throws IOException {
        enqueuePage(null,
                // already has an entry
                "Azure OpenAI GPT5", "GPT 5 outpt Glbl 1M Tokens",
                // input tokens are not estimated
                "Azure OpenAI GPT5", "GPT 5 Mini Inpt Glbl 1M Tokens",
                // not the name of a model: codex mini predates gpt-5.1-codex-mini
                "Azure OpenAI Reasoning", "codex mini out glbl Tokens",
                // no EcoLogits provider is set for the product, though mistral-large-4 has coefficients
                "Azure Mistral Models", "Large 4 Outp Glbl Tokens");

        assertEquals(List.of(), update());
        assertEquals(MAPPING, Files.readString(mapping));
    }

    @Test
    void testSkipsLabelSharedByTwoProducts() throws IOException {
        // The module looks an entry up by label alone. Pairing this GPT 5 Mini meter with the OSS
        // product, and the huggingface_hub coefficient for openai/gpt-5-mini, are made up so that
        // both providers resolve the label.
        enqueuePage(null,
                "Azure OpenAI GPT5", "GPT 5 Mini outpt Glbl 1M Tokens",
                "Azure OpenAI OSS Models", "GPT 5 Mini outpt Glbl 1M Tokens");

        assertEquals(List.of(), update());
    }

    @Test
    void testAppendsAfterMissingNewline() throws IOException {
        Files.writeString(mapping, "label,provider,model_name\ngpt 5,openai,gpt-5");
        enqueuePage(null, "Azure OpenAI GPT5", "GPT 5 Mini outpt Glbl 1M Tokens");

        update();

        assertEquals(List.of("label,provider,model_name", "gpt 5,openai,gpt-5", "gpt 5 mini,openai,gpt-5-mini"),
                Files.readAllLines(mapping));
    }
}
