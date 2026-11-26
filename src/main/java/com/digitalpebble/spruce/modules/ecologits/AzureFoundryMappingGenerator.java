// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce.modules.ecologits;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Standalone build-time tool that adds to {@code src/main/resources/ecologits/mapping.csv}
 * the labels of the Azure AI Foundry token meters listed by the Azure Retail Prices API.
 * <p>
 * A label is what {@link AzureFoundryTokenEcoLogits#parseMeterName(String)} takes from the
 * name of an output meter. {@link #SOURCES} gives, for the product of the meter, the
 * EcoLogits provider to search and the prefixes to try in front of the label, whose spaces
 * are replaced by hyphens: {@code gpt 5 mini} is {@code gpt-5-mini} and {@code 6-sol} is
 * {@code gpt-6-sol} under {@code openai}. A label gets an entry when it has none and the
 * model has coefficients. Existing entries are left as they are.
 * <p>
 * A label gets no entry when one of its products has no source, or when its products have
 * different sources: the module looks an entry up by label alone.
 * <p>
 * Usage: {@code mvn compile exec:java -Dexec.mainClass=com.digitalpebble.spruce.modules.ecologits.AzureFoundryMappingGenerator -Dexec.classpathScope=test}
 */
public class AzureFoundryMappingGenerator {

    private static final String PRICES_URL = "https://prices.azure.com/api/retail/prices"
            + "?api-version=2023-01-01-preview&$filter=serviceName%20eq%20%27Foundry%20Models%27";

    /** The EcoLogits provider of the models of the products whose name starts with {@code product}. */
    record Source(String product, String provider, List<String> prefixes) {
    }

    /** A product name gets the first source whose {@code product} it starts with. */
    static final List<Source> SOURCES = List.of(
            new Source("Azure OpenAI OSS Models", "huggingface_hub", List.of("openai/")),
            new Source("Azure OpenAI", "openai", List.of("", "gpt-")));

    private final String pricesUrl;
    private final OkHttpClient client;
    private final ObjectMapper mapper = new ObjectMapper();

    public AzureFoundryMappingGenerator(String pricesUrl, OkHttpClient client) {
        this.pricesUrl = pricesUrl;
        this.client = client;
    }

    public static void main(String[] args) throws IOException {
        List<String> added = new AzureFoundryMappingGenerator(PRICES_URL, new OkHttpClient()).update(
                Paths.get("src/main/resources/ecologits/mapping.csv"),
                Paths.get("src/main/resources/ecologits/coefficients.csv"));
        added.forEach(entry -> System.out.println("ADDED: " + entry));
    }

    /**
     * Reads every page of the API, then appends the missing entries to the mapping file.
     *
     * @return the entries added
     */
    public List<String> update(Path mappingPath, Path coefficientsPath) throws IOException {
        // label -> the sources of the products of its output meters, null for a product without one
        Map<String, Set<Source>> labels = new TreeMap<>();
        String url = pricesUrl;
        while (url != null) {
            JsonNode page = getJson(url);
            if (!page.path("Items").isArray() || !page.has("NextPageLink")) {
                throw new IOException("Missing Items or NextPageLink in " + url);
            }
            for (JsonNode item : page.path("Items")) {
                String[] parsed = AzureFoundryTokenEcoLogits.parseMeterName(item.path("meterName").asText(null));
                if (parsed != null && "output".equals(parsed[1])) {
                    labels.computeIfAbsent(parsed[0], k -> new HashSet<>())
                            .add(sourceOf(item.path("productName").asText("")));
                }
            }
            String next = page.path("NextPageLink").asText("");
            url = next.isBlank() ? null : next;
        }

        // "provider,lower-cased model name" -> model name
        Map<String, String> models = new HashMap<>();
        for (String line : Files.readAllLines(coefficientsPath)) {
            String[] parts = line.split(",", -1);
            if (!line.startsWith("#") && parts.length >= 2) {
                models.put(parts[0] + "," + parts[1].toLowerCase(Locale.ROOT), parts[1]);
            }
        }

        String mapping = Files.readString(mappingPath);
        Set<String> mapped = new HashSet<>();
        for (String line : mapping.lines().toList()) {
            if (!line.startsWith("#")) mapped.add(line.split(",", -1)[0].trim().toLowerCase(Locale.ROOT));
        }

        List<String> added = new ArrayList<>();
        for (Map.Entry<String, Set<Source>> entry : labels.entrySet()) {
            String label = entry.getKey();
            Set<Source> sources = entry.getValue();
            if (mapped.contains(label) || sources.size() != 1 || sources.contains(null)) continue;
            Source source = sources.iterator().next();
            for (String prefix : source.prefixes()) {
                String model = models.get(source.provider() + "," + prefix + label.replace(' ', '-'));
                if (model != null) {
                    added.add(label + "," + source.provider() + "," + model);
                    break;
                }
            }
        }
        if (!added.isEmpty()) {
            String newline = mapping.isEmpty() || mapping.endsWith("\n") ? "" : "\n";
            Files.writeString(mappingPath, newline + String.join("\n", added) + "\n", StandardOpenOption.APPEND);
        }
        return added;
    }

    private static Source sourceOf(String product) {
        return SOURCES.stream().filter(s -> product.startsWith(s.product())).findFirst().orElse(null);
    }

    private JsonNode getJson(String url) throws IOException {
        Request req = new Request.Builder().url(url).get().build();
        try (Response resp = client.newCall(req).execute()) {
            if (!resp.isSuccessful()) {
                throw new IOException("HTTP " + resp.code() + " from " + url);
            }
            return mapper.readTree(resp.body().byteStream());
        }
    }
}
