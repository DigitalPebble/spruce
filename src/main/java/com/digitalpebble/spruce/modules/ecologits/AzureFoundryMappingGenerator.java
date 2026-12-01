// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce.modules.ecologits;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;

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
 * name of an output meter. {@code SOURCES} gives, for the product of the meter, the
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

    /**
     * Where to look up the EcoLogits model of a label, for the Azure products whose name starts
     * with {@code product}.
     *
     * @param product the start of the Azure product name
     * @param provider the EcoLogits provider of the models
     * @param prefixes what to put in front of a label to get the EcoLogits model name, tried in order
     */
    private record Source(String product, String provider, List<String> prefixes) {
    }

    /**
     * A product name gets the first source whose {@code product} it starts with.
     * <p>
     * Some labels carry no vendor name, such as {@code 5.2} and {@code 6-sol}. Once such a label
     * has an entry, a meter of another product that later parses to the same label gets the
     * estimate of that entry, and nothing reports it.
     */
    private static final List<Source> SOURCES = List.of(
            new Source("Azure OpenAI OSS Models", "huggingface_hub", List.of("openai/")),
            new Source("Azure OpenAI", "openai", List.of("", "gpt-")));

    private final String pricesUrl;
    private final OkHttpClient client;
    private final ObjectMapper mapper = new ObjectMapper();

    /**
     * Creates a generator that reads the meters from the Retail Prices API.
     *
     * @param pricesUrl the URL of the first page of the API query. Each {@code NextPageLink} must have
     *     the same scheme, host and port.
     * @param client the client that fetches the pages
     */
    public AzureFoundryMappingGenerator(String pricesUrl, OkHttpClient client) {
        this.pricesUrl = pricesUrl;
        this.client = client;
    }

    /**
     * Appends the missing entries to {@code src/main/resources/ecologits/mapping.csv}, using
     * {@code coefficients.csv} beside it, and prints each entry added. Run from the repository root.
     *
     * @param args not used
     * @throws IOException when {@link #update(Path, Path)} throws it
     */
    public static void main(String[] args) throws IOException {
        List<String> added = new AzureFoundryMappingGenerator(PRICES_URL, new OkHttpClient()).update(
                Paths.get("src/main/resources/ecologits/mapping.csv"),
                Paths.get("src/main/resources/ecologits/coefficients.csv"));
        added.forEach(entry -> System.out.println("ADDED: " + entry));
    }

    /**
     * Reads every page of the API, then appends the missing entries to the mapping file.
     *
     * @param mappingPath the mapping file to read and append to
     * @param coefficientsPath the coefficients file to read
     * @return the entries added, sorted by label
     * @throws IOException when a page cannot be fetched, is not a 2xx response or is not valid JSON,
     *     when a page has no {@code Items} array or no {@code NextPageLink}, when a {@code NextPageLink}
     *     has a different scheme, host or port from the first page, or when a file cannot be read or
     *     written. Every page and file is read before the mapping file is written, so a failed read
     *     leaves it unchanged.
     */
    public List<String> update(Path mappingPath, Path coefficientsPath) throws IOException {
        Map<String, Set<Source>> labels = readLabels();
        Map<String, String> models = readModels(coefficientsPath);
        String mapping = Files.readString(mappingPath);
        List<String> added = selectEntries(labels, models, readMappedLabels(mapping));
        if (!added.isEmpty()) {
            String newline = mapping.isEmpty() || mapping.endsWith("\n") ? "" : "\n";
            Files.writeString(mappingPath, newline + String.join("\n", added) + "\n", StandardOpenOption.APPEND);
        }
        return added;
    }

    /** Returns each output-meter label with the sources of its products. A product without a source adds null. */
    private Map<String, Set<Source>> readLabels() throws IOException {
        Map<String, Set<Source>> labels = new TreeMap<>();
        String origin = origin(pricesUrl);
        String url = pricesUrl;
        while (url != null) {
            JsonNode page = EcoLogitsCoefficientsGenerator.getJson(client, mapper, url);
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
            if (!next.isBlank() && !origin(next).equals(origin)) {
                throw new IOException("NextPageLink " + next + " is not on " + origin);
            }
            url = next.isBlank() ? null : next;
        }
        return labels;
    }

    /** Returns "scheme://host:port" of a URL, with the default port filled in. */
    private static String origin(String url) {
        HttpUrl parsed = HttpUrl.get(url);
        return parsed.scheme() + "://" + parsed.host() + ":" + parsed.port();
    }

    /** Returns the model names of the coefficients file, keyed by "provider,lower-cased model name". */
    private static Map<String, String> readModels(Path coefficientsPath) throws IOException {
        Map<String, String> models = new HashMap<>();
        for (String line : Files.readAllLines(coefficientsPath)) {
            String[] parts = line.split(",", -1);
            if (!line.startsWith("#") && parts.length >= 2) {
                models.put(parts[0] + "," + parts[1].toLowerCase(Locale.ROOT), parts[1]);
            }
        }
        return models;
    }

    /** Returns the lower-cased labels of the mapping file. */
    private static Set<String> readMappedLabels(String mapping) {
        Set<String> mapped = new HashSet<>();
        for (String line : mapping.lines().toList()) {
            if (!line.startsWith("#")) mapped.add(line.split(",", -1)[0].trim().toLowerCase(Locale.ROOT));
        }
        return mapped;
    }

    /** Returns an entry for each unmapped label with a single source and a model with coefficients. */
    private static List<String> selectEntries(Map<String, Set<Source>> labels, Map<String, String> models,
                                              Set<String> mapped) {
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
        return added;
    }

    private static Source sourceOf(String product) {
        return SOURCES.stream().filter(s -> product.startsWith(s.product())).findFirst().orElse(null);
    }
}
