// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce.modules.soma;

import com.digitalpebble.spruce.AWSFOCUSColumn;
import com.digitalpebble.spruce.Column;
import com.digitalpebble.spruce.EnrichmentModule;
import com.digitalpebble.spruce.FOCUSColumn;
import com.digitalpebble.spruce.ReportFormat;
import com.digitalpebble.spruce.RowColumn;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.apache.spark.sql.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.digitalpebble.spruce.CURColumn.*;
import static com.digitalpebble.spruce.SpruceColumn.*;

/**
 * Estimates the energy consumption and embodied emissions of LLM inference on AWS Bedrock with
 * the factors of the SOMA API, which differ for input, cached input and output tokens. The
 * factors are fetched while the job runs, once per model and JVM, with the API key of the user.
 * It is read from the environment variable SOMA_TOKEN, or else from the token parameter of the
 * module.
 *
 * <p>The energy is the one used by the server, without the overhead of the data centre, which
 * is applied by the PWUE and OperationalEmissions modules.
 *
 * <p>SOMA answers with the factors of its largest class of models when it does not recognise a
 * model. These are not used: the model is recorded in COVERAGE_GAP instead. So are the models
 * that SOMA has no factors per text token for, such as the embedding ones.
 *
 * <p>Only the server energy and the embodied emissions of the hardware come from SOMA AI Emission
 * Factors (SAEF). The carbon and water figures of SAEF are not used: SPRUCE computes them with
 * its own PUE, carbon intensity and water factors. The SAEF version is written to
 * SAEF_VERSION.
 *
 * @see <a href="https://app.somaai.earth/docs/ai-factors">SOMA AI factors API</a>
 */
public class BedrockSOMA implements EnrichmentModule {

    static final String TOKEN_VARIABLE = "SOMA_TOKEN";

    private static final String DEFAULT_URL = "https://app.somaai.earth";
    private static final String LICENSING_URL = "https://somaai.earth/licensing";

    private static final Logger LOG = LoggerFactory.getLogger(BedrockSOMA.class);

    /**
     * Region prefix, model, optional {@code -mantle} marker, type of tokens, then optional
     * qualifiers such as {@code -batch} or {@code -cross-region-global}. Reserved capacity
     * ({@code -tokens-per-minute}) is not a number of tokens used.
     */
    private static final Pattern USAGE_TYPE = Pattern.compile(
            "[^-]+-(?<model>.+?)(?:-mantle)?(?:-text)?"
                    + "-(?<type>input|output|cache-read|cache-write)(?:-input)?"
                    + "-(?:tokens|token-count)(?!-per-minute)(?:-[a-z0-9-]+)?",
            Pattern.CASE_INSENSITIVE);

    /** "1K tokens" or "1M tokens" in CUR reports, "1000 Tokens" in FOCUS ones. */
    private static final Pattern TOKEN_UNIT = Pattern.compile("(1K|1000|1M|1000000) tokens", Pattern.CASE_INSENSITIVE);

    // the API allows 120 requests per minute and key, and may be briefly unavailable
    private static final int MAX_ATTEMPTS = 5;
    private static final long DEFAULT_RETRY_SECONDS = 10;
    private static final long MAX_RETRY_SECONDS = 60;

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final OkHttpClient CLIENT = new OkHttpClient();

    // shared by all instances of this module in the JVM, so partitions reuse what was already fetched
    // keyed by model, empty if SOMA has no factors for it
    private static final Map<String, Optional<ModelFactors>> FACTORS = new ConcurrentHashMap<>();

    String url = DEFAULT_URL;
    private String token;

    private RowColumn productCode = LINE_ITEM_PRODUCT_CODE;
    private RowColumn usageType = LINE_ITEM_USAGE_TYPE;
    private RowColumn usageAmount = USAGE_AMOUNT;
    private RowColumn pricingUnit = PRICING_UNIT;

    enum TokenType {INPUT, CACHED_INPUT, OUTPUT}

    /** The model and type of tokens a line item is for. */
    record Usage(String model, TokenType tokenType) {
    }

    /** Server energy in Wh and embodied emissions in kgCO2e, per million tokens. */
    record Factors(double serverWh, double embodiedKg) {
    }

    /** The factors of a model for each type of tokens, and the version of SAEF they come from, if known. */
    record ModelFactors(Factors input, Factors cachedInput, Factors output, String version) {
        Factors get(TokenType type) {
            return switch (type) {
                case INPUT -> input;
                case CACHED_INPUT -> cachedInput;
                case OUTPUT -> output;
            };
        }
    }

    @Override
    public void bindReportFormat(ReportFormat reportFormat) {
        boolean focus = reportFormat == ReportFormat.FOCUS;
        productCode = focus ? AWSFOCUSColumn.X_SERVICE_CODE : LINE_ITEM_PRODUCT_CODE;
        usageType = focus ? FOCUSColumn.SKU_METER : LINE_ITEM_USAGE_TYPE;
        usageAmount = focus ? FOCUSColumn.CONSUMED_QUANTITY : USAGE_AMOUNT;
        pricingUnit = focus ? FOCUSColumn.PRICING_UNIT : PRICING_UNIT;
    }

    @Override
    public void init(Map<String, Object> params) {
        // the environment variable takes precedence over the configuration of the module
        token = Optional.ofNullable(getenv(TOKEN_VARIABLE)).orElse((String) params.get("token"));
        if (token == null || token.isBlank()) {
            throw new IllegalStateException("Set " + TOKEN_VARIABLE
                    + ", or token in the configuration of the module, to a SOMA API key (see "
                    + LICENSING_URL + ")");
        }
    }

    String getenv(String name) {
        return System.getenv(name);
    }

    @Override
    public Column[] columnsNeeded() {
        return new Column[]{productCode, usageAmount, pricingUnit, usageType};
    }

    @Override
    public Column[] columnsAdded() {
        return new Column[]{ENERGY_USED, EMBODIED_EMISSIONS, COVERAGE_GAP, SAEF_VERSION};
    }

    @Override
    public void enrich(Row row, Map<Column, Object> enrichedValues) {
        if (!"AmazonBedrock".equals(productCode.getString(row))) {
            return;
        }

        String type = usageType.getString(row);
        if (type == null || usageAmount.isNullAt(row)) {
            return;
        }
        double amount = usageAmount.getDouble(row);
        if (amount <= 0) {
            return;
        }

        Usage usage = parseUsageType(type);
        if (usage == null) {
            addCoverageGap(enrichedValues, "usage_type", type);
            return;
        }

        String unit = pricingUnit.getString(row);
        double tokensPerUnit = tokensPerUnit(unit);
        if (tokensPerUnit == 0) {
            addCoverageGap(enrichedValues, "pricing_unit", unit);
            return;
        }

        Optional<ModelFactors> modelFactors = factorsFor(usage.model());
        if (modelFactors.isEmpty()) {
            addCoverageGap(enrichedValues, "model", usage.model());
            return;
        }

        Factors factors = modelFactors.get().get(usage.tokenType());
        double millionTokens = amount * tokensPerUnit / 1_000_000;
        // Wh to kWh and kg to g
        enrichedValues.put(ENERGY_USED, millionTokens * factors.serverWh() / 1000);
        enrichedValues.put(EMBODIED_EMISSIONS, millionTokens * factors.embodiedKg() * 1000);
        String version = modelFactors.get().version();
        if (version != null) {
            enrichedValues.put(SAEF_VERSION, version);
        }
    }

    /** Returns the model and type of tokens of a usage type, or null if it is not for tokens. */
    static Usage parseUsageType(String usageType) {
        Matcher matcher = USAGE_TYPE.matcher(usageType);
        if (!matcher.matches()) {
            return null;
        }
        TokenType tokenType = switch (matcher.group("type").toLowerCase(Locale.ROOT)) {
            case "output" -> TokenType.OUTPUT;
            case "cache-read" -> TokenType.CACHED_INPUT;
            // the model processes the tokens it writes to the cache like any other input
            default -> TokenType.INPUT;
        };
        return new Usage(matcher.group("model"), tokenType);
    }

    /** Returns the number of tokens in a pricing unit, or 0 if the unit is not known. */
    static double tokensPerUnit(String pricingUnit) {
        if (pricingUnit == null) {
            return 0;
        }
        Matcher matcher = TOKEN_UNIT.matcher(pricingUnit.trim());
        if (!matcher.matches()) {
            return 0;
        }
        return switch (matcher.group(1).toUpperCase(Locale.ROOT)) {
            case "1K", "1000" -> 1_000;
            default -> 1_000_000;
        };
    }

    /** Returns the factors of the given model, cached for the JVM, or empty if SOMA has none for it. */
    Optional<ModelFactors> factorsFor(String model) {
        return FACTORS.computeIfAbsent(model, this::fetchFactors);
    }

    private Optional<ModelFactors> fetchFactors(String model) {
        JsonNode data = fetch(model);
        // null for the models that SOMA does not support, units instead of the factors per million
        // tokens for the ones that are not text models
        if (data == null || data.has("units")) {
            return Optional.empty();
        }
        JsonNode classAssumed = data.path("class_assumed");
        if (!classAssumed.isBoolean()) {
            throw new IllegalStateException("No class_assumed in the response of the SOMA API for model " + model);
        }
        if (classAssumed.booleanValue()) {
            return Optional.empty();
        }
        JsonNode byTokenType = data.path("energy").path("by_token_type");
        ModelFactors modelFactors = new ModelFactors(
                factors(byTokenType, "input", model),
                factors(byTokenType, "cached_input", model),
                factors(byTokenType, "output", model),
                version(data.path("factor_version")));
        LOG.info("SAEF factors for model {}: version {}", model,
                modelFactors.version() == null ? "unknown" : modelFactors.version());
        return Optional.of(modelFactors);
    }

    /** Returns the factor version given by the API, or null if there is none. */
    static String version(JsonNode factorVersion) {
        String version = factorVersion.isTextual() ? factorVersion.asText().strip() : "";
        return version.isEmpty() ? null : version;
    }

    /** Returns what the API has for the given model, or null if it does not support this type of model. */
    private JsonNode fetch(String model) {
        HttpUrl endpoint = HttpUrl.get(url + "/api/v1/ai-factors").newBuilder()
                .addQueryParameter("model", model)
                .build();
        Request request = new Request.Builder().url(endpoint).header("Authorization", "Bearer " + token).build();
        for (int attempt = 1; ; attempt++) {
            long retrySeconds;
            try (Response response = CLIENT.newCall(request).execute()) {
                if (response.isSuccessful()) {
                    return MAPPER.readTree(response.body().string()).path("data");
                }
                if (response.code() == 422) {
                    return null;
                }
                boolean retryable = response.code() == 429 || response.code() >= 500;
                if (!retryable || attempt == MAX_ATTEMPTS) {
                    throw new IllegalStateException("SOMA API returned HTTP " + response.code() + " for model " + model);
                }
                retrySeconds = retrySeconds(response.header("Retry-After"));
            } catch (IOException e) {
                throw new UncheckedIOException("Could not get the factors of model " + model + " from the SOMA API", e);
            }
            try {
                Thread.sleep(retrySeconds * 1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for the SOMA API", e);
            }
        }
    }

    static long retrySeconds(String retryAfter) {
        try {
            return Math.clamp(Long.parseLong(retryAfter), 0, MAX_RETRY_SECONDS);
        } catch (NumberFormatException e) {
            // missing, or a date
            return DEFAULT_RETRY_SECONDS;
        }
    }

    private static Factors factors(JsonNode byTokenType, String tokenType, String model) {
        JsonNode serverWh = byTokenType.path(tokenType).path("server_wh");
        JsonNode embodiedKg = byTokenType.path(tokenType).path("kg_co2e").path("embodied");
        if (!serverWh.isNumber() || !embodiedKg.isNumber()) {
            throw new IllegalStateException("No " + tokenType + " factors in the response of the SOMA API for model " + model);
        }
        return new Factors(serverWh.doubleValue(), embodiedKg.doubleValue());
    }
}
