// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce.modules.ecologits;

import com.digitalpebble.spruce.AWSFOCUSColumn;
import com.digitalpebble.spruce.Column;
import com.digitalpebble.spruce.EnrichmentModule;
import com.digitalpebble.spruce.FOCUSColumn;
import com.digitalpebble.spruce.ReportFormat;
import com.digitalpebble.spruce.RowColumn;
import org.apache.spark.sql.Row;

import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.digitalpebble.spruce.CURColumn.*;
import static com.digitalpebble.spruce.SpruceColumn.*;

/**
 * Enrichment module estimating energy consumption and embodied emissions
 * for LLM inference on AWS Bedrock.
 * <p>
 * It extracts the model key and token type from {@code line_item_usage_type}
 * (format: {@code {REGION}-{ModelKey}-{input|output}-tokens[-batch]}), looks
 * up the matching {@link EcoLogits} coefficients (per-1k-output-token), and
 * applies them to the token count derived from {@code usage_amount × pricing_unit}.
 * <p>
 * Coefficients only describe output tokens (the EcoLogits methodology attributes ~all generation
 * cost to them). Input-token rows, cache reads and writes included, get {@code coverage=indirect}
 * when the model has coefficients.
 */
public class BedrockEcoLogits implements EnrichmentModule {

    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(BedrockEcoLogits.class);

    private static final String INPUT_TOKENS = "input";

    /**
     * Model key, optional {@code -mantle} marker, direction or cache read/write, then optional tier
     * qualifiers such as {@code -batch}, {@code -standard} or {@code -1h-standard}. The direction group
     * is {@code null} for cache usage.
     */
    private static final Pattern USAGE_TYPE_SUFFIX = Pattern.compile(
            "^(.+?)(?:-mantle)?-(?:(input|output)-tokens|cache-(?:read|write)-(?:tokens|input-token-count))"
                    + "(?:-[a-z0-9]+)*$",
            Pattern.CASE_INSENSITIVE);

    private EcoLogits impacts;

    protected RowColumn productCode = LINE_ITEM_PRODUCT_CODE;
    protected RowColumn usageType = LINE_ITEM_USAGE_TYPE;
    protected RowColumn usageAmount = USAGE_AMOUNT;
    protected RowColumn pricingUnit = PRICING_UNIT;

    @Override
    public void bindReportFormat(ReportFormat reportFormat) {
        if (reportFormat == ReportFormat.FOCUS) {
            productCode = AWSFOCUSColumn.X_SERVICE_CODE;
            usageType = FOCUSColumn.SKU_METER;
            usageAmount = FOCUSColumn.CONSUMED_QUANTITY;
            pricingUnit = FOCUSColumn.PRICING_UNIT;
        } else {
            productCode = LINE_ITEM_PRODUCT_CODE;
            usageType = LINE_ITEM_USAGE_TYPE;
            usageAmount = USAGE_AMOUNT;
            pricingUnit = PRICING_UNIT;
        }
    }

    @Override
    public void init(Map<String, Object> params) {
        if (impacts == null) {
            impacts = new EcoLogits();
            impacts.load();
        }
    }

    /** Test hook: inject a pre-built EcoLogits instance before {@link #init(Map)}. */
    void setEcoLogits(EcoLogits impacts) {
        this.impacts = impacts;
    }

    @Override
    public Column[] columnsNeeded() {
        return new Column[]{productCode, usageAmount, pricingUnit, usageType};
    }

    @Override
    public Column[] columnsAdded() {
        return new Column[]{ENERGY_USED, EMBODIED_EMISSIONS, COVERAGE_GAP, COVERAGE};
    }

    @Override
    public void enrich(Row row, Map<Column, Object> enrichedValues) {
        String productCode = this.productCode.getString(row);
        if (!"AmazonBedrock".equals(productCode)) {
            return;
        }

        String usageType = this.usageType.getString(row);
        String[] parsed = parseUsageType(usageType);
        if (parsed == null) {
            if (usageType != null) {
                addCoverageGap(enrichedValues, "usage_type", usageType);
            }
            return;
        }

        String modelKey = parsed[0];

        EcoLogits.ModelImpacts modelImpacts = impacts.getImpacts(modelKey);
        if (modelImpacts == null) {
            addCoverageGap(enrichedValues, "model", modelKey);
            return;
        }
        if (INPUT_TOKENS.equals(parsed[1])) {
            enrichedValues.put(COVERAGE, COVERAGE_INDIRECT);
            return;
        }

        if (this.usageAmount.isNullAt(row)) {
            return;
        }
        double usageAmount = this.usageAmount.getDouble(row);
        if (usageAmount <= 0) {
            return;
        }

        double tokenMultiplier = parseTokenMultiplier(pricingUnit.getString(row));
        double totalTokens = usageAmount * tokenMultiplier;

        double per1k = totalTokens / 1_000.0;
        double energyKwh = per1k * modelImpacts.getEnergyKwhPer1kOutputTokens();
        double embodiedEmissions = per1k * modelImpacts.getGwpEmbodiedGPer1kOutputTokens();

        enrichedValues.put(ENERGY_USED, energyKwh);
        enrichedValues.put(EMBODIED_EMISSIONS, embodiedEmissions);

        LOG.debug("Bedrock modelKey={} outputTokens={} energy_kwh={} embodied_g={}",
                modelKey, totalTokens, energyKwh, embodiedEmissions);
    }

    /**
     * Parses {@code line_item_usage_type} with format
     * {@code {REGION_PREFIX}-{ModelKey}[-mantle]-{input|output}-tokens[-batch|-standard]}, or
     * {@code {REGION_PREFIX}-{ModelKey}[-mantle]-cache-{read|write}-{tokens|input-token-count}[-qualifiers]}
     * for cache usage, which counts as input tokens.
     *
     * @return [modelKey, "input"|"output"], or {@code null} if the format is unrecognized
     */
    static String[] parseUsageType(String usageType) {
        if (usageType == null) {
            return null;
        }
        int firstDash = usageType.indexOf('-');
        if (firstDash < 0) {
            return null;
        }
        String withoutRegion = usageType.substring(firstDash + 1);
        Matcher m = USAGE_TYPE_SUFFIX.matcher(withoutRegion);
        if (m.matches()) {
            String tokenType = m.group(2) == null ? INPUT_TOKENS : m.group(2).toLowerCase(Locale.ROOT);
            return new String[]{m.group(1), tokenType};
        }
        return null;
    }

    /**
     * Parses the pricing unit to determine how many individual tokens one
     * usage-amount unit represents: "1K tokens" or "1M tokens" in CUR reports,
     * "1000 Tokens" in FOCUS ones.
     */
    static double parseTokenMultiplier(String pricingUnit) {
        if (pricingUnit == null || pricingUnit.isBlank()) {
            return 1.0;
        }
        String lower = pricingUnit.trim().toLowerCase();
        if (!lower.contains("token")) {
            return 1.0;
        }
        if (lower.startsWith("1m")) {
            return 1_000_000.0;
        }
        if (lower.startsWith("1k") || lower.startsWith("1000 ")) {
            return 1_000.0;
        }
        return 1.0;
    }

}
