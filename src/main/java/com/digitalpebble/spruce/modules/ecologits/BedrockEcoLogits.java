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
 * Coefficients only describe output tokens; input-token rows are ignored
 * (the EcoLogits methodology attributes ~all generation cost to output tokens).
 */
public class BedrockEcoLogits implements EnrichmentModule {

    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(BedrockEcoLogits.class);

    /**
     * Model key, optional {@code -mantle} marker, direction, then optional tier
     * qualifiers such as {@code -batch} or {@code -standard}.
     */
    private static final Pattern USAGE_TYPE_SUFFIX = Pattern.compile(
            "^(.+?)(?:-mantle)?-(input|output)-tokens(?:-[a-z]+)*$", Pattern.CASE_INSENSITIVE);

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
        if ("input".equals(parsed[1])) {
            enrichedValues.put(COVERAGE, COVERAGE_INDIRECT);
            return;
        }

        String modelKey = parsed[0];

        EcoLogits.ModelImpacts modelImpacts = impacts.getImpacts(modelKey);
        if (modelImpacts == null) {
            addCoverageGap(enrichedValues, "model", modelKey);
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
     * {@code {REGION_PREFIX}-{ModelKey}[-mantle]-{input|output}-tokens[-batch|-standard]}.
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
            return new String[]{m.group(1), m.group(2).toLowerCase(Locale.ROOT)};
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
