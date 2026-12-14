// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce.modules.soma;

import com.digitalpebble.spruce.AzureColumn;
import com.digitalpebble.spruce.AzureFOCUSColumn;
import com.digitalpebble.spruce.Column;
import com.digitalpebble.spruce.EnrichmentModule;
import com.digitalpebble.spruce.FOCUSColumn;
import com.digitalpebble.spruce.ReportFormat;
import com.digitalpebble.spruce.RowColumn;
import com.digitalpebble.spruce.modules.ecologits.AzureFoundryTokenEcoLogits;
import org.apache.spark.sql.Row;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.digitalpebble.spruce.SpruceColumn.*;

/**
 * Estimates the energy consumption and embodied emissions of LLM inference billed through Azure
 * AI Foundry token meters, with the factors of the SOMA API. See {@link BedrockSOMA} for how the
 * factors are fetched, which API key is used and which columns are written.
 *
 * <p>The model label is taken from the meter name like in
 * {@link AzureFoundryTokenEcoLogits}, and turned into a SOMA model name by replacing spaces with
 * hyphens (e.g. {@code gpt 5 mini} becomes {@code gpt-5-mini}). Models that SOMA does not
 * recognise are recorded in COVERAGE_GAP. Unlike EcoLogits, SOMA has factors for input tokens, so
 * both input and output meters are estimated. Cached input tokens are not told apart from the
 * other input tokens.
 */
public class AzureFoundryTokenSOMA implements EnrichmentModule {

    private static final Set<String> METER_CATEGORIES = Set.of("Azure OpenAI", "Foundry Models");

    // tokens per unit of Quantity in native exports, keyed by UnitOfMeasure
    private static final Map<String, Double> TOKENS_PER_UNIT = Map.of("1M", 1_000_000.0, "1K", 1_000.0);

    private BedrockSOMA soma = new BedrockSOMA();

    private RowColumn meterCategory = AzureColumn.METER_CATEGORY;
    private RowColumn meterName = AzureColumn.METER_NAME;
    private RowColumn quantity = AzureColumn.QUANTITY;
    /** null in FOCUS exports, where ConsumedQuantity is read as a number of tokens. */
    private RowColumn unitOfMeasure = AzureColumn.UNIT_OF_MEASURE;

    @Override
    public void bindReportFormat(ReportFormat reportFormat) {
        boolean focus = reportFormat == ReportFormat.FOCUS;
        meterCategory = focus ? AzureFOCUSColumn.X_SKU_METER_CATEGORY : AzureColumn.METER_CATEGORY;
        meterName = focus ? AzureFOCUSColumn.X_SKU_METER_NAME : AzureColumn.METER_NAME;
        quantity = focus ? FOCUSColumn.CONSUMED_QUANTITY : AzureColumn.QUANTITY;
        unitOfMeasure = focus ? null : AzureColumn.UNIT_OF_MEASURE;
    }

    @Override
    public void init(Map<String, Object> params) {
        soma.init(params);
    }

    /** Test hook: replace the SOMA client, before {@link #init(Map)}. */
    void setSoma(BedrockSOMA soma) {
        this.soma = soma;
    }

    @Override
    public Column[] columnsNeeded() {
        if (unitOfMeasure == null) {
            return new Column[]{meterCategory, meterName, quantity};
        }
        return new Column[]{meterCategory, meterName, quantity, unitOfMeasure};
    }

    @Override
    public Column[] columnsAdded() {
        return new Column[]{ENERGY_USED, EMBODIED_EMISSIONS, COVERAGE_GAP, SAEF_VERSION};
    }

    @Override
    public void enrich(Row row, Map<Column, Object> enrichedValues) {
        String category = meterCategory.getString(row);
        if (category == null || !METER_CATEGORIES.contains(category)) {
            return;
        }
        String[] parsed = AzureFoundryTokenEcoLogits.parseMeterName(meterName.getString(row));
        if (parsed == null || quantity.isNullAt(row)) {
            return;
        }
        double amount = quantity.getDouble(row);
        if (amount <= 0) {
            return;
        }

        double tokensPerUnit = 1.0;
        if (unitOfMeasure != null) {
            String unit = unitOfMeasure.getString(row);
            Double perUnit = unit == null ? null : TOKENS_PER_UNIT.get(unit.trim());
            if (perUnit == null) {
                addCoverageGap(enrichedValues, "token_unit", unit);
                return;
            }
            tokensPerUnit = perUnit;
        }

        String model = parsed[0].replace(' ', '-');
        Optional<BedrockSOMA.ModelFactors> modelFactors = soma.factorsFor(model);
        if (modelFactors.isEmpty()) {
            addCoverageGap(enrichedValues, "model", model);
            return;
        }

        BedrockSOMA.TokenType type = "input".equals(parsed[1])
                ? BedrockSOMA.TokenType.INPUT : BedrockSOMA.TokenType.OUTPUT;
        BedrockSOMA.Factors factors = modelFactors.get().get(type);
        double millionTokens = amount * tokensPerUnit / 1_000_000;
        // Wh to kWh and kg to g
        enrichedValues.put(ENERGY_USED, millionTokens * factors.serverWh() / 1000);
        enrichedValues.put(EMBODIED_EMISSIONS, millionTokens * factors.embodiedKg() * 1000);
        String version = modelFactors.get().version();
        if (version != null) {
            enrichedValues.put(SAEF_VERSION, version);
        }
    }
}
