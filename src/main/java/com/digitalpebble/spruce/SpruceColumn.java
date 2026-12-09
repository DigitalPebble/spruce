// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce;

import org.apache.spark.sql.types.DataType;

import java.util.Map;

import static org.apache.spark.sql.types.DataTypes.DoubleType;
import static org.apache.spark.sql.types.DataTypes.StringType;

/** Defines columns added by the EnrichmentModules **/
public class SpruceColumn extends Column {

    public static SpruceColumn ENERGY_USED = new SpruceColumn("operational_energy_kwh", DoubleType);
    public static SpruceColumn CARBON_INTENSITY = new SpruceColumn("carbon_intensity", DoubleType);
    public static SpruceColumn OPERATIONAL_EMISSIONS = new SpruceColumn("operational_emissions_co2eq_g", DoubleType);
    public static SpruceColumn EMBODIED_EMISSIONS = new SpruceColumn("embodied_emissions_co2eq_g", DoubleType);
    public static SpruceColumn EMBODIED_ADP = new SpruceColumn("embodied_adp_sbeq_g", DoubleType);
    public static SpruceColumn CPU_LOAD = new SpruceColumn("cpu_load_percentage", DoubleType);
    public static SpruceColumn PUE = new SpruceColumn("power_usage_effectiveness", DoubleType);
    public static SpruceColumn WUE = new SpruceColumn("water_usage_effectiveness", DoubleType);
    public static SpruceColumn WATER_COOLING = new SpruceColumn("water_cooling_l", DoubleType);
    public static SpruceColumn WATER_ENERGY = new SpruceColumn("water_electricity_production_l", DoubleType);
    public static SpruceColumn WATER_STRESS = new SpruceColumn("water_consumption_stress_area_l", DoubleType);
    public static SpruceColumn REGION = new SpruceColumn("region", StringType);
    /** Values (instance types, models, regions...) the modules could not process, separated by '; ' **/
    public static SpruceColumn COVERAGE_GAP = new SpruceColumn("coverage_gap", StringType);
    /** How a row without estimates of its own is accounted for, e.g. {@link #COVERAGE_INDIRECT}; null otherwise **/
    public static SpruceColumn COVERAGE = new SpruceColumn("coverage", StringType);
    /** The impacts of the row are included in those of other rows (e.g. LLM input tokens, via the output tokens) **/
    public static final String COVERAGE_INDIRECT = "indirect";
    /** Version of the SOMA AI Emission Factors used for LLM inference, e.g. "soma-ai-ef-2026.12-dataset-v3.8.0" **/
    public static SpruceColumn SAEF_VERSION = new SpruceColumn("saef_version", StringType);
    /** Version of SPRUCE which generated the output, set by SparkJob rather than by a module **/
    public static SpruceColumn SPRUCE_VERSION = new SpruceColumn("spruce_version", StringType);

    private SpruceColumn(String l, DataType t) {
        super(l, t);
    }

    /**
     * Records in COVERAGE_GAP a value that could not be processed, as {@code kind=value}.
     * Appends to what other modules have already recorded for the row.
     */
    public static void addCoverageGap(Map<Column, Object> enrichedValues, String kind, String value) {
        String gap = kind + "=" + value;
        String existing = (String) enrichedValues.get(COVERAGE_GAP);
        enrichedValues.put(COVERAGE_GAP, existing == null ? gap : existing + "; " + gap);
    }

    /** Returns the String value for this column from the enriched values map, or null if absent. */
    public String getString(Map<Column, Object> enrichedValues) {
        return (String) enrichedValues.get(this);
    }

    /** Returns the Double value for this column from the enriched values map, or null if absent. */
    public Double getDouble(Map<Column, Object> enrichedValues) {
        return (Double) enrichedValues.get(this);
    }

}
