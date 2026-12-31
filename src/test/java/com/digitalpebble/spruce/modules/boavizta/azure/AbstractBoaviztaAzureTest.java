// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce.modules.boavizta.azure;

import com.digitalpebble.spruce.AzureColumn;
import com.digitalpebble.spruce.Column;
import com.digitalpebble.spruce.SpruceColumn;
import com.digitalpebble.spruce.Utils;
import com.digitalpebble.spruce.modules.boavizta.Impacts;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Exercises the shared behaviour that lives in {@link AbstractBoaviztaAzure} and its parent
 * {@code AbstractBoaviztaModule}: the Azure meter extraction paths (Virtual Machines only),
 * the declared input/output columns, the unknown-instance-type cache, and the impacts × usage
 * multiplication. Variant-specific behaviour (static CSV vs live API) is covered in
 * {@link BoaviztAPIstaticTest} and {@link BoaviztAPITest}.
 */
class AbstractBoaviztaAzureTest {

    private TestBoavizta module;
    private StructType schema;

    @BeforeEach
    void setUp() {
        module = new TestBoavizta();
        module.init(new HashMap<>());
        schema = Utils.getSchema(module);
    }

    @Test
    void columnsNeededReflectsAzureMeterColumns() {
        assertArrayEquals(new Column[]{
                AzureColumn.METER_CATEGORY, 
                AzureColumn.METER_NAME, 
                AzureColumn.UNIT_OF_MEASURE, 
                AzureColumn.QUANTITY
        }, module.columnsNeeded());
    }

    @Test
    void columnsAddedReflectsImpactsOutputs() {
        assertArrayEquals(new Column[]{
                SpruceColumn.ENERGY_USED,
                SpruceColumn.EMBODIED_EMISSIONS,
                SpruceColumn.EMBODIED_ADP,
                SpruceColumn.COVERAGE_GAP
        }, module.columnsAdded());
    }

    @Test
    void virtualMachinesMeterCategoryWithSlash() {
        module.impactsByType.put("standard_ds11_v2", new Impacts(1.0, 1.0, 1.0));
        Map<Column, Object> enriched = enrich("Virtual Machines", "D11 v2/DS11 v2", "1 Hour", 1.0);
        assertNotNull(enriched);
    }

    @Test
    void virtualMachinesMeterCategoryNormalization() {
        module.impactsByType.put("standard_d11_v2", new Impacts(1.0, 1.0, 1.0));
        Map<Column, Object> enriched = enrich("Virtual Machines", "Standard D11 v2", "1 Hour", 1.0);
        assertNotNull(enriched);
    }

    @Test
    void unknownInstanceTypeIsCachedAndNotRetried() {
        Map<Column, Object> first = enrich("Virtual Machines", "unknown_vm", "1 Hour", 1.0);
        assertEquals("instance_type=unknown_vm", first.get(SpruceColumn.COVERAGE_GAP));
        assertFalse(first.containsKey(SpruceColumn.ENERGY_USED));
        assertEquals(1, module.lookupCalls.get());

        Map<Column, Object> second = enrich("Virtual Machines", "unknown_vm", "1 Hour", 1.0);
        assertEquals("instance_type=unknown_vm", second.get(SpruceColumn.COVERAGE_GAP));
        assertEquals(1, module.lookupCalls.get(), "Unknown instance types should not be looked up twice");
    }

    @ParameterizedTest
    @MethodSource("nonRelevantRows")
    void nonRelevantRowsAreSkippedBeforeLookup(String meterCategory, String meterName,
                                                String unitOfMeasure) {
        Map<Column, Object> enriched = enrich(meterCategory, meterName, unitOfMeasure, 1.0);
        assertTrue(enriched.isEmpty());
        assertEquals(0, module.lookupCalls.get(),
                "Lookup should not be triggered for rows that do not match Virtual Machines meter category");
    }

    static Stream<Arguments> nonRelevantRows() {
        return Stream.of(
                // missing fields
                Arguments.of(null, "Standard D11 v2", "1 Hour"),
                Arguments.of("Virtual Machines", null, "1 Hour"),
                // wrong meter category
                Arguments.of("Storage", "Standard D11 v2", "1 Hour"),
                Arguments.of("Network", "Standard D11 v2", "1 Hour")
        );
    }

    @ParameterizedTest
    @CsvSource(value = {
            "Standard D11 v2, NULL",
            "Standard D11 v2, 1",
            "Standard D11 v2, 1 Day",
            "D2s v3 Spot, 1 Day",
            // only the Spot meters are known to lack a unit
            "D2s v3 Low Priority, NULL"
    }, nullValues = "NULL")
    void unsupportedUnitIsReportedAsCoverageGap(String meterName, String unit) {
        Map<Column, Object> enriched = enrich("Virtual Machines", meterName, unit, 1.0);
        assertEquals(Map.of(SpruceColumn.COVERAGE_GAP, "vm_unit=" + unit), enriched);
        assertEquals(0, module.lookupCalls.get());
    }

    @ParameterizedTest
    @CsvSource(value = {
            "D2s v3 Spot, NULL, d2s_v3",
            "D2s v3 Spot, 1 Hour, d2s_v3",
            "D2 v3/D2s v3 Spot, NULL, d2s_v3",
            "D2s v3 Low Priority, 1 Hour, d2s_v3",
            "D2 v3/D2s v3 Low Priority, 1 Hour, d2s_v3",
            "D3 v2/DS3 v2 Low Priority - Expired, 1 Hour, ds3_v2"
    }, nullValues = "NULL")
    void spotAndLowPriorityUseTheRegularInstanceType(String meterName, String unit, String instanceType) {
        module.impactsByType.put(instanceType, new Impacts(1.0, 2.0, 3.0));
        Map<Column, Object> enriched = enrich("Virtual Machines", meterName, unit, 24.0);
        assertEquals(Map.of(
                SpruceColumn.ENERGY_USED, 24.0,
                SpruceColumn.EMBODIED_EMISSIONS, 48.0,
                SpruceColumn.EMBODIED_ADP, 72.0), enriched);
    }

    @Test
    void unknownSpotInstanceTypeIsReportedWithoutSuffix() {
        Map<Column, Object> enriched = enrich("Virtual Machines", "B12ms Spot", null, 1.0);
        assertEquals(Map.of(SpruceColumn.COVERAGE_GAP, "instance_type=b12ms"), enriched);
    }

    private Map<Column, Object> enrich(String meterCategory, String meterName,
                                        String unitOfMeasure, double quantity) {
        Object[] values = new Object[]{
                meterCategory, meterName, unitOfMeasure, quantity,
                null, null, null
        };
        Row row = new GenericRowWithSchema(values, schema);
        Map<Column, Object> enriched = new HashMap<>();
        module.enrich(row, enriched);
        return enriched;
    }

    /**
     * Stub subclass that exposes a controllable lookup so we can drive the abstract template
     * (extraction + impacts × usage + unknown caching) without depending on a real backend.
     */
    private static final class TestBoavizta extends AbstractBoaviztaAzure {
        final Map<String, Impacts> impactsByType = new HashMap<>();
        final AtomicInteger lookupCalls = new AtomicInteger();

        @Override
        public void init(Map<String, Object> params) {
        }

        @Override
        protected Impacts lookupImpacts(String instanceType) {
            lookupCalls.incrementAndGet();
            return impactsByType.get(instanceType);
        }
    }
}