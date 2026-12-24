// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.apache.spark.sql.types.DataTypes.DoubleType;
import static org.apache.spark.sql.types.DataTypes.StringType;
import static org.junit.jupiter.api.Assertions.*;

public class SplitJobTest {

    private static final String ENERGY = "operational_energy_kwh";
    private static final String EMBODIED = "embodied_emissions_co2eq_g";
    private static final String SPLIT_ENERGY = "split_" + ENERGY;
    private static final String SPLIT_EMBODIED = "split_" + EMBODIED;

    private static final String HOUR_1 = "2026-01-01T00:00:00Z/2026-01-01T01:00:00Z";
    private static final String HOUR_2 = "2026-01-01T01:00:00Z/2026-01-01T02:00:00Z";

    private static final StructType SCHEMA = new StructType()
            .add("identity_time_interval", StringType)
            .add("split_line_item_parent_resource_id", StringType)
            .add("line_item_resource_id", StringType)
            .add(SplitJob.SPLIT_USAGE_RATIO, DoubleType)
            .add(ENERGY, DoubleType)
            .add(EMBODIED, DoubleType);

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder()
                .appName("SplitJobTest")
                .master("local[1]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "1")
                .getOrCreate();
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    private static Row parent(String hour, String id, Double energy, Double embodied) {
        return RowFactory.create(hour, null, id, null, energy, embodied);
    }

    private static Row split(String hour, String parentId, String id, Double usageRatio) {
        return RowFactory.create(hour, parentId, id, usageRatio, null, null);
    }

    /** Runs the job and returns the output rows keyed by "resource id@hour". */
    private static Map<String, Row> run(Row... rows) {
        Map<String, Row> results = new HashMap<>();
        for (Row row : SplitJob.enrichSplits(spark.createDataFrame(Arrays.asList(rows), SCHEMA),
                new String[]{ENERGY, EMBODIED}).collectAsList()) {
            results.put(row.getAs("line_item_resource_id") + "@" + row.getAs("identity_time_interval"), row);
        }
        assertEquals(rows.length, results.size(), "every input row must be in the output");
        return results;
    }

    private static void assertSplits(Row row, Double energy, Double embodied) {
        assertImpact(energy, row.getAs(SPLIT_ENERGY));
        assertImpact(embodied, row.getAs(SPLIT_EMBODIED));
    }

    private static void assertImpact(Double expected, Double actual) {
        if (expected == null) {
            assertNull(actual);
        } else {
            assertNotNull(actual);
            assertEquals(expected, actual, 1e-9);
        }
    }

    @Test
    void apportionsImpactsByUsageRatio() {
        // the ratios do not add up to 1: they are relative to their sum
        Map<String, Row> results = run(
                parent(HOUR_1, "i-1", 10d, 100d),
                split(HOUR_1, "i-1", "pod-a", 0.6),
                split(HOUR_1, "i-1", "pod-b", 0.2),
                split(HOUR_1, "i-1", "pod-idle", 0d));

        assertSplits(results.get("pod-a@" + HOUR_1), 7.5, 75d);
        assertSplits(results.get("pod-b@" + HOUR_1), 2.5, 25d);
        assertSplits(results.get("pod-idle@" + HOUR_1), 0d, 0d);
    }

    @Test
    void parentsKeepTheirImpactsAndGetNoSplit() {
        Row row = run(parent(HOUR_1, "i-1", 10d, 100d), split(HOUR_1, "i-1", "pod-a", 1d)).get("i-1@" + HOUR_1);

        assertEquals(10d, row.<Double>getAs(ENERGY));
        assertEquals(100d, row.<Double>getAs(EMBODIED));
        assertSplits(row, null, null);
    }

    @Test
    void groupsByResourceAndHour() {
        Map<String, Row> results = run(
                parent(HOUR_1, "i-1", 10d, 100d),
                split(HOUR_1, "i-1", "pod-a", 0.5),
                parent(HOUR_2, "i-1", 20d, 200d),
                split(HOUR_2, "i-1", "pod-a", 0.5),
                parent(HOUR_1, "i-2", 30d, 300d),
                split(HOUR_1, "i-2", "pod-b", 0.5));

        assertSplits(results.get("pod-a@" + HOUR_1), 10d, 100d);
        assertSplits(results.get("pod-a@" + HOUR_2), 20d, 200d);
        assertSplits(results.get("pod-b@" + HOUR_1), 30d, 300d);
    }

    @Test
    void splitsAreNullWhenParentHasNoImpacts() {
        Map<String, Row> results = run(
                parent(HOUR_1, "i-1", null, null),
                split(HOUR_1, "i-1", "pod-a", 0.5));

        assertSplits(results.get("pod-a@" + HOUR_1), null, null);
    }

    @Test
    void onlyTheMissingImpactIsNull() {
        Map<String, Row> results = run(
                parent(HOUR_1, "i-1", 10d, null),
                split(HOUR_1, "i-1", "pod-a", 0.5));

        assertSplits(results.get("pod-a@" + HOUR_1), 10d, null);
    }

    @Test
    void impactOfZeroIsNotMissing() {
        Map<String, Row> results = run(
                parent(HOUR_1, "i-1", 0d, 0d),
                split(HOUR_1, "i-1", "pod-a", 0.5));

        assertSplits(results.get("pod-a@" + HOUR_1), 0d, 0d);
    }

    @Test
    void splitsAreNullWhenAllUsageRatiosAreZero() {
        Map<String, Row> results = run(
                parent(HOUR_1, "i-1", 10d, 100d),
                split(HOUR_1, "i-1", "pod-a", 0d),
                split(HOUR_1, "i-1", "pod-b", 0d));

        assertSplits(results.get("pod-a@" + HOUR_1), null, null);
        assertSplits(results.get("pod-b@" + HOUR_1), null, null);
    }

    @Test
    void splitWithoutUsageRatioIsNullAndDoesNotAffectTheOthers() {
        Map<String, Row> results = run(
                parent(HOUR_1, "i-1", 10d, 100d),
                split(HOUR_1, "i-1", "pod-a", 0.5),
                split(HOUR_1, "i-1", "pod-b", null));

        assertSplits(results.get("pod-a@" + HOUR_1), 10d, 100d);
        assertSplits(results.get("pod-b@" + HOUR_1), null, null);
    }
}
