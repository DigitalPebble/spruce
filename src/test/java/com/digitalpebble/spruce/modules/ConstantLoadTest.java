// SPDX-License-Identifier: Apache-2.0

package com.digitalpebble.spruce.modules;

import com.digitalpebble.spruce.Column;
import com.digitalpebble.spruce.Config;
import com.digitalpebble.spruce.SpruceColumn;
import com.digitalpebble.spruce.Utils;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ConstantLoadTest {

    @TempDir
    Path tempDir;

    private final ConstantLoad load = new ConstantLoad();
    private final StructType schema = Utils.getSchema(load);

    @Test
    void enrich() {
        Object[] values = new Object[] {null};
        Row row = new GenericRowWithSchema(values, schema);
        Map<Column, Object> enriched = new HashMap<>();
        load.enrich(row, enriched);
        assertEquals(50d, enriched.get(SpruceColumn.CPU_LOAD));
    }

    /** JSON configs routinely carry whole numbers as integers rather than doubles. */
    @ParameterizedTest
    @ValueSource(strings = {"60", "60.0"})
    void loadValueFromJson(String value) throws IOException {
        Path json = Files.writeString(tempDir.resolve("config.json"), """
                {"modules": [{"className": "%s", "config": {"load_value": %s}}]}
                """.formatted(ConstantLoad.class.getName(), value));
        Config config = Config.fromJsonFile(json);
        config.configureModules();
        Map<Column, Object> enriched = new HashMap<>();
        config.getModules().get(0).enrich(null, enriched);
        assertEquals(60d, enriched.get(SpruceColumn.CPU_LOAD));
    }
}
