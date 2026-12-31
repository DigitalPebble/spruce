---
title: "Write a new enrichment module"
description: "Extend SPRUCE with your own EnrichmentModule to cover a new cloud service or a different estimation model."
---

# Write a new enrichment module

An `EnrichmentModule` is the unit of extension in SPRUCE. Each module reads columns from
the CUR input row and/or from values set by earlier modules, then writes its results into a
shared map. The pipeline materialises one output row per CUR row at the end, avoiding
per-module row copies.

## Implement the interface

Create a class that implements `com.digitalpebble.spruce.EnrichmentModule`:

```java
package com.example.spruce.modules;

import com.digitalpebble.spruce.Column;
import com.digitalpebble.spruce.EnrichmentModule;
import com.digitalpebble.spruce.Utils;
import org.apache.spark.sql.Row;

import java.util.Map;

import static com.digitalpebble.spruce.CURColumn.LINE_ITEM_PRODUCT_CODE;
import static com.digitalpebble.spruce.CURColumn.USAGE_AMOUNT;
import static com.digitalpebble.spruce.SpruceColumn.ENERGY_USED;

public class MyServiceEnergy implements EnrichmentModule {

    private double coefficient = 0.005; // kWh per usage unit

    @Override
    public void init(Map<String, Object> params) {
        coefficient = Utils.doubleParam(params, "coefficient", coefficient);
    }

    @Override
    public Column[] columnsNeeded() {
        return new Column[]{LINE_ITEM_PRODUCT_CODE, USAGE_AMOUNT};
    }

    @Override
    public Column[] columnsAdded() {
        return new Column[]{ENERGY_USED};
    }

    @Override
    public void enrich(Row row, Map<Column, Object> enrichedValues) {
        String productCode = LINE_ITEM_PRODUCT_CODE.getString(row);
        if (!"MyServiceCode".equals(productCode)) return;

        double amount = USAGE_AMOUNT.getDouble(row);
        enrichedValues.put(ENERGY_USED, amount * coefficient);
    }
}
```

### `columnsNeeded()` and `columnsAdded()`

These declare the module's dependencies and outputs. SPRUCE uses them to validate the schema
at startup — it will fail fast if a required column is missing from the CUR report.

`columnsNeeded()` should list every column you read, whether from the original CUR row
(`CURColumn`) or from the shared enrichment map (`SpruceColumn`).

### `init()`

Called once per partition before any rows are processed. Use it to load configuration
values passed via the JSON config, or to read resource files. The `params` map is
an empty map (never `null`) when no `config` block is present in the JSON.

Read numbers with `Utils.doubleParam()`, which returns the default when the value is missing.
Do not cast them to `Double`: the JSON parser reads `1` as an `Integer`, so the cast would fail.

If your module's behaviour depends on the active cloud provider (for instance, if it
performs region-keyed lookups against a CSV that holds entries for several CSPs),
override the provider-aware overload instead:

```java
@Override
public void init(Map<String, Object> params, Provider provider) {
    this.provider = provider;
    init(params);
}
```

The default implementation delegates to the single-arg `init(Map)`, so modules that
don't care about the provider don't need to do anything.

### `bindReportFormat()`

If your module reads input columns whose names depend on the format of the report
(e.g. legacy Azure `MeterCategory` vs FOCUS `x_SkuMeterCategory`), override
`bindReportFormat(ReportFormat)` and swap the column bindings there — see
`ccf.azure.Storage` for an example. The default implementation does nothing.

This is a separate hook rather than part of `init()` because of when it runs:
the `Config` invokes it as soon as the report format is known, at configuration load
time, so that `columnsNeeded()` returns the right columns when SPRUCE validates the
schema — which happens on the driver *before* `init()` is ever called. Keep it free
of side effects: no resource loading, no network calls.

### `enrich()`

Called once per usage row (tax, discount and fee rows are filtered out by the pipeline).
Two sources of data are available:

**Reading CUR input columns** — use the typed getters on `CURColumn`:

```java
String productCode = LINE_ITEM_PRODUCT_CODE.getString(row);
double amount      = USAGE_AMOUNT.getDouble(row);
boolean missing    = USAGE_AMOUNT.isNullAt(row);

// Optional field — returns null instead of throwing if absent from schema:
String region = PRODUCT_REGION_CODE.getString(row, /* optional= */ true);
```

**Reading values set by earlier modules** — use the typed getters on `SpruceColumn`:

```java
Double energyUsed = ENERGY_USED.getDouble(enrichedValues);
String region     = REGION.getString(enrichedValues);
```

Both getters return `null` when the value is absent, so always null-check before using them.

**Writing results** — put values into the shared map:

```java
enrichedValues.put(ENERGY_USED, computedValue);
```

If a module only runs for certain rows, simply return early without putting anything into
the map. Columns not written remain `null` in the output row.

<div class="warning">
Do not call <code>row.fieldIndex()</code> directly. Use <code>CURColumn</code> and
<code>SpruceColumn</code> getters, which cache the field index per schema and avoid
repeated lookups across rows in the same partition.
</div>

## Register the module

Modules are registered in a JSON config file. Copy the per-provider default (e.g. `default-config-aws.json` or `default-config-azure.json`) from the JAR
(or from the repository) as a starting point, then add your module:

```json
{
  "modules": [
    { "className": "com.digitalpebble.spruce.modules.aws.RegionExtraction" },
    { "className": "com.example.spruce.modules.MyServiceEnergy",
      "config": { "coefficient": 0.007 } },
    { "className": "com.digitalpebble.spruce.modules.PUE" },
    { "className": "com.digitalpebble.spruce.modules.ember.AverageCarbonIntensity" },
    { "className": "com.digitalpebble.spruce.modules.OperationalEmissions" }
  ]
}
```

See instructions on [Configure the modules](../howto/config_modules.md).

Pass the config file to the Spark job with `-c`:

```shell
spark-submit --class com.digitalpebble.spruce.SparkJob ./target/spruce-*.jar \
  -i ./curs -o ./output -c ./my-config.json
```

<div class="warning">
Module order matters. A module can only read values from the enrichment map that were
written by modules listed earlier in the chain. For example, <code>PUE</code> must run
after any module that populates <code>operational_energy_kwh</code>, and
<code>OperationalEmissions</code> must run last.
</div>

## Include your module in the build

If your module lives outside the SPRUCE source tree, build it as a JAR and add it to the
Spark job's classpath:

```shell
spark-submit --class com.digitalpebble.spruce.SparkJob \
  --jars ./my-module.jar \
  ./target/spruce-*.jar \
  -i ./curs -o ./output -c ./my-config.json
```

If you are adding the module directly to the SPRUCE source tree, place it under
`src/main/java/com/digitalpebble/spruce/modules/` and run `mvn package` to include it
in the fat JAR.

See [Contribute to SPRUCE](contributing.md) if you would like to share the module with
the community.
