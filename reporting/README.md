# SPRUCE Reporting Tools

This directory contains Python scripts for generating reports and interactive dashboards from SPRUCE-enriched billing data. The queries use the [FOCUS](https://focus.finops.org/) (FinOps Open Cost & Usage Specification) columns emitted by all SPRUCE pipelines, so the same tools work on the output of every supported input format (AWS CUR, AWS FOCUS, Azure cost details, Azure FOCUS).

## Prerequisites

Install the required dependencies:

```bash
# For the report generator
pip install -r reporting/requirements-report.txt

# For the interactive dashboard
pip install -r reporting/requirements-dashboard.txt
```

Alternatively, run the tools from the SPRUCE Docker image without installing
anything — see [Running with Docker](#running-with-docker) below.

## Input Data

Both tools expect SPRUCE-enriched Parquet files as input. These files contain:

- The original provider columns (cost, usage, resource metadata)
- FOCUS columns, present natively in FOCUS exports and added by the
  `FOCUSColumns` bridge modules for native exports
- SPRUCE-added sustainability metrics:
  - `operational_energy_kwh` - Energy consumption
  - `operational_emissions_co2eq_g` - Operational carbon emissions
  - `embodied_emissions_co2eq_g` - Embodied carbon emissions  
  - `water_cooling_l` - Water used for cooling
  - `water_electricity_production_l` - Water used for electricity production
  - `water_consumption_stress_area_l` - Water consumption in stress areas
  - `carbon_intensity` - Carbon intensity of the region
  - `power_usage_effectiveness` - PUE of the datacenter
  - `region` - Normalized region identifier

## Report Generator

Generate a static report with summary statistics and recommendations:

```bash
python3 reporting/report.py --input path/to/enriched/ --output report.md
```

### Options

- `-i / --input`: Path to enriched Parquet file, directory, glob pattern, or S3 URI (required)
- `-o / --output`: Output file; format inferred from the suffix (`.md`, `.html`, `.pdf`); defaults to Markdown on stdout
- `-t / --top-tags`: Maximum number of resource tags offered for interactive breakdown (default 10; 0 disables)
- `--heatmap [TIMEZONE]`: Adds a day of week by hour of day heatmap of operational energy, in the given IANA timezone (e.g. `Europe/Paris`; `UTC` when no timezone is given). Off by default

### Output

The generated report includes:
- Emissions by GHG Protocol scope (Scope 2: operational, Scope 3: embodied; Scope 1 is not estimated)
- Summary by billing period (energy, emissions, water) with everyday equivalences
- Top emitters by service
- Top instance types (derived from `SkuMeter`, where populated)
- Coverage (% of billed costs covered by emissions data, top uncovered services). LLM input tokens, marked `coverage = 'indirect'`, count as covered because the estimates on the output tokens include them
- Coverage gaps (values such as instance types or AI models that SPRUCE could not process, read from `coverage_gap`, with their line items and cost)
- Regional analysis
- Usage by day and hour (with `--heatmap`)
- Interactive tag breakdowns
- Recommendations generated from the data

On AWS CUR input, third-party AWS Marketplace line items (`bill_billing_entity =
'AWS Marketplace'`) are dropped before any query runs, by both the report and
the dashboard (see `filter.py`). The report says so in its header and the
dashboard in a note under the overview cards. Those subscriptions are billed
through AWS but run on the seller's own infrastructure, so nothing in the
billing data describes their energy use; counting them only depresses the
coverage percentage. Inputs without the column are unaffected, so marketplace
rows in a FOCUS export are still included.

With `--heatmap`, the report averages the operational energy of each
weekday and hour slot over the period, in the timezone of the people using
the resources, and compares office hours (Monday to Friday, 08:00 to 18:00)
with weekday nights and weekends. Test environments switched off outside
office hours show up as pale nights and weekends. Only line items spanning
exactly one hour (`ChargePeriodStart` to `ChargePeriodEnd`) can be placed on
the grid, so the section needs a report exported with hourly granularity.
Longer line items, such as monthly charges, are left out and the report gives
their share of the energy (see `heatmap.py`).

Both tools state the version of SPRUCE which enriched the data, read from the
`spruce_version` column, e.g. "Enriched with SPRUCE v1.4" (see
`provenance.py`). If the input mixes outputs from several versions, all of
them are listed with a warning that figures may not be comparable across
billing periods. Outputs written before the column existed show no version.

## Interactive Dashboard

Launch a Streamlit-based interactive dashboard:

```bash
streamlit run reporting/dashboard.py -- --input path/to/enriched/
```

### Features

- **Overview**: Summary metrics (with operational and embodied emissions labelled as GHG Protocol scopes 2 and 3) and coverage statistics
- **Trend**: Time series visualization of cost, emissions, energy, and water usage
- **Top Emitters**: Breakdown of highest-emitting services per region
- **Regions**: Regional analysis with emissions distribution
- **Tags**: Resource tag-based breakdowns (when the `Tags` column is available)

### Navigation

Use the sidebar to:
- Select input path (local directory or S3 URI)
- Filter by billing period
- Filter by region
- Select resource tag for breakdown (if available)
- Adjust number of top emitters to display

### S3 Support

The dashboard supports reading directly from S3:

```bash
streamlit run reporting/dashboard.py -- --input s3://bucket/path/to/enriched/
```

Requires `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in your
environment. Use `s3://`, not the
`s3a://` scheme used by Spark. See
[Read and write SPRUCE data on Amazon S3](../docs/src/howto/s3.md) for how
to export the credentials and pass them to the Docker image.

## Querying with Athena

To let a BI tool query the enriched output on S3 directly, rather than reading
Parquet locally, register it as an Athena table:

```bash
python3 reporting/athena/generate_ddl.py -i output/ -l s3://my-bucket/enriched/
```

The column list is read from the output, since an AWS CUR carries around 150
columns and the set differs per pipeline. See
[athena/README.md](athena/README.md) for the workgroup setup, partition
projection and what it costs to query.

[grafana/](grafana/README.md) then puts a dashboard on top of that table, as a
Docker Compose file with the data source and the dashboard provisioned from
JSON:

```bash
cd reporting/grafana && docker compose up
```

## Running with Docker

The `ghcr.io/digitalpebble/spruce` image ships these scripts and their
dependencies alongside the SPRUCE jar, so the reporting tools always match the
version of SPRUCE that produced the enriched output. The first argument selects
the tool (`report` or `dashboard`); anything else is passed to `spark-submit`
for enrichment.

```bash
# Static report
docker run --rm -v $(pwd):/workspace -w /workspace \
  ghcr.io/digitalpebble/spruce report -i output -o report.html

# Interactive dashboard on http://localhost:8501
docker run --rm -p 8501:8501 -v $(pwd):/workspace -w /workspace \
  ghcr.io/digitalpebble/spruce dashboard -i output
```

To read from S3, pass the AWS variables to the container, e.g.

```bash
docker run --rm -p 8501:8501 \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
  ghcr.io/digitalpebble/spruce dashboard -i s3://bucket/path/to/enriched/
```

With images for SPRUCE 1.5 and earlier, also pass `-e HOME=/tmp`, otherwise
reading from S3 fails with `Can't find the home directory at '/nonexistent'`.

When enriching and reporting at different times, pin the same image tag for
both steps rather than relying on `latest`.

## Data Requirements

### Columns Used

The queries rely on standard FOCUS columns and SPRUCE-generated columns only
(no provider-specific `x_` columns):

```
BILLING_PERIOD
region
ServiceName
ChargeCategory
BilledCost
ListCost
SkuMeter
ChargePeriodStart
ChargePeriodEnd
operational_energy_kwh
operational_emissions_co2eq_g
embodied_emissions_co2eq_g
water_cooling_l
water_electricity_production_l
water_consumption_stress_area_l
carbon_intensity
power_usage_effectiveness
coverage_gap
coverage
```

Any of these columns missing from the input is added as a typed NULL, so the
same queries run on the output of every pipeline — the corresponding report
sections simply come out empty. When the input is not hive-partitioned by
`BILLING_PERIOD`, the YYYY-MM billing periods are inferred from the FOCUS
`ChargePeriodStart` column.

### Optional Columns

- `Tags`: resource tags for tag-based breakdowns. AWS outputs carry it as a
  `MAP<VARCHAR,VARCHAR>`, Azure ones as a JSON string; both are supported.

If `Tags` is not present, the Tags tab will not be displayed in the dashboard.

## Output Format

Both tools produce visualizations using Plotly and display data in tabular format. The dashboard provides interactive filtering and exploration capabilities.

## Troubleshooting

### Missing Columns

If you encounter errors about missing columns:
1. Verify your input data was processed through SPRUCE
2. Check that all required columns are present
3. Use the latest version of SPRUCE for complete column coverage

### Performance

For large datasets:
- The dashboard caches query results for 5 minutes
- Filter data by period/region to improve responsiveness
- Use the report generator for static analysis of large time ranges

### S3 Access

For S3 access issues:
- Ensure AWS credentials are properly configured
- Verify the S3 bucket and path are accessible
- Check network connectivity to AWS S3 endpoints

## License

These reporting tools are part of SPRUCE and are licensed under the Apache License 2.0.
