---
title: "SPRUCE vs Cloud Carbon Footprint: the open source alternative"
description: "SPRUCE is the open source replacement for Cloud Carbon Footprint (CCF). Compare methodology, data freshness, coverage, water and embodied emissions, and see how to migrate."
---

# SPRUCE vs Cloud Carbon Footprint (CCF)

[Cloud Carbon Footprint](https://www.cloudcarbonfootprint.org/) (CCF) was the first widely used open source tool for estimating the carbon emissions of cloud usage from billing data. Many teams still run it. If you are looking for an open source replacement, **SPRUCE is the ideal alternative**: it keeps the parts of CCF that worked (an open methodology applied to billing data), and fixes the parts that have aged or are simply missing.

![A weathered gravestone in a cemetery engraved "Cloud Carbon Footprint 2021-2024"](images/CCFtombstone.png){ width="500" style="display: block; margin: 0 auto;" }

## Why CCF needs replacing

- **Project unmaintained.** The repository is not archived, but nothing substantial has been committed since 2024. A tool that estimates emissions needs regular updates, because instance types, regions and grid data change every year.
- **Carbon intensity data is dated.** CCF's default emission factors are annual averages published before 2023. SPRUCE uses the current [Ember](methodology.md) dataset and can also use [NESO](modules.md#neso) and [WattTime](modules.md#watttime) data, which also have better geographical and time resolutions.
- **Newer services are missing.** CCF predates generative AI services and many current instance families. SPRUCE estimates [LLM inference](modules.md#llm-inference-ecologits) with EcoLogits and covers current compute, storage and networking.
- **No water.** CCF reports carbon only. SPRUCE also estimates water consumption for cooling and electricity production, and the share consumed in water-stressed areas.
- **Limited embodied emissions.** CCF estimates embodied emissions for compute only. SPRUCE adds embodied emissions for compute (via Boavizta) and storage (from drive lifecycle assessments).
- **Heavy to run.** CCF is a Node.js application that needs credentials for each cloud account, a hosted service and a database. SPRUCE runs as a batch job on the billing exports you already produce, on a laptop with Docker or on EMR.

## Side by side

| Feature                 | SPRUCE                                                                          | Cloud Carbon Footprint                                    |
|-------------------------|---------------------------------------------------------------------------------|-----------------------------------------------------------|
| **Licence**             | Apache 2.0                                                                      | Apache 2.0                                                |
| **Clouds**              | AWS, Azure                                                                      | AWS, Azure, Google Cloud                                  |
| **Input**               | AWS CUR v2, Azure cost details, [FOCUS](https://focus.finops.org/) exports (AWS, Azure) | Billing exports and cloud provider APIs           |
| **Granularity**         | Every usage line item, down to the resource                                     | Account, service and region                               |
| **Architecture**        | Apache Spark batch job, Parquet and CSV in and out                              | Node.js application with web dashboard                    |
| **Data privacy**        | Billing data stays in your environment (for example on EMR); no cloud credentials needed | Needs credentials to query each cloud provider    |
| **Operational energy**  | Yes                                                                             | Yes                                                       |
| **Embodied emissions**  | Compute (Boavizta) and storage (drive LCAs)                                     | Compute only                                              |
| **Water**               | Cooling, electricity production and water-stressed areas                        | Not reported                                              |
| **Carbon intensity**    | Ember, with NESO and WattTime options                                           | Annual averages from before 2023 by default               |
| **LLM inference**       | Bedrock and Azure OpenAI via EcoLogits                                          | Not covered                                               |
| **Customisation**       | Configurable modules: reorder, replace or add your own                          | Fixed calculation with configuration options              |
| **Output**              | Enriched Parquet ready for DuckDB, Athena, Grafana etc...                       | Built-in dashboard and recommendations                    |
| **Maintenance**         | Regular releases                                                                | Unmaintained                                              |

## What SPRUCE keeps from CCF

SPRUCE builds on the same idea: estimate energy from usage, apply a data centre overhead and a grid carbon intensity, and publish every coefficient. The [Storage](modules.md#storage) module is based directly on CCF's methodology, so your existing numbers for storage stay comparable. Everything is open and auditable, so you can trace any figure back to its inputs.

## What you gain by moving

- **FinOps and GreenOps in one dataset.** Cost and impact sit on the same line item, so you can rank workloads by both.
- **Resource-level detail.** Find which teams, environments and resources drive the footprint, instead of stopping at the service total.
- **More impact dimensions.** Carbon, energy and water, operational and embodied, in separate columns.
- **Control over the method.** Swap the carbon intensity source, change a coefficient or add a module without forking the project.
- **Scale.** Spark handles years of billing history in one run. You can run it within your cloud environment, on demand and serverless with services such as [EMR](howto/emr.md).

## Migrating from CCF

1. Export your AWS CUR v2 or Azure cost details, or a FOCUS export. See [Generate usage reports](howto/generate_cur.md).
2. Run SPRUCE on the export with the [Docker quick start](tutorial/with-docker.md) or on [EMR](howto/emr.md).
3. Query the enriched output and compare it with your CCF totals. Expect differences, mainly from newer carbon intensity data, embodied emissions and services CCF did not cover. The [methodology](methodology.md) page lists every assumption.

## Other tools

Other open source projects are sometimes mentioned in the same breath as CCF, but they solve different problems. [Boavizta CloudScanner](https://github.com/Boavizta/cloud-scanner) scans live EC2 inventory, [Kepler](https://sustainable-computing.io/) exports real time container power metrics, and [Scaphandre](https://github.com/hubblo-org/scaphandre) measures host and process power. None of them replaces CCF for estimating emissions from billing data.

---

Found an error, or a CCF capability we have missed? Please open an [issue](https://github.com/DigitalPebble/spruce/issues).
