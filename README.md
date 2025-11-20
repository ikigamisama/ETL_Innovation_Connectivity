# Innovation & Connectivity ETL

**Medallion Architecture Pipeline using Apache Airflow + OWID Data**

[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=flat&logo=apache-airflow&logoColor=white)](https://airflow.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.11%2B-blue)](https://python.org)
[![License: CC BY 4.0](https://img.shields.io/badge/License-CC%20BY%204.0-lightgrey.svg)](https://creativecommons.org/licenses/by/4.0/)

A **production-grade**, fully automated ETL pipeline that ingests, cleans, and transforms 8 key innovation & digital connectivity metrics from **Our World in Data (OWID)** using the **Medallion Architecture** (Bronze → Silver → Gold).

Perfect portfolio project to showcase end-to-end data engineering excellence.

---

## Dataset Overview – 8 Core Global Metrics

| #   | Indicator                                 | OWID Chart URL                                                                          | World Bank Code     | Countries | Years     |
| --- | ----------------------------------------- | --------------------------------------------------------------------------------------- | ------------------- | --------- | --------- |
| 1   | **R&D Expenditure (% of GDP)**            | [Link](https://ourworldindata.org/grapher/research-spending-gdp)                        | `GB.XPD.RSDV.GD.ZS` | 150+      | 1996–2023 |
| 2   | **Researchers in R&D (per million)**      | [Link](https://ourworldindata.org/grapher/researchers-in-rd-per-million-people)         | `SP.POP.SCIE.RD.P6` | 150+      | 1996–2023 |
| 3   | **Patent Applications (total)**           | [Link](https://ourworldindata.org/grapher/annual-patent-applications)                   | `IP.PAT.RESD`       | 180+      | 1980–2023 |
| 4   | **Scientific & Technical Publications**   | [Link](https://ourworldindata.org/grapher/scientific-and-technical-journal-articles)    | `IP.JRN.ARTC.SC`    | 170+      | 1996–2022 |
| 5   | **Internet Users (% of population)**      | [Link](https://ourworldindata.org/grapher/share-of-individuals-using-the-internet)      | `IT.NET.USER.ZS`    | 190+      | 1990–2023 |
| 6   | **Mobile Subscriptions (per 100 people)** | [Link](https://ourworldindata.org/grapher/mobile-cellular-subscriptions-per-100-people) | `IT.CEL.SETS.P2`    | 190+      | 1960–2024 |
| 7   | **GDP per capita (constant 2015 USD)**    | [Link](https://ourworldindata.org/grapher/gdp-per-capita-worldbank)                     | `NY.GDP.PCAP.PP.KD` | 190+      | 1990–2023 |
| 8   | **Population (total)**                    | [Link](https://ourworldindata.org/grapher/population)                                   | `SP.POP.TOTL`       | 200+      | 1800–2024 |

**Primary Source:** [Our World in Data](https://ourworldindata.org) – harmonized from UNESCO, WIPO, ITU, World Bank, UN  
**License:** CC BY 4.0 – fully open

---

## Medallion Architecture Overview

```mermaid
graph TD
    A[OWID CSV / API] --> B[Bronze<br/>Raw & Immutable]
    B --> C[Silver<br/>Cleaned & Conformed]
    C --> D[Gold<br/>Aggregated & Analytics-Ready]
    D --> E[BI Tools<br/>Tableau • Power BI • Looker]
```

| Layer  | Purpose                      | Immutability | Format  | Partitioning           |
| ------ | ---------------------------- | ------------ | ------- | ---------------------- |
| Bronze | Raw landing zone             | Yes          | Parquet | dataset/year/month/day |
| Silver | Cleaned, validated, enriched | No           | Parquet | year/country_code      |
| Gold   | Aggregated, business-ready   | No           | Parquet | Minimal                |

## Bronze Layer – Raw Ingestion

- Exact copy of source + full audit trail
- MD5 checksum → skip if unchanged
- Metadata captured: extraction_timestamp, source_url, file_hash, row_count

Parallel Airflow tasks (8 total):

```text
extract_rd_spending_raw → extract_rd_researchers_raw → extract_patents_raw → ...
```

Storage example:

```text
s3://data-lake/bronze/rd_spending/year=2025/month=04/day=05/data.parquet
```

## Silver Layer – Cleaning & Standardization

**Key transformations:**

- Country name → ISO-3 (manual mapping for Kosovo, Taiwan, historical names)
- Type conversion & null handling
- Deduplication on `(country_code, year, metric)`
- Range validation (e.g., internet % ≤ 100)
- Enrichment: continent, region, World Bank income group

**Main table**: `silver_innovation_metrics` (one row per country-year)
**Partitioning**: year=YYYY/country_code=XXX

## Gold Layer – Analytics & Business Logic

**Star schema** with pre-aggregated tables + custom metrics.

### Key Gold Assets

| Table                        | Type         | Highlights                                            |
| ---------------------------- | ------------ | ----------------------------------------------------- |
| fact_innovation_connectivity | Fact         | All 8 metrics + Innovation Index (0–100) + YoY growth |
| dim_country                  | Dimension    | SCD Type 2, income group, continent                   |
| dim_time                     | Dimension    | Year, decade, century                                 |
| agg_regional_innovation      | Aggregate    | Regional averages & top performers                    |
| agg_correlation_matrix       | Pre-computed | R&D ↔ Patents, Internet ↔ Publications, etc.          |
| agg_global_rankings          | Ranking      | Yearly ranks + percentile bands                       |

**Custom Innovation & Connectivity Index (0–100)**

Weighted average:
• R&D Spending: 20%
• Researchers: 15%
• Patents: 20%
• Publications: 15%
• Internet: 15%
• Mobile: 15%

## Airflow DAG – Complete Pipeline Flow

```mermaid
graph TD
    A[Start] --> B[OWID Health Check]
    B --> C[Bronze Extraction<br/>8 parallel tasks]
    C --> D[Validate Bronze Completeness]
    D --> E[Silver Transformation<br/>Sequential]
    E --> F[Silver Quality Gate ≥0.85]
    F --> G[Gold Aggregation<br/>Parallel where possible]
    G --> H[Update Data Catalog]
    H --> I[Refresh BI Dashboard]
    I --> J[Send Notifications]
    J --> K[End]
```

Schedule: `@monthly` (or weekly) – fully backfillable since 1990

## Data Storage Structure

data-lake/
├── bronze/
│ └── rd_spending/year=2025/month=04/day=05/data.parquet
│ └── internet_penetration/year=2025/month=04/day=05/data.parquet
│ └── ...
├── silver/
│ └── innovation_metrics/
│ └── year=2023/country_code=USA/part-0000.parquet
│ └── year=2023/country_code=CHN/part-0001.parquet
└── gold/
├── fact_innovation_connectivity/
├── dim_country/
├── dim_time/
├── agg_regional_innovation/
└── agg_correlation_matrix/

## Incremental & Idempotent Design

| Layer  | Strategy                             | Idempotent |
| ------ | ------------------------------------ | ---------- |
| Bronze | Full load + MD5 checksum skip        | Yes        |
| Silver | Upsert on (country_code, year)       | Yes        |
| Gold   | Incremental + selective full refresh | Yes        |

## Monitoring, Alerting & Data Quality

### Critical Alerts (PagerDuty)

- Pipeline failu
- Data quality score < 0.70
- Zero records in Gold after run

### Warning Alerts (Slack)

- Quality score 0.70–0.85
- Volume change >20%
- Any task retried >2 times

### Key Metrics Tracked

- DAG success rate (>95%)
- Null / duplicate / outlier rates
- Latest year available
- Innovation Index distribution

## Getting Started – Next Steps

1. **Set up environment**  
   → Airflow (Docker-Compose / MWAA / Astronomer), S3 or GCS bucket
2. **Implement Bronze layer** → start with just one dataset (e.g., R&D spending)
3. **Build Silver layer** → cleaning, country mapping, quality checks
4. **Create Gold layer** → Innovation Index, rankings, regional aggregates
5. **Add monitoring** → Slack/PagerDuty alerts + quality reports
6. **Connect BI tool** → Tableau / Power BI / Looker dashboards

---

## Resources & Useful Links

- Our World in Data: https://ourworldindata.org
- OWID raw datasets: https://github.com/owid/owid-datasets
- Medallion Architecture: https://www.databricks.com/glossary/medallion-architecture
- Apache Airflow Docs: https://airflow.apache.org/docs/
- Great Expectations (data quality): https://greatexpectations.io

---

**Ready to build the world’s most trusted innovation leaderboard?**  
Start small — one Bronze task today — and watch it grow into a production masterpiece

Made with ❤️ by a data engineer who believes great pipelines change how we see the world

---
