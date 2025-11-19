# Innovation & Connectivity ETL - Medallion Architecture Guide

## 🎯 Project Overview

A production-grade ETL pipeline using Apache Airflow and Medallion
Architecture (Bronze → Silver → Gold) to process **Innovation &
Connectivity** data from Our World in Data (OWID).

---

## 📊 Dataset Scope

### Core Metrics (8 Total)

---

\# Metric OWID URL World Bank Coverage Years
Indicator

---

1 **R&D Spending [ourworldindata.org/grapher/research-spending-gdp](https://ourworldindata.org/grapher/research-spending-gdp) GB.XPD.RSDV.GD.ZS 150+ 1996-2023
(% of GDP)** countries

2 **R&D [ourworldindata.org/grapher/researchers-in-rd-per-million-people](https://ourworldindata.org/grapher/researchers-in-rd-per-million-people) SP.POP.SCIE.RD.P6 150+ 1996-2023
Researchers (per countries  
 million)**

3 **Patent [ourworldindata.org/grapher/annual-patent-applications](https://ourworldindata.org/grapher/annual-patent-applications) IP.PAT.RESD 180+ 1980-2023
Applications countries  
 (total)**

4 **Scientific [ourworldindata.org/grapher/scientific-and-technical-journal-articles](https://ourworldindata.org/grapher/scientific-and-technical-journal-articles) IP.JRN.ARTC.SC 170+ 1996-2022
Publications** countries

5 **Internet [ourworldindata.org/grapher/share-of-individuals-using-the-internet](https://ourworldindata.org/grapher/share-of-individuals-using-the-internet) IT.NET.USER.ZS 190+ 1990-2023
Penetration (% countries  
 of pop)**

6 **Mobile [ourworldindata.org/grapher/mobile-cellular-subscriptions-per-100-people](https://ourworldindata.org/grapher/mobile-cellular-subscriptions-per-100-people) IT.CEL.SETS.P2 190+ 1960-2024
Subscriptions countries  
 (per 100)**

7 **GDP per capita [ourworldindata.org/grapher/gdp-per-capita-worldbank](https://ourworldindata.org/grapher/gdp-per-capita-worldbank) NY.GDP.PCAP.PP.KD 190+ 1990-2023
(USD)** countries

8 **Population [ourworldindata.org/grapher/population](https://ourworldindata.org/grapher/population) SP.POP.TOTL All 1800-2024
(total)** countries

---

### Data Sources

**Primary:** Our World in Data (OWID) - processes and standardizes data
from:

- UNESCO Institute for Statistics (UIS) - R&D metrics
- World Intellectual Property Organization (WIPO) - Patents
- National Science Foundation (NSF) - Publications
- International Telecommunication Union (ITU) - Internet & Mobile
- World Bank - World Development Indicators (WDI)
- United Nations - Population data

**Download Format:** CSV (direct download available on each OWID page)\
**API Access:** OWID Grapher API available\
**License:** Open access under Creative Commons BY

### How to Access the Data

**Option 1: Direct CSV Download (Recommended for Bronze Layer)**

Each OWID page has a "Download" button that provides:

- Full CSV file with all countries and years
- Includes columns: Entity (country), Code (ISO3), Year, Value
- Updated regularly by OWID team

**Example Download URLs:**

    # R&D Spending
    https://github.com/owid/owid-datasets/tree/master/datasets/Research%20and%20development%20expenditure%20(%25%20of%20GDP)

    # Internet Users
    https://github.com/owid/owid-datasets/tree/master/datasets/Share%20of%20the%20population%20using%20the%20Internet

    # Mobile Subscriptions
    https://github.com/owid/owid-datasets/tree/master/datasets/Mobile%20cellular%20subscriptions%20(per%20100%20people)

**Option 2: OWID Grapher API**

Get JSON data directly:

    GET https://ourworldindata.org/grapher/[chart-slug].json

**Option 3: World Bank API (Alternative)**

For programmatic access to source data:

    GET https://api.worldbank.org/v2/country/all/indicator/GB.XPD.RSDV.GD.ZS?format=json&date=1996:2023

**Data Structure (CSV Format):**

```csv
Entity,Code,Year,Value
United States,USA,2023,3.47
China,CHN,2023,2.43
Germany,DEU,2023,3.13
...
```

---

## 🏗️ Medallion Architecture

### Architecture Layers

    OWID API/CSV
        ↓
    ┌─────────────────┐
    │  BRONZE LAYER   │  → Raw, immutable data
    │  (Landing Zone) │
    └─────────────────┘
        ↓
    ┌─────────────────┐
    │  SILVER LAYER   │  → Cleaned, validated, conformed
    │  (Curated Zone) │
    └─────────────────┘
        ↓
    ┌─────────────────┐
    │   GOLD LAYER    │  → Aggregated, analytics-ready
    │ (Consumption)   │
    └─────────────────┘
        ↓
    BI Tools/Dashboards

---

## 🥉 BRONZE LAYER (Raw/Landing Zone)

### Purpose

Store raw data exactly as extracted from source - **immutable**,
**append-only**, **full audit trail**

### Airflow Task Group: `Bronze_Extraction`

#### Tasks (Run in Parallel)

1.  `extract_rd_spending_raw`
2.  `extract_rd_researchers_raw`
3.  `extract_patents_raw`
4.  `extract_publications_raw`
5.  `extract_internet_penetration_raw`
6.  `extract_mobile_subscriptions_raw`
7.  `extract_gdp_raw`
8.  `extract_population_raw`

#### Task Logic (Each Extraction Task)

**Steps:**

1.  Fetch CSV from OWID URL (using Python requests or HTTP operator)
2.  No transformations - preserve original data
3.  Add extraction metadata:
    - `extraction_timestamp`
    - `source_url`
    - `file_size`
    - `file_hash` (MD5 checksum)
    - `row_count`
4.  Store in Bronze storage location

**Error Handling:**

- Retry 3 times with exponential backoff
- Log failures to metadata table
- Alert on complete failure

### Bronze Schema Design

**Table:** `bronze_innovation_connectivity_raw`

---

Column Type Description

---

extraction_id UUID Unique identifier for each dataset extraction

extraction_timestamp TIMESTAMP When the dataset was extracted

source_dataset STRING Dataset name (e.g., "rd_spending")

raw_data_path STRING Path to the raw CSV file in the Bronze layer (e.g.,
`bronze/rd_spending/...`)

source_url STRING Original OWID URL for the dataset

file_hash STRING MD5 checksum for file integrity / change detection

row_count INTEGER Number of rows in the CSV file

file_size_bytes INTEGER Size of the CSV file in bytes

extraction_status STRING Status of extraction: "success", "partial",
"failed"

---

### Storage Configuration

**Format:** CSV or Parquet (preserve original structure)\
**Partitioning:** `dataset_name/year=YYYY/month=MM/day=DD/`\
**Compression:** gzip or snappy\
**Location Example:**
`s3://data-lake/bronze/rd_spending/year=2025/month=01/day=15/data.csv`

### Key Principles

✅ Append-only (never delete/update)\
✅ Complete audit trail\
✅ Idempotent (re-runnable)\
✅ Schema-on-read approach\
✅ No data quality checks at this stage

---

## 🥈 SILVER LAYER (Cleaned/Conformed)

### Purpose

Clean, standardize, validate, and deduplicate data -
**enterprise-ready**, **queryable**

### Airflow Task Group: `Silver_Transformation`

#### Tasks (Run Sequentially)

1.  **`validate_bronze_data`**

    - Check file integrity (compare checksums)
    - Verify row counts against metadata
    - Ensure all expected datasets present
    - **Stop pipeline if validation fails**

2.  **`standardize_country_codes`**

    - Map country names to ISO3 codes
    - Handle variations: "United States" → "USA" → "US" → `USA`
    - Special cases: Kosovo, Taiwan, historical boundaries
    - Create country mapping reference table

3.  **`clean_and_validate_data`**

    **Data Type Conversion:**

    - Year → INTEGER
    - Metrics → DECIMAL/FLOAT
    - Handle missing values: "N/A", "","null" → NULL

    **Column Standardization:**

    - Rename to snake_case
    - `entity` → `country_name`
    - `code` → `country_code`

    **Date Handling:**

    - Validate year range (1900-2025)
    - Create date dimensions (decade, century)

    **Value Validation:**

    - R&D spending: 0-100% range
    - Mobile subscriptions: 0-300% (can exceed 100%)
    - Internet penetration: 0-100%
    - Remove impossible values (e.g., negative percentages)

4.  **`deduplicate_records`**

    - Remove exact duplicates
    - If multiple records for same country-year:
      - Keep record from latest extraction
      - Log deduplication count to metadata
    - Create unique constraint: (country_code, year, metric)

5.  **`data_quality_checks`**

    **Completeness Checks:**

    - Critical fields not null: country_code, year
    - Acceptable null rate per column: \<5%

    **Validity Checks:**

    - Year is valid (not future dates)
    - Values within expected ranges
    - Country codes exist in reference table

    **Consistency Checks:**

    - Time series continuity (flag large gaps)
    - Cross-metric validation (GDP exists where R&D exists)

    **Accuracy Checks:**

    - Outlier detection (\>3 standard deviations)
    - Flag suspicious values for review

    **Uniqueness:**

    - Ensure one record per country-year-metric
    - Check for duplicate country codes

6.  **`enrich_with_metadata`**

    - Add continent mapping (from reference table)
    - Add income group (World Bank classification)
    - Add region/sub-region (UN classification)
    - Add processing timestamp
    - Calculate data quality score (0-1)

### Silver Schema Design

**Table:** `silver_innovation_metrics`

---

Column Type Description

---

record_id UUID Unique record identifier

country_code STRING ISO3 country code

country_name STRING Standardized country name

year INTEGER Year of observation

continent STRING Continent name

region STRING UN region classification

income_group STRING World Bank income group

rd_spending_pct_gdp DECIMAL R&D spending as % of GDP

rd_researchers_per_million DECIMAL Researchers per million people

patent_applications INTEGER Total patent applications

scientific_publications INTEGER Number of publications

internet_penetration_pct DECIMAL Internet users as % of pop

mobile_subs_per_100 DECIMAL Mobile subscriptions per 100

gdp_per_capita DECIMAL GDP per capita (USD)

population BIGINT Total population

data_quality_score DECIMAL 0-1 score of data completeness

is_outlier BOOLEAN Flagged as statistical outlier

processing_timestamp TIMESTAMP When record was processed

source_extraction_id UUID Links to bronze layer

data_quality_flags ARRAY`<STRING>`{=html} List of quality issues

---

### Storage Configuration

**Format:** Parquet (columnar, efficient)\
**Partitioning:** `year=YYYY/country_code=XXX/`\
**Compression:** snappy\
**Indexing:** Create indexes on `country_code`, `year`\
**Location:** `s3://data-lake/silver/innovation_metrics/`

### Data Quality Framework

**Quality Dimensions Tracked:**

1.  **Completeness:** % of expected records present
2.  **Validity:** % of values within valid ranges
3.  **Consistency:** % of records passing cross-checks
4.  **Accuracy:** % of records flagged as outliers
5.  **Uniqueness:** % of duplicate records removed

**Quality Thresholds:**

- Pipeline proceeds if quality score \> 0.85
- Alert if quality score \< 0.85
- Block pipeline if quality score \< 0.70

### Key Principles

✅ Clean and consistent\
✅ Business logic applied\
✅ Data quality enforced\
✅ Slowly Changing Dimension (SCD) Type 2 if needed\
✅ Queryable and trustworthy

---

## 🥇 GOLD LAYER (Business/Analytics Ready)

### Purpose

Aggregated, denormalized, optimized for specific analytics use cases -
**consumption-ready**

### Airflow Task Group: `Gold_Aggregation`

#### Tasks (Run in Parallel Where Possible)

1.  **`create_country_innovation_profile`**

    - One record per country with latest metrics
    - Include historical trends (5-year CAGR)
    - Calculate composite innovation index
    - Identify innovation trajectory (rising/stable/declining)

2.  **`create_time_series_trends`**

    - Year-over-year growth rates for each metric
    - Moving averages (3-year, 5-year)
    - Trend classification (increasing/decreasing/stable)
    - Acceleration/deceleration indicators

3.  **`create_global_rankings`**

    - Rank countries by each metric (1 = best)
    - Percentile rankings (top 10%, 25%, 50%)
    - Categorize: Leaders / Followers / Laggards
    - Track ranking changes over time

4.  **`create_correlation_analysis`**

    - Pre-calculate correlation matrices:
      - R&D spending vs Patent output
      - Internet penetration vs Publications
      - Mobile connectivity vs Innovation index
    - Statistical significance testing
    - Temporal correlation analysis

5.  **`create_regional_aggregates`**

    - Continent-level averages
    - Region-level totals
    - Income group comparisons
    - Weighted averages by population

6.  **`create_innovation_connectivity_index`**

    - **Custom Composite Metric:**
      - Normalize all 6 metrics to 0-100 scale
      - Apply weights (configurable):
        - R&D Spending: 20%
        - R&D Researchers: 15%
        - Patents: 20%
        - Publications: 15%
        - Internet: 15%
        - Mobile: 15%
      - Calculate weighted average
      - Track index changes over time
      - Create index deciles

### Gold Schema Design

#### Fact Table: `fact_innovation_connectivity`

---

Column Type Description

---

fact_id UUID Unique fact identifier

country_code STRING Foreign key to dim_country

year INTEGER Foreign key to dim_time

rd_spending_pct_gdp DECIMAL R&D spending metric

rd_researchers_per_million DECIMAL Researchers metric

patent_applications INTEGER Patents metric

publications_count INTEGER Publications metric

internet_penetration_pct DECIMAL Internet metric

mobile_subs_per_100 DECIMAL Mobile metric

innovation_index DECIMAL Composite score (0-100)

global_rank_innovation INTEGER Global ranking

regional_rank_innovation INTEGER Ranking within region

yoy_growth_rd_spending DECIMAL Year-over-year % change

yoy_growth_internet DECIMAL YoY internet growth

yoy_growth_mobile DECIMAL YoY mobile growth

trend_5yr_patents STRING "increasing", "stable", "decreasing"

innovation_category STRING "Leader", "Follower", "Laggard"

last_updated TIMESTAMP ETL processing timestamp

---

#### Dimension Table: `dim_country`

Column Type Description

---

country_id INTEGER Surrogate key
country_code STRING ISO3 code (natural key)
country_name STRING Official country name
continent STRING Continent
region STRING UN region
sub_region STRING UN sub-region
income_group STRING World Bank classification
population BIGINT Latest population
gdp_per_capita DECIMAL Latest GDP per capita
is_developed BOOLEAN Developed nation flag
valid_from DATE SCD Type 2 start date
valid_to DATE SCD Type 2 end date
is_current BOOLEAN Current record flag

#### Dimension Table: `dim_time`

Column Type Description

---

date_id INTEGER Surrogate key (YYYYMMDD format)
year INTEGER Year
decade INTEGER Decade (2020, 2010, etc.)
century INTEGER Century
is_current_year BOOLEAN Current year flag
years_ago INTEGER Years from current date

#### Aggregate Table: `agg_regional_innovation`

Column Type Description

---

region STRING Region name
year INTEGER Year
avg_rd_spending DECIMAL Regional average R&D
total_patents BIGINT Sum of all patents
avg_internet_penetration DECIMAL Regional avg internet
avg_mobile_subscriptions DECIMAL Regional avg mobile
country_count INTEGER \# of countries in region
innovation_index_avg DECIMAL Avg innovation index
innovation_index_median DECIMAL Median innovation index
top_innovator_country STRING Best performing country

#### Aggregate Table: `agg_correlation_matrix`

Column Type Description

---

metric_1 STRING First metric name
metric_2 STRING Second metric name
correlation_coefficient DECIMAL Pearson correlation (-1 to 1)
p_value DECIMAL Statistical significance
sample_size INTEGER Number of observations
time_period STRING "All time", "Last 10 years"
last_calculated TIMESTAMP Calculation timestamp

### Storage Configuration

**Format:** Parquet (optimized for BI tools)\
**Partitioning:** Minimal or none (data is aggregated/small)\
**Indexing:** Heavy indexing on all join keys\
**Materialized Views:** Create for common dashboard queries\
**Location:** `s3://data-lake/gold/`

### Key Principles

✅ Denormalized for query performance\
✅ Pre-aggregated for dashboards\
✅ Business metrics calculated\
✅ Optimized for specific use cases\
✅ Star schema for BI tools

---

## 🔄 Complete Airflow DAG Flow

### DAG Visualization

    start_pipeline
         ↓
    check_owid_api_health
         ↓
    ╔════════════════════════════════════════════╗
    ║   BRONZE LAYER (Parallel Extraction)       ║
    ╠════════════════════════════════════════════╣
    ║ extract_rd_spending                        ║
    ║ extract_rd_researchers                     ║
    ║ extract_patents                            ║
    ║ extract_publications                       ║
    ║ extract_internet_penetration               ║
    ║ extract_mobile_subscriptions               ║
    ║ extract_gdp                                ║
    ║ extract_population                         ║
    ╚════════════════════════════════════════════╝
         ↓
    validate_bronze_completeness
         ↓
    ╔════════════════════════════════════════════╗
    ║   SILVER LAYER (Sequential Transform)      ║
    ╠════════════════════════════════════════════╣
    ║ standardize_country_codes                  ║
    ║      ↓                                     ║
    ║ clean_and_validate_data                    ║
    ║      ↓                                     ║
    ║ deduplicate_records                        ║
    ║      ↓                                     ║
    ║ data_quality_checks                        ║
    ║      ↓                                     ║
    ║ enrich_with_metadata                       ║
    ╚════════════════════════════════════════════╝
         ↓
    validate_silver_quality
         ↓
    ╔════════════════════════════════════════════╗
    ║   GOLD LAYER (Parallel Aggregation)        ║
    ╠════════════════════════════════════════════╣
    ║ create_country_profiles                    ║
    ║ create_time_series_trends                  ║
    ║ create_global_rankings                     ║
    ║ create_correlation_analysis                ║
    ║ create_regional_aggregates                 ║
    ║ create_innovation_index                    ║
    ╚════════════════════════════════════════════╝
         ↓
    update_metadata_catalog
         ↓
    refresh_bi_dashboard
         ↓
    data_quality_report_generation
         ↓
    send_success_notification
         ↓
    end_pipeline

---

## ⚙️ Airflow DAG Configuration

### DAG Definition

```python
dag_id: 'innovation_connectivity_medallion_etl'
description: 'Medallion ETL for Innovation & Connectivity metrics from OWID'
schedule_interval: '@monthly'  # or '0 2 * * 0' for weekly Sunday 2AM
start_date: datetime(2020, 1, 1)
catchup: True  # For historical backfill
max_active_runs: 1
tags: ['medallion', 'innovation', 'owid', 'production']
```

### Default Args

```python
default_args = {
    'owner': 'data-engineering-team',
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': True,
    'max_retry_delay': timedelta(minutes=30),
    'email_on_failure': True,
    'email_on_retry': False,
    'email': ['data-alerts@company.com'],
    'execution_timeout': timedelta(hours=2),
    'depends_on_past': False,
    'sla': timedelta(hours=4),
}
```

### Airflow Operators to Use

---

Layer Operator Type Purpose

---

Bronze `PythonOperator` HTTP requests, CSV downloads

Bronze `SimpleHttpOperator` Direct API calls

Silver `PythonOperator` Data cleaning with pandas/polars

Silver `SparkSubmitOperator` Large-scale transformations

Gold `PythonOperator` Aggregations and calculations

Gold `SQLExecuteQueryOperator` SQL-based aggregations

Validation `PythonSensor` Custom data quality checks

Notifications `EmailOperator` Alert emails

Notifications `SlackWebhookOperator` Slack notifications

---

---

## 📁 Data Storage Structure

    data-lake/
    │
    ├── bronze/                          # Raw data layer
    │   ├── rd_spending/
    │   │   └── year=2025/month=01/day=15/
    │   │       ├── data.csv
    │   │       └── _metadata.json
    │   ├── rd_researchers/
    │   │   └── year=2025/month=01/day=15/
    │   ├── patents/
    │   ├── publications/
    │   ├── internet_penetration/
    │   ├── mobile_subscriptions/
    │   ├── gdp/
    │   └── population/
    │
    ├── silver/                          # Cleaned data layer
    │   └── innovation_metrics/
    │       ├── year=2023/
    │       │   ├── country_code=USA/
    │       │   │   └── part-0001.parquet
    │       │   └── country_code=CHN/
    │       └── year=2024/
    │
    └── gold/                            # Analytics layer
        ├── fact_innovation_connectivity/
        │   └── data.parquet
        ├── dim_country/
        │   └── data.parquet
        ├── dim_time/
        │   └── data.parquet
        ├── agg_regional_innovation/
        │   └── data.parquet
        └── agg_correlation_matrix/
            └── data.parquet

---

## 🚀 Incremental Loading Strategy

### Bronze Layer Strategy

**Approach:** Full load with change detection

**Logic:**

1.  Download latest data from OWID
2.  Calculate file checksum (MD5)
3.  Compare with previous extraction checksum
4.  If different → process and store
5.  If same → skip and log (no change)
6.  Always append to Bronze (historical audit)

**Frequency:** Daily or Weekly (OWID updates infrequently)

### Silver Layer Strategy

**Approach:** Incremental merge (Upsert)

**Logic:**

1.  Identify new/changed records from Bronze
2.  For each record:
    - If `(country_code, year)` exists → UPDATE
    - If `(country_code, year)` doesn't exist → INSERT
3.  Maintain audit columns:
    - `created_at` - first insertion timestamp
    - `updated_at` - last modification timestamp
    - `source_extraction_id` - links to Bronze

**Deduplication:**

- Keep latest record based on `extraction_timestamp`
- Older versions archived in history table

### Gold Layer Strategy

**Approach:** Mixed (depends on aggregate type)

**Small Aggregates (Regional, Correlations):**

- Full refresh on each run
- Fast to recompute
- Ensures consistency

**Large Fact Tables:**

- Incremental append for new years
- Update current year (may have revised data)
- Use watermark table to track last processed year

**Watermark Table Example:**

    table: etl_watermarks
    columns: layer, table_name, last_processed_year, last_updated

---

## 📊 Monitoring & Alerting

### Metrics to Track

#### 1. Pipeline Health Metrics

Metric Target Alert Threshold

---

DAG Success Rate \>95% \<90%
Average Execution Time \<2 hours \>3 hours
Task Failure Rate \<5% \>10%
SLA Miss Rate 0% \>0%

#### 2. Data Quality Metrics

Metric Target Alert Threshold

---

Null Rate (critical fields) \<5% \>10%
Duplicate Record Count 0 \>10
Outlier Count \<2% \>5%
Schema Drift 0 \>0
Data Freshness \<7 days \>14 days

#### 3. Business Metrics

---

Metric Description

---

Countries Processed Total unique countries in Gold layer

Latest Year Available Most recent year with data

Data Completeness Score \% of expected country-year combinations

Innovation Index Distribution Statistical summary of index scores

---

### Alerting Rules

**Critical Alerts (Immediate Action):**

- Pipeline failure (entire DAG fails)
- Data quality score \< 0.70 (blocking threshold)
- Zero records in Gold layer after successful run
- SLA breach (execution time \> 4 hours)

**Warning Alerts (Investigation Needed):**

- Task retry count \> 2
- Data quality score 0.70-0.85
- Unexpected data volume change (\>20% deviation)
- Processing time \>2x average

**Informational:**

- Successful pipeline completion
- Daily/weekly data quality report
- New datasets detected in OWID

### Alert Channels

1.  **Email:** Critical failures, daily summaries
2.  **Slack:** Real-time alerts, warnings
3.  **PagerDuty:** Critical production issues
4.  **Airflow UI:** All task-level logs and status

## 💡 What This Architecture Gives You

### Technical Benefits

✅ **Production-Grade:** Industry-standard medallion pattern\
✅ **Scalable:** Handles increasing data volume gracefully\
✅ **Maintainable:** Clear separation of concerns\
✅ **Testable:** Each layer independently testable\
✅ **Auditable:** Complete lineage from source to consumption\
✅ **Flexible:** Easy to add new datasets or metrics\
✅ **Performant:** Optimized for analytics workloads

### Portfolio Value

✅ **Demonstrates advanced DE skills:** ETL design, data modeling\
✅ **Shows architectural knowledge:** Medallion pattern, star schema\
✅ **Proves operational maturity:** Monitoring, alerting, data quality\
✅ **Real-world applicability:** OWID data is widely recognized\
✅ **End-to-end ownership:** From ingestion to consumption

### Business Impact

✅ **Trustworthy data:** Quality checks at every layer\
✅ **Fast queries:** Pre-aggregated gold tables\
✅ **Historical analysis:** Time-travel and trends\
✅ **Global insights:** Comprehensive country coverage\
✅ **Actionable metrics:** Innovation index and rankings

---

## 📚 Next Steps

1.  **Set up infrastructure:**

    - Deploy Airflow (local/cloud)
    - Configure storage (S3/GCS/local)
    - Set up database (PostgreSQL/Snowflake)

2.  **Implement Bronze layer:**

    - Create extraction tasks
    - Test with one dataset
    - Validate data landing

3.  **Build Silver layer:**

    - Implement cleaning logic
    - Create quality checks
    - Test transformations

4.  **Develop Gold layer:**

    - Design dimensional model
    - Create aggregations
    - Build innovation index

5.  **Add monitoring:**

    - Set up alerts
    - Create dashboards
    - Document metrics

6.  **Connect BI tools:**

    - Tableau/PowerBI/Looker
    - Create visualizations
    - Share insights

---

## 🔗 Resources

- **Our World in Data:** https://ourworldindata.org
- **Apache Airflow Docs:** https://airflow.apache.org/docs/
- **Medallion Architecture:**
  https://www.databricks.com/glossary/medallion-architecture
- **Data Quality Framework:** Great Expectations, Soda, dbt tests

---

**Ready to build?** Start with Bronze layer and iterate! 🚀
