# Dagster ELT Pipeline

**An End-to-End E-commerce Data Pipeline using Dagster, dlt, MySQL, and dbt**

![Python](https://img.shields.io/badge/Python-3.x-blue?logo=python)
![Dagster](https://img.shields.io/badge/Orchestration-Dagster-4F43DD?logo=dagster)
![dbt](https://img.shields.io/badge/Transformation-dbt-FF694B?logo=dbt)
![MySQL](https://img.shields.io/badge/Database-MySQL-4479A1?logo=mysql)
![dlt](https://img.shields.io/badge/Ingestion-dlt-00A67E)
![uv](https://img.shields.io/badge/Package_Manager-uv-DE5FE9)

## 1. Project Overview

This project implements an end-to-end ELT (Extract, Load, Transform) pipeline for a simulated e-commerce business.

The pipeline generates synthetic e-commerce data, ingests it into MySQL using dlt, transforms it into analytics-ready datasets using dbt, and orchestrates the entire workflow through Dagster.

The main objective is to demonstrate practical Data Engineering concepts, including data ingestion, data modeling, data quality, asset-based orchestration, dependency management, and analytical data preparation.

### Business Scenario

An e-commerce business needs a centralized data pipeline to process information about customers, products, and orders.

The business wants to:

- Consolidate data from multiple business entities.
- Maintain consistent and reliable source tables.
- Analyze daily sales performance.
- Evaluate customer purchasing behavior.
- Prepare structured datasets for downstream BI reporting.

This project simulates that environment using synthetic data.

## 2. Architecture

The project follows an ELT architecture with three main stages:

1. **Extract & Load:** Generate synthetic data and ingest it into MySQL using dlt.
2. **Transform:** Apply SQL transformations and business logic using dbt.
3. **Orchestrate:** Manage data dependencies, execution, and monitoring using Dagster.

flowchart TD
    subgraph ING["INGESTION"]
        direction TB
        C["dlt: customers"]
        P["dlt: products"]
        O["dlt: orders"]
    end

    subgraph TRANS["TRANSFORMATION"]
        direction TB

        SC["stg_customers"]
        SP["stg_products"]
        SO["stg_orders"]

        DC["dim_customers"]
        DP["dim_products"]

        FO["fact_orders"]

        DS["daily_sales"]
        CP["customer_performance"]

        SC --> DC
        SP --> DP

        DC --> FO
        DP --> FO
        SO --> FO

        FO --> DS
        FO --> CP
    end

    C --> SC
    P --> SP
    O --> SO

    classDef ingestion fill:#E8EDF5,stroke:#66758A,color:#172033,stroke-width:1.5px
    classDef staging fill:#E8EDF5,stroke:#66758A,color:#172033,stroke-width:1.5px
    classDef marts fill:#E8EDF5,stroke:#66758A,color:#172033,stroke-width:1.5px

    class C,P,O ingestion
    class SC,SP,SO staging
    class DC,DP,FO,DS,CP marts

### Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data generation and pipeline development |
| Faker | Generate synthetic e-commerce data |
| dlt | Data extraction and loading |
| MySQL | Store ingested and transformed data |
| dbt Core | SQL-based data transformation and testing |
| Dagster | Asset orchestration, lineage, and scheduling |
| uv | Python dependency and environment management |
| Git / GitHub | Version control and project collaboration |

## 3. Pipeline Workflow

### 3.1 Synthetic Data Generation

The project uses Python and Faker to generate realistic synthetic e-commerce data.

Three main data entities are generated:

| Entity | Description |
|---|---|
| Customers | Customer profiles and registration information |
| Products | Product information |
| Orders | Customer transactions and order details |

The data generator supports configurable record volumes.

Example:

```python
ecommerce_source(
    num_customers=200,
    min_orders=500,
    max_orders=1500,
)
```

The generated data maintains relationships between customers, products, and orders to simulate a realistic e-commerce environment.

**Implementation:**

`src/Dagster_pipeline/defs/source/ecommerce.py`

### 3.2 Data Ingestion with dlt

The project uses dlt to extract generated resources and load them into MySQL.

**Pipeline configuration:**

| Configuration | Value |
|---|---|
| Pipeline name | `ecommerce_mysql` |
| Destination | SQLAlchemy |
| Dataset name | `ecommerce` |
| Resources | customers, products, orders |

The ingestion layer is responsible for:

- Loading multiple resources into MySQL.
- Separating source entities into independent resources.
- Defining primary keys for configured resources.
- Using merge write disposition where configured.
- Maintaining dlt internal metadata for tracking loaded records.

dlt metadata columns include:

- `_dlt_load_id`
- `_dlt_id`

These columns help track ingestion information and identify records within dlt-managed tables.

**Implementation:**

`src/Dagster_pipeline/defs/assets/ecommerce_assets.py`

### 3.3 Data Transformation with dbt

After ingestion, dbt transforms the source tables into structured analytical models.

The transformation architecture consists of two layers:

**Staging Layer**

The staging layer prepares source data for downstream transformations.

| Model | Responsibility |
|---|---|
| `stg_customers` | Standardize customer records |
| `stg_products` | Standardize product records |
| `stg_orders` | Standardize order records |

Typical staging operations include:

- Selecting relevant source columns.
- Renaming columns for consistency.
- Casting data types.
- Handling nullable values where required.
- Preparing timestamps for downstream reporting.

**Marts Layer**

The marts layer contains dimensional models and business-oriented aggregations.

| Model | Type | Responsibility |
|---|---|---|
| `dim_customers` | Dimension | Customer attributes |
| `dim_products` | Dimension | Product attributes |
| `fact_orders` | Fact | Transaction-level order data |
| `daily_sales` | Aggregation | Daily sales performance |
| `customer_performance` | Aggregation | Customer purchasing performance |

The dimensional models provide a structured foundation for analytical queries and reporting.

**Implementation:**

`ecommerce_analytic/models/staging/`

`ecommerce_analytic/models/marts/`

### 3.4 Dagster Orchestration

Dagster orchestrates the ingestion and transformation layers using software-defined assets.

The project organizes assets into two logical groups:

| Asset Group | Responsibility |
|---|---|
| `ingestion` | Generate and load e-commerce data using dlt |
| `transformation` | Build staging and marts models using dbt |

Dagster provides:

- Asset-based pipeline orchestration.
- Dependency management between ingestion and transformation.
- Asset lineage visualization.
- Centralized execution monitoring.
- Independent asset materialization.
- Schedule-based execution.

A custom `DagsterDbtTranslator` is used to customize how dbt resources are represented as Dagster assets.

The translator is separated from the asset definitions to keep the project modular.

**Implementation:**

```text
src/Dagster_pipeline/
├── definitions.py
└── defs/
    ├── assets/
    │   ├── ecommerce_assets.py
    │   └── dbt_assets.py
    ├── source/
    │   └── ecommerce.py
    └── translators/
        └── dbt_translator.py
```

## 4. Key Features

### 4.1 Configurable Synthetic Data Generation

- Generate customers, products, and orders.
- Configure the number of generated records.
- Maintain relationships between e-commerce entities.
- Simulate business data without requiring an external production API.

### 4.2 Multi-Resource Data Ingestion

- Ingest multiple data resources through dlt.
- Separate customers, products, and orders into independent resources.
- Load source data into a centralized MySQL dataset.
- Configure primary keys and merge behavior for supported resources.

### 4.3 Merge-Based Data Loading

The configured dlt resources use primary keys and merge write disposition.

This helps handle repeated ingestion of records with the same business keys.

Instead of blindly appending every record, dlt can apply merge behavior according to the resource configuration and destination capabilities.

### 4.4 Layered Data Transformation

The project separates transformation logic into:

- Staging models for source standardization.
- Dimension models for descriptive business entities.
- Fact models for transactional data.
- Aggregation models for analytical reporting.

This structure makes SQL transformations easier to maintain and extend.

### 4.5 Custom Vietnam Timezone Conversion

The project includes a reusable SQL macro:

`ecommerce_analytic/macros/convert_vn_timezone.sql`

It supports conversion to the Vietnam timezone:

`Asia/Ho_Chi_Minh`

This is important when database timestamps and business reporting use different timezone conventions.

For example, an order close to midnight UTC may belong to a different calendar date in Vietnam.

Applying consistent timezone conversion helps ensure that daily sales reporting uses the intended business date.

### 4.6 Data Quality Testing

dbt provides a framework for validating transformed data.

The project includes YAML configuration for model tests and documentation.

Common test types that can be configured include:

| Test | Purpose |
|---|---|
| `not_null` | Validate required fields |
| `unique` | Detect duplicate key values |
| `relationships` | Validate relationships between models |
| `accepted_values` | Validate allowed categorical values |

### 4.7 Asset-Based Orchestration

Dagster represents ingestion and transformation as assets.

This provides:

- Clear separation of pipeline responsibilities.
- Dependency-aware execution.
- Asset-level materialization.
- Visibility into pipeline execution status.
- A foundation for automated scheduling.

## 5. Problems and Scenarios Handled

The pipeline addresses common challenges in ELT workflows.

| Problem | Solution | Component |
|---|---|---|
| Multiple business entities need ingestion | Define separate resources for customers, products, and orders | dlt |
| Repeated ingestion can introduce duplicate business keys | Use configured primary keys and merge write disposition | dlt |
| Source data is not suitable for analytics | Standardize data in staging models | dbt |
| Transactional data needs analytical modeling | Create fact and dimension models | dbt |
| Business users need daily revenue metrics | Build daily sales aggregation | dbt |
| Business users need customer-level insights | Build customer performance aggregation | dbt |
| UTC and Vietnam reporting dates may differ | Apply reusable timezone conversion logic | dbt |
| Transformations depend on ingested tables | Represent upstream and downstream dependencies as Dagster assets | Dagster |
| Data quality issues may affect reporting | Define and execute dbt tests | dbt |
| Pipeline execution needs monitoring | Use Dagster UI and asset materialization history | Dagster |
| Python dependency versions may differ between environments | Maintain dependencies using uv and `uv.lock` | uv |

### 5.1 Duplicate Record Handling

**Problem:**

Repeated ingestion can create duplicate records when the same business entity is loaded multiple times.

**Solution:**

The project configures primary keys and merge write disposition for its dlt resources.

This allows dlt to identify existing records and apply the configured merge behavior.

The actual result depends on the resource configuration and destination support.

### 5.2 Source Data Standardization

**Problem:**

Source tables may contain inconsistent naming conventions, data types, or nullable fields.

**Solution:**

The staging layer provides a consistent representation of source data before downstream modeling.

This reduces repeated cleaning logic across analytical models.

### 5.3 Transactional Data Modeling

**Problem:**

Business reporting requires combining transaction records with customer and product attributes.

**Solution:**

The marts layer separates transactional facts from descriptive dimensions.

```text
dim_customers
      |
      |
fact_orders -------- dim_products
      |
      |
daily_sales
customer_performance
```

This provides a more organized structure for analytical queries.

### 5.4 Timezone Inconsistency

**Problem:**

A timestamp stored or interpreted in UTC may not represent the correct Vietnam business date.

**Solution:**

The project uses a reusable SQL macro for Vietnam timezone conversion.

This helps maintain consistent date-based reporting in the daily sales model.

### 5.5 Pipeline Execution Dependencies

**Problem:**

dbt models depend on source tables being available before transformations execute.

Running transformations before ingestion can result in missing-table errors.

**Solution:**

Dagster manages execution through asset dependencies.

The intended workflow is:

```text
dlt Ingestion
      |
      v
MySQL Source Tables
      |
      v
dbt Staging
      |
      v
dbt Marts
      |
      v
Analytics-ready Data
```

## 6. Analytical Use Cases

The final marts models support several e-commerce business questions.

### Daily Sales Analysis

Using `daily_sales`:

- What is the total revenue generated each day?
- How many orders are placed daily?
- How does sales performance change over time?
- Which dates have the highest sales?

### Customer Performance Analysis

Using `customer_performance`:

- Which customers generate the highest revenue?
- How many orders does each customer place?
- What is the average order value per customer?
- Which customers contribute most to total sales?

### Product and Transaction Analysis

Using `dim_products`, `dim_customers`, and `fact_orders`:

- Which products are involved in customer transactions?
- Which customers purchase specific products?
- What is the transaction-level order history?
- How can sales performance be analyzed by product or customer?

These datasets can serve as inputs for Power BI dashboards or other BI applications.

## 7. Project Structure

```text
Dagster_ELT_pipeline/
│
├── ecommerce_analytic/
│   ├── analyses/
│   ├── macros/
│   │   └── convert_vn_timezone.sql
│   │
│   ├── models/
│   │   ├── staging/
│   │   │   ├── source.yml
│   │   │   ├── stg_customers.sql
│   │   │   ├── stg_products.sql
│   │   │   ├── stg_orders.sql
│   │   │   └── test.yml
│   │   │
│   │   └── marts/
│   │       ├── dim_customers.sql
│   │       ├── dim_products.sql
│   │       ├── fact_orders.sql
│   │       ├── daily_sales.sql
│   │       ├── customer_performance.sql
│   │       └── schema.yml
│   │
│   ├── seeds/
│   ├── snapshots/
│   ├── tests/
│   └── dbt_project.yml
│
├── src/
│   └── Dagster_pipeline/
│       ├── __init__.py
│       ├── definitions.py
│       │
│       └── defs/
│           ├── __init__.py
│           │
│           ├── assets/
│           │   ├── __init__.py
│           │   ├── ecommerce_assets.py
│           │   └── dbt_assets.py
│           │
│           ├── source/
│           │   ├── __init__.py
│           │   └── ecommerce.py
│           │
│           └── translators/
│               ├── __init__.py
│               └── dbt_translator.py
│
├── tests/
│
├── pyproject.toml
├── uv.lock
├── .gitignore
└── README.md
```

## 8. Prerequisites

Before running the project, install:

- Python compatible with the dependencies in `pyproject.toml`.
- [uv](https://docs.astral.sh/uv/)
- [MySQL](https://dev.mysql.com/downloads/)
- [Git](https://git-scm.com/)

You also need a running MySQL instance and valid database credentials.

## 9. Installation and Configuration

### Step 1: Clone the Repository

```bash
git clone https://github.com/HUYLAKE/Dagster_ELT_pipeline.git

cd Dagster_ELT_pipeline
```

### Step 2: Install Dependencies

```bash
uv sync
```

This installs the dependencies defined in `pyproject.toml` and uses `uv.lock` to maintain consistent package versions.

### Step 3: Create the MySQL Database

Create the database used by the ingestion pipeline.

```sql
CREATE DATABASE ecommerce;
```

Make sure the configured MySQL user has permission to create and modify tables in this database.

### Step 4: Configure dlt Credentials

Configure the SQLAlchemy destination credentials using dlt configuration or environment variables supported by your project.

Do not hardcode production credentials in source files.

Ensure that the destination points to the intended MySQL database.

### Step 5: Configure dbt Profile

Create a dbt profile at:

```text
~/.dbt/profiles.yml
```

The profile name must match the profile configured in `ecommerce_analytic/dbt_project.yml`.

Example MySQL profile:

```yaml
your_profile_name:
  target: dev
  outputs:
    dev:
      type: mysql
      server: localhost
      port: 3306
      schema: ecommerce
      username: your_username
      password: your_password
      threads: 4
```

Replace the example credentials with your local MySQL configuration.

**Security:** Never commit `profiles.yml`, database passwords, API keys, or other secrets to GitHub.

### Step 6: Validate dbt Configuration

Check the database connection:

```bash
uv run dbt debug \
  --project-dir ecommerce_analytic \
  --profiles-dir ~/.dbt
```

Parse the dbt project:

```bash
uv run dbt parse \
  --project-dir ecommerce_analytic \
  --profiles-dir ~/.dbt
```

## 10. Running the Pipeline

### Step 1: Start Dagster

From the repository root:

```bash
uv run dagster dev -m Dagster_pipeline
```

Open the Dagster web interface:

```text
http://localhost:3000
```

### Step 2: Run Ingestion Assets

In the Dagster UI:

1. Navigate to the asset catalog.
2. Locate the `ingestion` asset group.
3. Select the e-commerce ingestion assets.
4. Materialize the selected assets.

The dlt pipeline generates and loads customers, products, and orders into MySQL.

### Step 3: Run Transformation Assets

After ingestion completes:

1. Locate the `transformation` asset group.
2. Select the dbt assets.
3. Materialize the selected assets.

Dagster invokes dbt to execute the configured transformation workflow.

### Step 4: Verify MySQL Tables

Connect to MySQL and inspect the generated tables.

```sql
USE ecommerce;

SHOW TABLES;
```

Check daily sales:

```sql
SELECT *
FROM daily_sales
ORDER BY order_date DESC;
```

Check customer performance:

```sql
SELECT *
FROM customer_performance
ORDER BY total_revenue DESC;
```

The actual database and schema names depend on the configured dbt target and model materialization settings.

## 11. Data Quality Testing

The project includes dbt model configuration and test files.

Run dbt tests:

```bash
uv run dbt test \
  --project-dir ecommerce_analytic \
  --profiles-dir ~/.dbt
```

Build models and execute associated tests:

```bash
uv run dbt build \
  --project-dir ecommerce_analytic \
  --profiles-dir ~/.dbt
```

Tests help detect invalid data and protect the quality of downstream analytical models.

## 12. Engineering Concepts Demonstrated

This project demonstrates practical knowledge of:

- ELT architecture and separation of ingestion and transformation.
- Synthetic data generation using Python.
- Multi-resource data ingestion using dlt.
- Primary-key-based merge loading.
- MySQL database integration.
- dbt staging and marts architecture.
- Dimensional modeling with fact and dimension tables.
- SQL macros and timezone conversion.
- Data quality testing with dbt.
- Asset-based orchestration with Dagster.
- Data lineage and dependency management.
- Python environment and dependency management with uv.
- Git-based version control.

## 13. Future Improvements

Potential extensions for future iterations:

- Implement more advanced incremental ingestion strategies.
- Add automated CI checks using GitHub Actions.
- Add retry policies and failure notifications.
- Introduce more comprehensive data quality rules.
- Add pipeline observability and execution metrics.
- Containerize the local environment using Docker Compose.
- Connect analytical models to Power BI.
- Extend the pipeline to support external e-commerce APIs.
- Introduce cloud-based data storage and processing.

## 14. Author

**Data Engineering Portfolio Project**

- GitHub: [HUYLAKE](https://github.com/HUYLAKE)
- LinkedIn: [Huy – Data Engineering](https://www.linkedin.com/in/huy-lake-5595a22b5/)
- Repository: [Dagster ELT Pipeline](https://github.com/HUYLAKE/Dagster_ELT_pipeline)

---

*This project was developed as a hands-on Data Engineering portfolio project to practice ELT architecture, data ingestion, SQL transformation, dimensional modeling, data quality, and workflow orchestration.*
