# Zomato End-to-End Data Engineering Pipeline

An end-to-end data engineering project that takes raw Zomato CSV datasets through ingestion, transformation, orchestration, and analytics using **Snowflake, dbt, and Apache Airflow**. The project also includes an experimental AI lane for review enrichment and natural-language exploration.

> **Important:** This implementation uploads the source CSV files directly from the local machine to a Snowflake internal stage using `PUT`, then loads them into Snowflake RAW tables with `COPY INTO`. **Amazon S3 is not part of this implementation.**

---

## Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Data Flow](#data-flow)
- [Technology Stack](#technology-stack)
- [Source Datasets](#source-datasets)
- [Snowflake Ingestion](#snowflake-ingestion)
- [Transformation with dbt](#transformation-with-dbt)
- [Orchestration with Apache Airflow](#orchestration-with-apache-airflow)
- [AI and Application Layer](#ai-and-application-layer)
- [Repository Structure](#repository-structure)
- [Setup and Execution](#setup-and-execution)
- [Validation and Testing](#validation-and-testing)
- [Security Notes](#security-notes)
- [Future Improvements](#future-improvements)

---

## Project Overview

The goal is to build a practical data pipeline around Zomato-style food delivery data. Multiple raw CSV files are ingested into Snowflake, organised into a layered warehouse structure, transformed into analytics-ready models with dbt, and orchestrated with Airflow.

### What the project covers

- Direct ingestion of local CSV files into Snowflake using `PUT` and `COPY INTO`.
- A Snowflake RAW layer to retain source data before transformation.
- dbt staging models to clean, standardise, and prepare source data.
- dbt marts for business-ready analytical models.
- dbt tests to validate key assumptions and data relationships.
- An Airflow DAG to coordinate the ingestion and transformation workflow.
- An experimental AI layer for review enrichment, RAG-based review Q&A, and guarded text-to-SQL exploration.

## Architecture

The diagram below shows the implemented no-S3 ingestion approach, including direct local-file upload to Snowflake, dbt transformations, Airflow orchestration, and the analytics/AI consumption layer.

![Zomato end-to-end data engineering architecture](docs/zomato-architecture.png)

### Snowflake data layers

| Layer | Purpose |
|---|---|
| **RAW** | Source data loaded from CSV files with minimal transformation. |
| **STAGING** | dbt models clean, cast, rename, and prepare source data for downstream use. |
| **MARTS** | Business-oriented models combining dimensions and facts for analytics. |

## Data Flow

1. **Source:** The project starts with the Zomato CSV datasets stored locally.
2. **Upload:** The files are uploaded to a Snowflake internal stage using `PUT`. This avoids the need for an AWS S3 bucket or an S3-to-Snowflake storage integration.
3. **Load:** Snowflake `COPY INTO` commands load staged files into tables in the `ZOMATO.RAW` schema.
4. **Transform:** dbt builds staging models from the raw tables and then builds downstream mart models.
5. **Orchestrate:** Apache Airflow coordinates the pipeline tasks through the `zomato_batch` DAG.
6. **Consume:** The resulting Snowflake models can be queried in Snowsight and used by the Streamlit/AI application components.

## Technology Stack

| Technology | Role |
|---|---|
| Python | Supporting scripts and application logic |
| Snowflake | Cloud data warehouse, internal stage, and RAW/STAGING/MARTS data layers |
| Snowflake `PUT` | Uploads local CSV files to the internal stage |
| Snowflake `COPY INTO` | Loads staged files into RAW tables |
| dbt Core | SQL-based data transformation, modelling, and testing |
| Apache Airflow | Workflow orchestration and scheduling |
| Docker | Local Airflow environment |
| Streamlit | Application interface for AI/data exploration components |
| OpenAI / Gemini API | LLM provider used during experimentation; configure the provider actually enabled in your local environment |

## Source Datasets

The project uses seven CSV datasets:

| Dataset | Example table name | Description |
|---|---|---|
| Food | `FOOD` | Food-related records |
| Menu | `MENU` | Restaurant menu records |
| Orders | `ORDERS` | Order-level records |
| Order items | `ORDER_ITEMS` | Items associated with orders |
| Restaurants | `RESTAURANTS` | Restaurant information |
| Reviews | `REVIEWS` | Customer review records |
| Users | `USERS` | User information |

The raw files are kept as source files and loaded into Snowflake. Cleaning and modelling are handled downstream in dbt rather than manually rewriting the source CSVs.

## Snowflake Ingestion

### 1. Create the database and schemas

Example setup (adjust names to your Snowflake environment):

```sql
CREATE DATABASE IF NOT EXISTS ZOMATO;

CREATE SCHEMA IF NOT EXISTS ZOMATO.RAW;
CREATE SCHEMA IF NOT EXISTS ZOMATO.STAGING;
CREATE SCHEMA IF NOT EXISTS ZOMATO.MARTS;
```

### 2. Create a CSV file format and internal stage

```sql
CREATE OR REPLACE FILE FORMAT ZOMATO.RAW.CSV_FMT
    TYPE = CSV
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE;

CREATE OR REPLACE STAGE ZOMATO.RAW.ZOMATO_RAW_STAGE
    FILE_FORMAT = ZOMATO.RAW.CSV_FMT;
```

Set the file format options to match the actual source files and table definitions. Disabling the column-count mismatch check should not replace proper validation of loaded data.

### 3. Upload local files with `PUT`

Run `PUT` from a Snowflake client that supports local-file upload commands, such as SnowSQL. Example:

```sql
PUT file://D:/path/to/food.csv
    @ZOMATO.RAW.ZOMATO_RAW_STAGE/food/
    AUTO_COMPRESS = TRUE
    OVERWRITE = TRUE;
```

Repeat for the remaining CSV files, changing the local file path and stage subfolder. `PUT` transfers files from the local machine to the Snowflake internal stage; it does not require S3.

### 4. Load staged files with `COPY INTO`

Example:

```sql
COPY INTO ZOMATO.RAW.FOOD
FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/food/
FILE_FORMAT = (FORMAT_NAME = ZOMATO.RAW.CSV_FMT)
ON_ERROR = 'ABORT_STATEMENT';
```

Repeat for the other RAW tables, using the corresponding stage folder and table. Confirm the target table column order and data types before loading.

### 5. Validate the load

```sql
LIST @ZOMATO.RAW.ZOMATO_RAW_STAGE;

SELECT COUNT(*) FROM ZOMATO.RAW.FOOD;
SELECT COUNT(*) FROM ZOMATO.RAW.MENU;
SELECT COUNT(*) FROM ZOMATO.RAW.ORDERS;
SELECT COUNT(*) FROM ZOMATO.RAW.ORDER_ITEMS;
SELECT COUNT(*) FROM ZOMATO.RAW.RESTAURANTS;
SELECT COUNT(*) FROM ZOMATO.RAW.REVIEWS;
SELECT COUNT(*) FROM ZOMATO.RAW.USERS;
```

Use `COPY_HISTORY` or the results of the `COPY INTO` statements to investigate files that were skipped or failed. Be deliberate when using `FORCE = TRUE`, because it can reload files that Snowflake has already loaded and may create duplicate rows unless the load is designed to handle them.

## Transformation with dbt

dbt Core is used to transform the RAW source tables into structured models.

### Staging layer

Staging models are the first transformation step. They typically:

- Select from declared RAW sources.
- Standardise column names.
- Cast fields to appropriate data types.
- Handle basic null or formatting issues.
- Prepare consistent models for downstream joins and business logic.

Examples of staging model names in this project include:

- `stg_food`
- `stg_menu`
- `stg_order_items`
- `stg_orders`
- `stg_restaurants`
- `stg_users`

### Marts layer

The marts layer combines prepared data into models intended for analytical use. Depending on the business question, this can include dimension models, fact models, and reporting-oriented marts.

### dbt commands

Run these from the dbt project directory:

```bash
dbt debug
dbt deps
dbt run
dbt test
```

To build models and execute tests together:

```bash
dbt build
```

The exact models selected depend on the project's dbt configuration and model materialisations.

## Orchestration with Apache Airflow

Apache Airflow is used to coordinate the pipeline through the `zomato_batch` DAG.

The workflow is designed around tasks such as:

1. Reload or ingest the RAW data.
2. Build the core dbt models (RAW to STAGING).
3. Run the review enrichment step where configured.
4. Build downstream dbt models (STAGING to MARTS).

The Airflow environment is containerised with Docker. The Snowflake connection is configured in Airflow rather than embedding credentials in the DAG source.

### Run Airflow locally

From the directory containing the Airflow `docker-compose.yaml` file:

```bash
docker compose up -d
```

Check running containers:

```bash
docker compose ps
```

Open the Airflow web interface at the local address configured by your Docker Compose setup. Locate and trigger the `zomato_batch` DAG.

To stop the local environment:

```bash
docker compose down
```

> Airflow commands must be run from the directory containing the relevant Compose file. Your local connection ID, credentials, key-file path, and service configuration may differ.

## AI and Application Layer

The project also explores AI-powered ways to work with the transformed data. These components are separate from the core RAW → STAGING → MARTS pipeline.

### 1. Review enrichment

Review text can be sent through an LLM-based enrichment step to generate structured output, such as a review summary or classification. The output can then be stored in Snowflake for downstream analysis.

### 2. Retrieval-Augmented Generation (RAG)

The RAG component is intended to let users ask questions about review data. The general flow is:

```text
Reviews → Text processing / embeddings → Vector store
        → Retrieve relevant context → LLM-generated answer
```

### 3. Text-to-SQL

The Text-to-SQL experiment translates natural-language questions into SQL against the marts schema. SQL execution should be restricted to approved, read-only operations and a least-privilege Snowflake role.

### 4. Streamlit

Streamlit provides the interface for the AI/data exploration components. API keys and Snowflake credentials should be supplied through environment variables or a secrets manager.

> AI provider configuration, model availability, embedding generation, and API quotas can vary. Treat the AI modules as optional experiments unless they are enabled and tested in your current checkout.

## Repository Structure

A suggested structure for publishing the project (adjust it to match the folders in your repository):

```text
zomato-data-engineering/
├── airflow/
│   ├── dags/
│   │   └── zomato_batch.py
│   └── docker-compose.yaml
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   ├── tests/
│   ├── dbt_project.yml
│   └── profiles.yml.example
├── snowflake/
│   └── sql/
│       ├── create_database_schema.sql
│       ├── create_stage_file_format.sql
│       └── load_raw_tables.sql
├── ai/
│   ├── rag_chat.py
│   └── text_to_sql.py
├── data/
│   └── README.md
├── .env.example
├── .gitignore
└── README.md
```

Do not commit large source CSVs, private keys, real `.env` files, Snowflake passwords, API keys, or personal connection profiles. Add only safe examples and setup instructions to the repository.

## Setup and Execution

### Prerequisites

- A Snowflake account with permission to create databases, schemas, stages, file formats, and tables.
- A Snowflake client that supports `PUT` for uploading local files.
- Python installed locally.
- dbt Core with the Snowflake adapter.
- Docker Desktop (for the local Airflow environment).
- Optional: API credentials for the AI components.

### Suggested execution order

1. Clone the repository:

   ```bash
   git clone https://github.com/<your-username>/<your-repository>.git
   cd <your-repository>
   ```

2. Create and activate a Python virtual environment, then install the dependencies listed in the repository's requirements file (if provided).

3. Configure the Snowflake connection locally. Do not put credentials directly in committed source files.

4. Run the SQL setup scripts to create the database, schemas, file format, stage, and RAW tables.

5. Upload the local CSV files with `PUT`, then load each file into its corresponding RAW table using `COPY INTO`.

6. Configure the dbt profile locally and validate the connection:

   ```bash
   dbt debug
   ```

7. Build and test the dbt models:

   ```bash
   dbt build
   ```

8. Configure the Snowflake connection in Airflow, start Docker Compose, and trigger the `zomato_batch` DAG.

9. If configured, start the Streamlit application from its application directory:

   ```bash
   streamlit run app.py
   ```

   Use the actual Streamlit entry-point filename in your repository.

## Validation and Testing

Useful checks include:

- Confirm all expected files are present in the Snowflake internal stage.
- Compare source file row counts with the corresponding RAW table counts.
- Review `COPY INTO` output and load history for rejected or skipped files.
- Run `dbt test` to validate configured schema and relationship tests.
- Check that Airflow tasks complete successfully and inspect task logs on failure.
- Query the marts directly to verify that business logic produces expected results.
- Test AI responses against known examples and verify that Text-to-SQL cannot perform write operations.

## Security Notes

- Keep `.env`, private keys (`.p8`, `.pem`), passwords, tokens, and API keys out of Git.
- Use `.gitignore` and a committed `.env.example` containing placeholders only.
- Store Snowflake credentials in local configuration or Airflow Connections.
- Use least-privilege Snowflake roles for ingestion, transformation, and read-only AI queries.
- Do not expose unrestricted SQL execution to an LLM-generated query.

## Future Improvements

- Add incremental loading and a repeatable strategy for handling duplicate or late-arriving records.
- Add stronger data-quality checks, freshness tests, and source-to-target reconciliation.
- Add pipeline failure alerts, retries, and operational monitoring in Airflow.
- Improve AI evaluation, embedding management, and retrieval quality.
- Add CI checks for dbt compilation and testing.
- Add automated documentation and lineage for the dbt models.

---

## Project Summary

This project demonstrates how raw CSV datasets can be ingested directly into Snowflake without an AWS S3 dependency, transformed into analytics-ready data with dbt, and coordinated through Apache Airflow. The additional AI experiments explore how structured warehouse data and customer reviews can support natural-language analytics.

**Core pipeline:** `Local CSV → PUT → Snowflake Stage → COPY INTO RAW → dbt STAGING → dbt MARTS → Analytics / Applications`
