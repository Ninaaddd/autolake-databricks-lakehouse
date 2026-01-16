# PriceLens – End-to-End Databricks Lakehouse Project

> **An end-to-end, production-style lakehouse implementation on Databricks using the Medallion Architecture (Bronze–Silver–Gold)**

This project demonstrates how to design, build, and orchestrate a modern data lakehouse using Databricks, Delta Lake, Auto Loader, Delta Live Tables (DLT), and Spark. The pipeline ingests multi-format data (CSV, JSON, XML), applies data quality checks and transformations, models analytical dimensions and facts, produces Gold-layer aggregates, and exposes the results through dashboards with Row-Level Security (RLS) and Column-Level Security (CLS).

📊 **High-level architecture and flow** are explained in detail in the accompanying Google Slides deck:
👉 **[Architecture & Flow – Google Slides](https://docs.google.com/presentation/d/1iIbXhvD-k9mc9EoACfG-7Gb_ZxBYP6yvEKCltXmoua4/edit?usp=sharing)**

---

## 🔧 Tech Stack

* **Platform**: Databricks
* **Storage**: Delta Lake
* **Processing**: Apache Spark (PySpark + SQL)
* **Ingestion**: COPY INTO, Auto Loader, Delta Live Tables (DLT)
* **Streaming**: Structured Streaming (Auto Loader with `availableNow`)
* **Orchestration**: Databricks Workflows (Jobs)
* **Security (Demo)**: Row-Level Security (RLS), Column-Level Security (CLS)
* **Visualization**: Databricks SQL Dashboard

---

## 🧱 Architecture Overview

The project follows the **Medallion Architecture**:

* **Raw**: Multi-format source data (CSV, JSON, XML)
* **Bronze**: Ingested, schema-controlled, metadata-enriched raw tables
* **Silver**: Cleaned, deduplicated, standardized, and joined datasets
* **Gold**: Dimensional model (dimensions + facts) and business aggregates

Each layer is isolated, reproducible, and designed with production-style tradeoffs.

---

## 📅 Project Breakdown (Day-wise)

### **Day 1 – Raw Data Preparation (Multi-format Simulation)**

**Goal:** Simulate heterogeneous upstream systems and prepare raw data.

* Converted source CSV files into **JSON** and **XML** formats
* Performed extensive text cleaning and encoding fixes for XML compatibility
* Handled emojis, illegal characters, HTML tags, and malformed encodings
* Validated row counts before and after format conversion

🔹 **Outcome:** A realistic Raw zone containing CSV, JSON, and XML files representing different upstream producers.

> Note: Metadata enrichment and schema enforcement are intentionally deferred to Bronze ingestion.

---

### **Day 2 – Bronze Ingestion (CSV using COPY INTO)**

**Goal:** Implement production-style batch ingestion.

* Created explicit Bronze Delta table schema
* Ingested CSV data using **COPY INTO** (idempotent, scalable)
* Enriched records with ingestion metadata (`load_dt`, `source`)
* Enforced strict schema control (`mergeSchema = false`)
* Added table and column documentation

🔹 **Outcome:** A production-safe Bronze table for CSV batch ingestion.

---

### **Day 3 – Bronze Ingestion (JSON, XML, and DLT CSV)**

**Goal:** Demonstrate multiple ingestion patterns.

#### JSON (Auto Loader – Streaming)

* Used **Auto Loader** with schema tracking and checkpointing
* Executed as incremental streaming using `trigger(availableNow=True)`
* Enforced controlled schema evolution

#### XML (Batch)

* Ingested XML using Spark XML reader due to parsing complexity
* Appended data to Bronze Delta table with metadata enrichment

#### CSV (Delta Live Tables)

* Implemented Bronze ingestion using **DLT**
* Sanitized column names
* Added metadata columns

🔹 **Outcome:** Bronze layer populated using **COPY INTO**, **Auto Loader**, and **DLT**, covering batch, streaming, and managed pipelines.

---

### **Day 4 – Silver Layer (Data Quality, Standardization, and Integration)**

**Goal:** Enforce data quality and create clean, integrated datasets.

* Quarantined invalid records (null business keys, malformed values)
* Deduplicated records using business key (`id`)
* Standardized data types and column names
* Persisted quarantined records for auditability

#### Silver Integration

* Joined cleaned Silver datasets (CSV, JSON, XML)
* Preserved source-level lineage metadata
* Created a conformed Silver dataset at **vehicle-level grain**

#### DLT Bronze → Silver Demo

* Implemented a standalone DLT pipeline with quarantine handling
* Demonstrated managed Silver processing independent of analytics

🔹 **Outcome:** High-quality, standardized Silver tables ready for enrichment and modeling.

---

### **Day 5 – Silver Enrichment & Feature Engineering**

**Goal:** Enhance analytical usability while controlling cost.

* Derived human-readable **color** from RGB values (null-safe UDF)
* Normalized currency (RUB → INR) for analytics
* **Externalized heavy NLP translation** (Russian → English city names):

  * Precomputed translations offline
  * Stored results as a lookup table
  * Joined lookup during Spark execution

🔹 **Outcome:** Enriched Silver dataset without embedding heavy ML workloads in Spark.

---

### **Day 6 – Gold Layer (Dimensional Modeling & Facts)**

**Goal:** Build an analytics-ready dimensional model.

#### Dimensions

Created incrementally loaded, Type-1 dimensions with surrogate keys:

* `dim_brand`
* `dim_model`
* `dim_year`
* `dim_color`
* `dim_engine`
* `dim_gearbox`
* `dim_location`
* `dim_date`
* `dim_has_license`
* `dim_engine_model` (bridge for many-to-many)

#### Fact Table

* Built `fact_car_data` at **vehicle advertisement grain**
* Linked all conformed dimensions via foreign keys
* Implemented append-only, idempotent loading using `MERGE`

🔹 **Outcome:** A complete star-schema–style Gold model supporting KPIs and analytics.

---

### **Day 7 – Gold Aggregations & Business KPIs**

**Goal:** Deliver business-ready insights.

* Created Gold aggregate table:

  * Average, min, max price
  * Listing counts by **brand–model–year**
* Implemented aggregations using:

  * Pure SQL
  * **DLT-managed Gold aggregation** with auto-optimization

#### Example Business Queries

* Top 10 most expensive models
* Price trends over years for a brand
* Model comparisons within a brand

🔹 **Outcome:** Dashboard-ready Gold aggregates answering real business questions.

---

### **Day 8 – Data Access Control (RLS & CLS – Demonstration)**

**Goal:** Demonstrate consumption-layer security concepts.

* Implemented **Column-Level Security (CLS)** using masking views
* Implemented **Row-Level Security (RLS)** using group-aware filtering views
* Applied security only at the **Gold layer**

> Note: This is a functional demonstration using views; full Unity Catalog policies can be applied in production environments.

🔹 **Outcome:** Secure data consumption patterns without mutating base tables.

---

## 🔄 Orchestration & Consumption

* All notebooks are orchestrated using a **single Databricks Job**
* Execution order follows the Medallion flow (Raw → Bronze → Silver → Gold)
* Final outputs are visualized using a **Databricks SQL Dashboard**

---

## ✅ Key Takeaways

* Demonstrates **production-style lakehouse design**
* Covers **batch + streaming ingestion**
* Implements **data quality and quarantine patterns**
* Uses **DLT, Auto Loader, and Delta Lake** correctly
* Applies **dimensional modeling and fact design**
* Externalizes heavy ML workloads for cost efficiency
* Includes **RLS & CLS concepts** at the consumption layer

---

## 📌 Next Steps (Optional Enhancements)

* Add CI/CD for notebooks
* Introduce incremental Gold refresh strategies
* Extend security using Unity Catalog policies
* Add monitoring and alerting on data quality metrics

---

**Author:** Ninad
**Project Name:** PriceLens
**Platform:** Databricks Lakehouse
