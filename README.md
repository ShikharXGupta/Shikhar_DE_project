# ⚡ Smart Meter Lakehouse Project (Databricks + Delta Live Tables)

## 📌 Project Overview

This project implements an **end-to-end Smart Meter Data Platform** using the **Medallion Architecture (Bronze → Silver → Gold)** on **Databricks** with **Delta Live Tables (DLT)**.

The goal is to ingest raw smart meter data, apply data quality rules, perform transformations (including SCD Type 2), and finally expose analytics-ready **Gold tables** for dashboards and reporting.

---

## 🏗️ Architecture

```
Raw Source Data
     ↓
Bronze Layer (Raw, Validated)
     ↓
Silver Layer (Cleaned, Enriched, SCD Type 2)
     ↓
Gold Layer (Business Aggregates & KPIs)
```

**Technology Stack**:

* Databricks
* Delta Lake
* Delta Live Tables (DLT)
* PySpark
* Structured Streaming

---

## 📂 Project Structure

```
smart-meter-lakehouse/
│
├── 01_smart_meter_requirement.py   # Business & technical requirements
├── 01_smart_meter_data_setup.py    # Database, schema, and table setup
│
├── Bronze.py                       # Bronze layer DLT pipeline
├── Silver.py                       # Silver layer DLT pipeline
├── Gold.py                         # Gold layer DLT pipeline
│
└── README.md                       # Project documentation
```

---

## 🧾 File Descriptions

### 1️⃣ `01_smart_meter_requirement.py`

* Defines **business requirements** and KPIs
* Describes expected outputs for dashboards
* Acts as a functional reference for the project

---

### 2️⃣ `01_smart_meter_data_setup.py`

* Creates databases and schemas
* Sets up base Delta tables
* Initializes the environment for DLT pipelines

---

### 3️⃣ `Bronze.py` – Bronze Layer

**Purpose**: Raw ingestion with basic validations

**Key Features**:

* Ingests raw smart meter data (streaming or batch)
* Schema enforcement
* Basic data quality checks
* No transformations (data as-is)

**Output**:

* Raw Delta tables with minimal cleansing

---

### 4️⃣ `Silver.py` – Silver Layer

**Purpose**: Cleaned and enriched data

**Key Features**:

* Deduplication
* Null handling
* Data type corrections
* Business rule enforcement
* **Slowly Changing Dimension (SCD Type 2)**
* Joins and enrichments

**Output**:

* Conformed and analytics-ready dimensional tables

---

### 5️⃣ `Gold.py` – Gold Layer

**Purpose**: Business-level aggregations

**Key Features**:

* KPI calculations
* Aggregated metrics
* Fact tables for dashboards
* Optimized for BI tools

**Output Examples**:

* Energy consumption summaries
* Customer usage trends
* Meter performance KPIs

---

## 📊 Example KPIs

* Total energy consumption
* Peak vs off-peak usage
* Customer-level monthly usage
* Meter anomaly detection counts

---

## 🚀 How to Run the Project

### Step 1: Environment Setup

* Create a Databricks workspace
* Enable Delta Live Tables
* Attach cluster with required permissions

### Step 2: Run Setup Script

```
01_smart_meter_data_setup.py
```

### Step 3: Configure DLT Pipelines

* Create **3 DLT pipelines** (or a single multi-layer pipeline):

  * Bronze
  * Silver
  * Gold

### Step 4: Execute Pipelines

* Run pipelines in sequence:

  1. Bronze
  2. Silver
  3. Gold

---

## 📈 Reporting & Dashboards

* Gold tables are designed for:

  * Databricks SQL Dashboards
  * Power BI / Tableau
* KPIs can be consumed directly without further transformations

---

## 🔒 Data Quality & Reliability

* Schema enforcement at Bronze layer
* Business validations at Silver layer
* Aggregated accuracy ensured at Gold layer
* Delta Lake ACID guarantees

---

## 🧠 Key Learnings / Highlights

* End-to-end Lakehouse implementation
* Delta Live Tables best practices
* SCD Type 2 handling in streaming & batch
* Production-ready data engineering design

---

## 👤 Author

**Shikhar Gupta**
Data Engineer | Databricks | PySpark | Delta Lake

---

## 📌 Notes

* This project is designed for **learning + interview demonstration**
* Can be extended with:

  * Unity Catalog
  * Data lineage
  * Advanced expectations
  * ML-based anomaly detection

---

✨ *Feel free to extend this project or adapt it for real-world smart meter analytics.*
