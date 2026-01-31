# Databricks notebook source
# MAGIC %md
# MAGIC # Smart Grid Analytics - End-to-End Project Requirements
# MAGIC
# MAGIC ## Project Overview
# MAGIC
# MAGIC You are a data engineer working for a smart grid utility company. Your task is to build a complete data pipeline that processes raw smart meter data, weather information, customer accounts, and grid events to create business intelligence dashboards.
# MAGIC
# MAGIC The project follows the **Medallion Architecture** pattern:
# MAGIC - **🥉 Bronze**: Raw ingestion layer (provided)
# MAGIC - **🥈 Silver**: Cleaned and conformed data layer (your task)
# MAGIC - **🥇 Gold**: Business intelligence and analytics layer (your task)
# MAGIC
# MAGIC **Technology Stack:**
# MAGIC - Databricks (Free Edition - Unity Catalog & Volumes)
# MAGIC - PySpark
# MAGIC - Delta Lake
# MAGIC - Auto Loader (for streaming/batch ingestion)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥉 Bronze Layer (Provided)
# MAGIC
# MAGIC The bronze layer contains raw data files in JSON format with **intentional data quality issues**. These are stored in Unity Catalog Volumes.
# MAGIC
# MAGIC ### Bronze Tables:
# MAGIC
# MAGIC 1. **`raw_meter_readings`** (52,000+ rows - Main Table)
# MAGIC    - `id`: Unique reading identifier
# MAGIC    - `meter_id`: Reference to smart meter
# MAGIC    - `kwh`: Energy consumption in kilowatt-hours
# MAGIC    - `voltage`: Voltage reading
# MAGIC    - `timestamp`: When the reading was taken
# MAGIC    - `status_code`: Meter status (active, inactive, error, etc.)
# MAGIC
# MAGIC 2. **`raw_weather_station`** (~520 rows)
# MAGIC    - `station_id`: Weather station identifier
# MAGIC    - `temp`: Temperature in Fahrenheit
# MAGIC    - `humidity`: Humidity percentage (0-100)
# MAGIC    - `wind_speed`: Wind speed in mph
# MAGIC    - `recorded_at`: Timestamp of weather reading
# MAGIC    - `lat`: Latitude coordinate
# MAGIC    - `lon`: Longitude coordinate
# MAGIC
# MAGIC 3. **`raw_customer_accounts`** (~2,050 rows)
# MAGIC    - `account_id`: Unique customer account identifier
# MAGIC    - `name`: Customer name
# MAGIC    - `address`: Street address
# MAGIC    - `zip_code`: ZIP code
# MAGIC    - `service_type`: Type of service (residential, commercial, industrial)
# MAGIC    - `created_at`: Account creation timestamp
# MAGIC
# MAGIC 4. **`raw_smart_meters`** (~1,530 rows)
# MAGIC    - `meter_id`: Unique meter identifier
# MAGIC    - `account_id`: Reference to customer account
# MAGIC    - `model`: Meter model number
# MAGIC    - `installation_date`: When meter was installed
# MAGIC    - `fw_version`: Firmware version
# MAGIC
# MAGIC 5. **`raw_grid_events`** (~3,050 rows)
# MAGIC    - `event_id`: Unique event identifier
# MAGIC    - `timestamp`: When event occurred
# MAGIC    - `event_type`: Type of event (voltage_spike, power_outage, etc.)
# MAGIC    - `severity`: Event severity (low, medium, high, critical)
# MAGIC    - `description_json`: JSON string with additional event details
# MAGIC
# MAGIC **⚠️ Data Quality Issues to Handle:**
# MAGIC - Missing values (NULL)
# MAGIC - Duplicate records
# MAGIC - Invalid date/timestamp formats
# MAGIC - Out-of-range values (negative kWh, invalid coordinates)
# MAGIC - Inconsistent case (mixed uppercase/lowercase)
# MAGIC - Orphaned records (references to non-existent entities)
# MAGIC - Malformed JSON in `description_json` field
# MAGIC - Data type issues

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥈 Silver Layer (Your Task)
# MAGIC
# MAGIC Create cleaned and conformed tables in the `smart_grid_project.silver_schema` schema.
# MAGIC
# MAGIC ### Silver Tables to Create:
# MAGIC
# MAGIC 1. **`dim_customer`** (SCD Type 2 - Slowly Changing Dimension)
# MAGIC    - Track customer address changes over time
# MAGIC    - Include: `account_id`, `name`, `address`, `zip_code`, `service_type`, `valid_from`, `valid_to`, `is_current`
# MAGIC    - Requirements:
# MAGIC      - Clean and standardize customer data from `raw_customer_accounts`
# MAGIC      - Handle duplicates (keep most recent)
# MAGIC      - Standardize `service_type` to lowercase
# MAGIC      - Validate ZIP codes (5 digits)
# MAGIC      - Implement SCD Type 2 logic for address changes
# MAGIC
# MAGIC 2. **`dim_meter`**
# MAGIC    - Standardized meter information
# MAGIC    - Include: `meter_id`, `account_id`, `model`, `installation_date`, `fw_version_major`, `fw_version_minor`, `fw_version_patch`
# MAGIC    - Requirements:
# MAGIC      - Clean meter data from `raw_smart_meters`
# MAGIC      - Parse firmware version (e.g., "v2.3.1" → major=2, minor=3, patch=1)
# MAGIC      - Standardize model names (handle case inconsistencies)
# MAGIC      - Validate installation dates
# MAGIC      - Handle orphaned records (meters without valid accounts)
# MAGIC
# MAGIC 3. **`fact_readings`**
# MAGIC    - Cleansed meter readings with enriched data
# MAGIC    - Include: `reading_id`, `meter_id`, `account_id`, `kwh`, `voltage`, `timestamp`, `status_code`, `weather_station_id`, `temp`, `humidity`, `wind_speed`, `zip_code`
# MAGIC    - Requirements:
# MAGIC      - Clean readings from `raw_meter_readings`
# MAGIC      - Remove duplicates
# MAGIC      - Filter invalid values (negative kWh, out-of-range voltage)
# MAGIC      - Join with `dim_meter` to get `account_id`
# MAGIC      - Join with weather data based on **closest lat/lon** (spatial join)
# MAGIC      - Join with customer to get `zip_code`
# MAGIC      - Handle missing timestamps
# MAGIC      - Standardize `status_code` to lowercase
# MAGIC
# MAGIC 4. **`dim_geography`**
# MAGIC    - Standardized ZIP code to city/region mapping
# MAGIC    - Include: `zip_code`, `city`, `state`, `region`
# MAGIC    - Requirements:
# MAGIC      - Create from customer data
# MAGIC      - Deduplicate ZIP codes
# MAGIC      - You may need to infer or create city/state mappings (can use lookup or simple logic)
# MAGIC
# MAGIC **Key Techniques to Use:**
# MAGIC - **Auto Loader** with schema evolution for reading JSON files
# MAGIC - **Rescued data column** to capture malformed records
# MAGIC - **PySpark functions**: `filter()`, `when()`, `regexp_replace()`, `to_date()`, `to_timestamp()`, `upper()`, `lower()`, `trim()`
# MAGIC - **Data quality checks**: Validate ranges, formats, and relationships
# MAGIC - **Deduplication**: Use `dropDuplicates()` or window functions
# MAGIC - **Spatial joins**: Calculate distance between meter locations and weather stations (you may need to infer meter locations from customer ZIP codes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥇 Gold Layer (Your Task)
# MAGIC
# MAGIC Create business intelligence tables in the `smart_grid_project.gold_schema` schema.
# MAGIC
# MAGIC ### Gold Tables to Create:
# MAGIC
# MAGIC 1. **`kpi_peak_demand_ratio`**
# MAGIC    - Calculate Peak Demand Ratio per neighborhood (ZIP code)
# MAGIC    - Formula: `Peak Hour Usage / Average Daily Usage`
# MAGIC    - Include: `zip_code`, `date`, `peak_hour_usage`, `avg_daily_usage`, `peak_demand_ratio`
# MAGIC    - Requirements:
# MAGIC      - Group readings by ZIP code and date
# MAGIC      - Identify peak hour (hour with highest total kWh)
# MAGIC      - Calculate average daily usage
# MAGIC      - Compute ratio
# MAGIC
# MAGIC 2. **`kpi_grid_stability_index`**
# MAGIC    - Measure grid stability based on events and voltage fluctuations
# MAGIC    - Formula: `Count of High-Severity Events / Count of Voltage Fluctuations`
# MAGIC    - Include: `date`, `high_severity_events`, `voltage_fluctuations`, `stability_index`
# MAGIC    - Requirements:
# MAGIC      - Count high-severity grid events (severity = 'high' or 'critical')
# MAGIC      - Count voltage fluctuations (readings where voltage deviates significantly from normal range, e.g., < 100V or > 250V)
# MAGIC      - Calculate index (handle division by zero)
# MAGIC
# MAGIC 3. **`kpi_climate_impact_factor`**
# MAGIC    - Correlation between temperature and household consumption
# MAGIC    - Formula: `Average kWh per 1°C temperature increase`
# MAGIC    - Include: `zip_code`, `temp_range`, `avg_kwh`, `temp_increase`, `kwh_increase`, `impact_factor`
# MAGIC    - Requirements:
# MAGIC      - Group readings by ZIP code and temperature ranges
# MAGIC      - Calculate average consumption per temperature range
# MAGIC      - Compute correlation/impact factor (how much kWh increases per 1°C)
# MAGIC      - You can use simple linear approximation or more sophisticated methods
# MAGIC
# MAGIC **Key Techniques to Use:**
# MAGIC - **Aggregations**: `groupBy()`, `agg()`, `sum()`, `avg()`, `max()`, `min()`, `count()`
# MAGIC - **Window functions**: For time-based calculations
# MAGIC - **Joins**: Combine fact and dimension tables
# MAGIC - **Date/time functions**: Extract hour, day, month from timestamps
# MAGIC - **Statistical functions**: For correlation calculations

# COMMAND ----------

# MAGIC %md
# MAGIC ## Implementation Guidelines
# MAGIC
# MAGIC ### Step 1: Environment Setup
# MAGIC 1. Run the `01_project_data_setup.ipynb` notebook to create bronze data
# MAGIC 2. Create schemas for silver and gold layers:
# MAGIC    ```sql
# MAGIC    CREATE SCHEMA IF NOT EXISTS smart_grid_project.silver_schema;
# MAGIC    CREATE SCHEMA IF NOT EXISTS smart_grid_project.gold_schema;
# MAGIC    ```
# MAGIC
# MAGIC ### Step 2: Bronze to Silver Pipeline
# MAGIC 1. Use **Auto Loader** to read JSON files from the volume
# MAGIC 2. Enable **schema evolution** and **rescued data column**
# MAGIC 3. Clean and transform each bronze table
# MAGIC 4. Write to Delta tables in silver schema
# MAGIC
# MAGIC ### Step 3: Silver to Gold Pipeline
# MAGIC 1. Read from silver tables
# MAGIC 2. Perform aggregations and calculations
# MAGIC 3. Write to Delta tables in gold schema
# MAGIC
# MAGIC ### Step 4: Data Quality Checks
# MAGIC 1. Validate record counts
# MAGIC 2. Check for NULLs in critical fields
# MAGIC 3. Verify relationships (foreign keys)
# MAGIC 4. Validate calculated metrics (ranges, formats)
# MAGIC
# MAGIC ### Code Structure Example:
# MAGIC ```python
# MAGIC # Read bronze data with Auto Loader
# MAGIC bronze_df = (spark.readStream
# MAGIC     .format("cloudFiles")
# MAGIC     .option("cloudFiles.format", "json")
# MAGIC     .option("cloudFiles.schemaLocation", "/path/to/schema")
# MAGIC     .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
# MAGIC     .option("rescuedDataColumn", "_rescued_data")
# MAGIC     .load("/Volumes/smart_grid_project/bronze_schema/raw/meter_readings"))
# MAGIC
# MAGIC # Clean and transform
# MAGIC silver_df = (bronze_df
# MAGIC     .filter(col("kwh").isNotNull() & (col("kwh") > 0))
# MAGIC     .withColumn("status_code", lower(col("status_code")))
# MAGIC     .dropDuplicates(["id"]))
# MAGIC
# MAGIC # Write to Delta
# MAGIC (silver_df.writeStream
# MAGIC     .format("delta")
# MAGIC     .option("checkpointLocation", "/path/to/checkpoint")
# MAGIC     .table("smart_grid_project.silver_schema.fact_readings"))
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Deliverables
# MAGIC
# MAGIC 1. **Silver Layer Tables** (4 tables):
# MAGIC    - `dim_customer` (SCD Type 2)
# MAGIC    - `dim_meter`
# MAGIC    - `fact_readings`
# MAGIC    - `dim_geography`
# MAGIC
# MAGIC 2. **Gold Layer Tables** (3 tables):
# MAGIC    - `kpi_peak_demand_ratio`
# MAGIC    - `kpi_grid_stability_index`
# MAGIC    - `kpi_climate_impact_factor`
# MAGIC
# MAGIC 3. **Documentation**:
# MAGIC    - Explain your data cleaning approach
# MAGIC    - Document any assumptions made
# MAGIC    - Describe how you handled data quality issues
# MAGIC    - Explain your KPI calculation logic
# MAGIC
# MAGIC 4. **Data Quality Report**:
# MAGIC    - Number of records processed
# MAGIC    - Number of records filtered/dropped
# MAGIC    - Number of rescued records
# MAGIC    - Data quality metrics

# COMMAND ----------

# MAGIC %md
# MAGIC ## Evaluation Criteria
# MAGIC
# MAGIC 1. **Data Quality** (40%):
# MAGIC    - Proper handling of missing values
# MAGIC    - Duplicate removal
# MAGIC    - Data type conversions
# MAGIC    - Validation of ranges and formats
# MAGIC    - Use of rescued data column
# MAGIC
# MAGIC 2. **Data Modeling** (30%):
# MAGIC    - Correct SCD Type 2 implementation
# MAGIC    - Proper dimension and fact table design
# MAGIC    - Appropriate joins and relationships
# MAGIC    - Spatial join logic (weather to readings)
# MAGIC
# MAGIC 3. **Business Logic** (20%):
# MAGIC    - Correct KPI calculations
# MAGIC    - Accurate aggregations
# MAGIC    - Proper date/time handling
# MAGIC
# MAGIC 4. **Code Quality** (10%):
# MAGIC    - Clean, readable code
# MAGIC    - Proper use of PySpark functions
# MAGIC    - Efficient transformations
# MAGIC    - Comments and documentation

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tips and Best Practices
# MAGIC
# MAGIC 1. **Start with Bronze to Silver**: Focus on cleaning one table at a time
# MAGIC 2. **Test Incrementally**: Verify each transformation step
# MAGIC 3. **Handle Edge Cases**: NULL values, empty strings, extreme values
# MAGIC 4. **Use Rescued Data**: Check `_rescued_data` column for malformed records
# MAGIC 5. **Optimize Joins**: Use broadcast joins for small dimension tables
# MAGIC 6. **Partition Strategically**: Partition fact tables by date for better performance
# MAGIC 7. **Document Assumptions**: Note any business logic decisions
# MAGIC 8. **Validate Results**: Check record counts and sample data after each step
# MAGIC
# MAGIC ## Resources
# MAGIC
# MAGIC - [Databricks Auto Loader Documentation](https://docs.databricks.com/ingestion/auto-loader/index.html)
# MAGIC - [Delta Lake Documentation](https://docs.delta.io/)
# MAGIC - [PySpark SQL Functions](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html)
# MAGIC - [Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC