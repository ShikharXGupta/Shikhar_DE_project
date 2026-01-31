# =============================================================================
# BRONZE LAYER - Enhanced Raw Ingestion with Comprehensive Quality Gates
# (SchemaLocation updated to match your OLD working pattern)
# =============================================================================

import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window


# ────────────────────────────────────────────────
# raw_meter_readings
# ────────────────────────────────────────────────
@dlt.table(
    name="raw_meter_readings",
    comment="Raw meter readings with comprehensive quality gates",
    table_properties={
        "quality": "bronze",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def raw_meter_readings():
    df = (spark.readStream
          .format("cloudFiles")
          .option("cloudFiles.format", "json")
          # ✅ SAME STYLE AS YOUR WORKING CODE
          .option("cloudFiles.schemaLocation", "dbfs:/Volumes/smart_grid_project/bronze_schema/raw/meter_readings/schema")
          .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
          .option("rescuedDataColumn", "_rescued_data")
          .load("dbfs:/Volumes/smart_grid_project/bronze_schema/raw/meter_readings")
    )

    df = df.filter(col("id").isNotNull() & col("meter_id").isNotNull())

    df = df.filter(
        col("kwh").isNotNull() &
        (col("kwh") > 0) &
        (col("kwh") < 1000)
    )

    df = df.filter(
        col("voltage").isNotNull() &
        (col("voltage").between(100, 250))
    )

    df = df.withColumn(
        "timestamp_clean",
        coalesce(
            to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
            to_timestamp(col("timestamp"), "dd/MM/yyyy HH:mm:ss"),
            to_timestamp(col("timestamp"), "MM/dd/yyyy HH:mm:ss")
        )
    ).filter(col("timestamp_clean").isNotNull())

    df = df.withColumn("timestamp", col("timestamp_clean")).drop("timestamp_clean")

    df = df.withColumn(
        "status_code",
        lower(trim(coalesce(col("status_code"), lit("unknown"))))
    )

    df = df.dropDuplicates(["id"])

    df = df.withColumn("bronze_ingestion_time", current_timestamp())

    return df


# ────────────────────────────────────────────────
# raw_weather_station
# ────────────────────────────────────────────────
@dlt.table(
    name="raw_weather_station",
    comment="Raw weather station data with comprehensive quality gates",
    table_properties={
        "quality": "bronze",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def raw_weather_station():
    df = (spark.readStream
          .format("cloudFiles")
          .option("cloudFiles.format", "json")
          # ✅ SAME STYLE AS YOUR WORKING CODE
          .option("cloudFiles.schemaLocation", "dbfs:/Volumes/smart_grid_project/bronze_schema/raw/weather_station/schema")
          .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
          .option("rescuedDataColumn", "_rescued_data")
          .load("dbfs:/Volumes/smart_grid_project/bronze_schema/raw/weather_station")
    )

    df = df.filter(col("station_id").isNotNull())

    df = df.filter(
        col("temp").isNotNull() &
        col("temp").between(-50, 150)
    )

    df = df.filter(
        col("humidity").isNotNull() &
        col("humidity").between(0, 100)
    )

    df = df.withColumn(
        "wind_speed",
        when(
            col("wind_speed").isNotNull() & (col("wind_speed") >= 0),
            col("wind_speed")
        ).otherwise(lit(0.0))
    )

    df = df.filter(
        col("lat").isNotNull() &
        col("lon").isNotNull() &
        col("lat").between(-90, 90) &
        col("lon").between(-180, 180)
    )

    df = df.withColumn(
        "recorded_at_clean",
        coalesce(
            to_timestamp(col("recorded_at"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
            to_timestamp(col("recorded_at"), "dd/MM/yyyy HH:mm"),
            to_timestamp(col("recorded_at"), "MM/dd/yyyy HH:mm:ss")
        )
    ).filter(col("recorded_at_clean").isNotNull())

    df = df.withColumn("recorded_at", col("recorded_at_clean")).drop("recorded_at_clean")

    df = df.dropDuplicates(["station_id", "recorded_at"])

    df = df.withColumn("bronze_ingestion_time", current_timestamp())

    return df


# ────────────────────────────────────────────────
# raw_customer_accounts
# ────────────────────────────────────────────────
@dlt.table(
    name="raw_customer_accounts",
    comment="Raw customer accounts with comprehensive quality gates",
    table_properties={
        "quality": "bronze",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def raw_customer_accounts():
    df = (spark.readStream
          .format("cloudFiles")
          .option("cloudFiles.format", "json")
          # ✅ SAME STYLE AS YOUR WORKING CODE
          .option("cloudFiles.schemaLocation", "dbfs:/Volumes/smart_grid_project/bronze_schema/raw/customer_accounts/schema")
          .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
          .option("rescuedDataColumn", "_rescued_data")
          .load("dbfs:/Volumes/smart_grid_project/bronze_schema/raw/customer_accounts")
    )

    df = df.filter(col("account_id").isNotNull())

    df = df.withColumn(
        "name",
        when(
            col("name").isNotNull() & (length(trim(col("name"))) > 0),
            trim(col("name"))
        ).otherwise(lit("UNKNOWN"))
    )

    df = df.withColumn(
        "address",
        when(
            col("address").isNotNull() & (length(trim(col("address"))) > 0),
            trim(col("address"))
        ).otherwise(lit("UNKNOWN"))
    )

    df = df.filter(
        col("zip_code").isNotNull() &
        col("zip_code").rlike("^\\d{5}$")
    )

    df = df.withColumn(
        "service_type",
        lower(trim(coalesce(col("service_type"), lit("unknown"))))
    )

    df = df.withColumn(
        "created_at_clean",
        coalesce(
            to_timestamp(col("created_at"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
            to_timestamp(col("created_at"), "dd/MM/yyyy"),
            to_timestamp(col("created_at"), "MM/dd/yyyy")
        )
    ).filter(col("created_at_clean").isNotNull())

    df = df.withColumn("created_at", col("created_at_clean")).drop("created_at_clean")

    # ✅ STREAMING SAFE DEDUP (DO NOT USE row_number/window here)
    df = df.dropDuplicates(["account_id", "created_at"])

    df = df.withColumn("bronze_ingestion_time", current_timestamp())

    return df


# ────────────────────────────────────────────────
# raw_smart_meters
# ────────────────────────────────────────────────
@dlt.table(
    name="raw_smart_meters",
    comment="Raw smart meters with comprehensive quality gates",
    table_properties={
        "quality": "bronze",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def raw_smart_meters():
    df = (spark.readStream
          .format("cloudFiles")
          .option("cloudFiles.format", "json")
          # ✅ SAME STYLE AS YOUR WORKING CODE
          .option("cloudFiles.schemaLocation", "dbfs:/Volumes/smart_grid_project/bronze_schema/raw/smart_meters/schema")
          .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
          .option("rescuedDataColumn", "_rescued_data")
          .load("dbfs:/Volumes/smart_grid_project/bronze_schema/raw/smart_meters")
    )

    df = df.filter(col("meter_id").isNotNull() & col("account_id").isNotNull())

    df = df.withColumn(
        "model",
        when(
            col("model").isNotNull(),
            lower(trim(regexp_replace(col("model"), "_", "-")))
        ).otherwise(lit("unknown"))
    )

    df = df.withColumn(
        "installation_date_clean",
        coalesce(
            to_date(col("installation_date"), "yyyy-MM-dd"),
            to_date(col("installation_date"), "MM-dd-yyyy"),
            to_date(col("installation_date"), "dd/MM/yyyy")
        )
    ).filter(col("installation_date_clean").isNotNull())

    df = df.withColumn("installation_date", col("installation_date_clean")).drop("installation_date_clean")

    df = df.withColumn(
        "fw_version",
        when(
            col("fw_version").isNotNull() & col("fw_version").rlike("^v?\\d+\\.\\d+\\.\\d+$"),
            regexp_replace(col("fw_version"), "^v", "")
        ).otherwise(lit("0.0.0"))
    )

    df = df.dropDuplicates(["meter_id"])

    df = df.withColumn("bronze_ingestion_time", current_timestamp())

    return df


# ────────────────────────────────────────────────
# raw_grid_events
# ────────────────────────────────────────────────
@dlt.table(
    name="raw_grid_events",
    comment="Raw grid events with JSON parsing and quality gates",
    table_properties={
        "quality": "bronze",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def raw_grid_events():
    df = (spark.readStream
          .format("cloudFiles")
          .option("cloudFiles.format", "json")
          # ✅ SAME STYLE AS YOUR WORKING CODE
          .option("cloudFiles.schemaLocation", "dbfs:/Volumes/smart_grid_project/bronze_schema/raw/grid_events/schema")
          .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
          .option("rescuedDataColumn", "_rescued_data")
          .load("dbfs:/Volumes/smart_grid_project/bronze_schema/raw/grid_events")
    )

    df = df.filter(col("event_id").isNotNull())

    df = df.withColumn(
        "timestamp_clean",
        coalesce(
            to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
            to_timestamp(col("timestamp"), "MM/dd/yyyy HH:mm:ss"),
            to_timestamp(col("timestamp"), "dd/MM/yyyy HH:mm:ss")
        )
    ).filter(col("timestamp_clean").isNotNull())

    df = df.withColumn("timestamp", col("timestamp_clean")).drop("timestamp_clean")

    df = df.withColumn(
        "event_type",
        lower(trim(coalesce(col("event_type"), lit("unknown"))))
    )

    df = df.withColumn(
        "severity",
        lower(trim(coalesce(col("severity"), lit("low"))))
    ).filter(col("severity").isin(["low", "medium", "high", "critical"]))

    df = df.withColumn(
        "parsed_json",
        when(
            col("description_json").isNotNull() &
            col("description_json").rlike("^\\{.*\\}$"),
            from_json(
                col("description_json"),
                "struct<message:string,code:int,location:string,zone:int>"
            )
        ).otherwise(lit(None))
    )

    df = df.withColumn("event_message", col("parsed_json.message"))
    df = df.withColumn("event_code", col("parsed_json.code"))
    df = df.withColumn("event_location", col("parsed_json.location"))
    df = df.withColumn("event_zone", col("parsed_json.zone"))
    df = df.drop("parsed_json", "description_json")

    df = df.dropDuplicates(["event_id"])

    df = df.withColumn("bronze_ingestion_time", current_timestamp())

    return df
