# =============================================================================
# SILVER LAYER - Conformed, Enriched, SCD Type 2, Spatial Join (DLT SAFE)
# =============================================================================

import dlt
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark.sql.types import *

# ────────────────────────────────────────────────
# 1) dim_customer (SCD Type 2) ✅ BATCH
# ────────────────────────────────────────────────
@dlt.table(
    name="dim_customer",
    comment="SCD Type 2 customer dimension - tracks customer attribute changes",
    table_properties={"quality": "silver"}
)
def dim_customer():
    # ✅ Batch read (Streaming cannot run lead/window)
    df = dlt.read("smart_grid_project.bronze_schema.raw_customer_accounts")

    # Hash of mutable attributes
    df = df.withColumn(
        "record_hash",
        md5(concat_ws("|",
            col("name"),
            col("address"),
            col("zip_code"),
            col("service_type")
        ))
    )

    # Window per account for SCD2
    w = Window.partitionBy("account_id").orderBy("created_at")

    df = df.withColumn("valid_from", col("created_at"))
    df = df.withColumn("valid_to", lead("created_at").over(w))
    df = df.withColumn("is_current", col("valid_to").isNull())

    # Surrogate key
    df = df.withColumn("customer_sk", monotonically_increasing_id())

    return df.select(
        "customer_sk",
        "account_id",
        "name",
        "address",
        "zip_code",
        "service_type",
        "valid_from",
        "valid_to",
        "is_current",
        "record_hash"
    )


# ────────────────────────────────────────────────
# 2) dim_geography ✅ BATCH
# ────────────────────────────────────────────────
@dlt.table(
    name="dim_geography",
    comment="Geography dimension with ZIP mappings and lat/lon",
    table_properties={"quality": "silver"}
)
def dim_geography():
    zip_df = dlt.read("dim_customer").select("zip_code").distinct()

    # Demo ZIP mapping (replace with real ZIP database in production)
    zip_lookup_data = [
        ("90210", "Beverly Hills", "CA", "West", 34.0901, -118.4065),
        ("10001", "New York", "NY", "Northeast", 40.7505, -73.9975),
        ("60601", "Chicago", "IL", "Midwest", 41.8819, -87.6278),
        ("77001", "Houston", "TX", "South", 29.7604, -95.3698),
        ("33101", "Miami", "FL", "Southeast", 25.7617, -80.1918),
        ("98101", "Seattle", "WA", "Northwest", 47.6062, -122.3321),
        ("30301", "Atlanta", "GA", "Southeast", 33.7490, -84.3880),
        ("02101", "Boston", "MA", "Northeast", 42.3601, -71.0589),
        ("85001", "Phoenix", "AZ", "Southwest", 33.4484, -112.0740),
        ("19101", "Philadelphia", "PA", "Northeast", 39.9526, -75.1652)
    ]

    zip_lookup = spark.createDataFrame(
        zip_lookup_data,
        ["zip_code", "city", "state", "region", "lat", "lon"]
    )

    result = zip_df.join(zip_lookup, "zip_code", "left")

    # Defaults for unknown zips
    result = (result
        .withColumn("city", when(col("city").isNull(), lit("Unknown")).otherwise(col("city")))
        .withColumn("state", when(col("state").isNull(), lit("XX")).otherwise(col("state")))
        .withColumn("region", when(col("region").isNull(), lit("Unknown")).otherwise(col("region")))
        .withColumn("lat", when(col("lat").isNull(), lit(39.8283)).otherwise(col("lat")))
        .withColumn("lon", when(col("lon").isNull(), lit(-98.5795)).otherwise(col("lon")))
    )

    return result.select("zip_code", "city", "state", "region", "lat", "lon")


# ────────────────────────────────────────────────
# 3) dim_meter ✅ BATCH
# ────────────────────────────────────────────────
@dlt.table(
    name="dim_meter",
    comment="Meter dimension with parsed firmware versions",
    table_properties={"quality": "silver"}
)
def dim_meter():
    df = dlt.read("smart_grid_project.bronze_schema.raw_smart_meters")

    # Parse firmware version safely
    df = df.withColumn("fw_parts", split(col("fw_version"), "\\."))

    df = df.withColumn("fw_version_major", element_at(col("fw_parts"), 1).cast("int"))
    df = df.withColumn("fw_version_minor", element_at(col("fw_parts"), 2).cast("int"))
    df = df.withColumn("fw_version_patch", element_at(col("fw_parts"), 3).cast("int"))
    df = df.drop("fw_parts")

    # Keep only meters with valid current customers
    current_customers = (
        dlt.read("dim_customer")
        .filter(col("is_current") == True)
        .select("account_id")
        .distinct()
    )

    df = df.join(current_customers, "account_id", "inner")

    return df.select(
        "meter_id",
        "account_id",
        "model",
        "installation_date",
        "fw_version",
        "fw_version_major",
        "fw_version_minor",
        "fw_version_patch"
    )


# ────────────────────────────────────────────────
# 4) silver_weather_station ✅ STREAM
# ────────────────────────────────────────────────
@dlt.table(
    name="silver_weather_station",
    comment="Cleaned weather station stream with partition columns",
    table_properties={"quality": "silver"}
)
def silver_weather_station():
    df = dlt.read_stream("smart_grid_project.bronze_schema.raw_weather_station")

    df = (df
        .withColumn("year", year("recorded_at"))
        .withColumn("month", month("recorded_at"))
        .withColumn("day", dayofmonth("recorded_at"))
        .withColumn("hour", hour("recorded_at"))
        .withColumn("lat", round(col("lat"), 4))
        .withColumn("lon", round(col("lon"), 4))
    )

    return df


# ────────────────────────────────────────────────
# 5) silver_grid_events ✅ STREAM
# ────────────────────────────────────────────────
@dlt.table(
    name="silver_grid_events",
    comment="Cleaned grid events stream with partition columns",
    table_properties={"quality": "silver"}
)
def silver_grid_events():
    df = dlt.read_stream("smart_grid_project.bronze_schema.raw_grid_events")

    df = (df
        .withColumn("year", year("timestamp"))
        .withColumn("month", month("timestamp"))
        .withColumn("day", dayofmonth("timestamp"))
        .withColumn("hour", hour("timestamp"))
    )

    return df


# ────────────────────────────────────────────────
# 6) fact_readings ✅ STREAM (NO stream-stream outer join)
# ────────────────────────────────────────────────
@dlt.table(
    name="fact_readings",
    comment="Streaming fact readings enriched with customer, geo, and weather",
    table_properties={"quality": "silver"}
)
def fact_readings():
    # Readings stream
    readings = dlt.read_stream("smart_grid_project.bronze_schema.raw_meter_readings")

    readings = (readings
        .withColumn("year", year("timestamp"))
        .withColumn("month", month("timestamp"))
        .withColumn("day", dayofmonth("timestamp"))
        .withColumn("hour", hour("timestamp"))
    )

    # Join meter dimension (batch)
    meters = dlt.read("dim_meter").select("meter_id", "account_id")
    readings = readings.join(meters, "meter_id", "inner")

    # Join customer SCD2 (batch)
    customers = dlt.read("dim_customer").select(
        "account_id",
        "zip_code",
        "valid_from",
        "valid_to"
    )

    readings = readings.join(
        customers,
        (readings.account_id == customers.account_id) &
        (readings.timestamp >= customers.valid_from) &
        (customers.valid_to.isNull() | (readings.timestamp < customers.valid_to)),
        "inner"
    ).select(
        readings["*"],
        customers.zip_code.alias("zip_code")
    )

    # Join geography (batch)
    geo = dlt.read("dim_geography").select(
        col("zip_code").alias("geo_zip"),
        col("lat").alias("meter_lat"),
        col("lon").alias("meter_lon"),
        "city",
        "state",
        "region"
    )

    readings = readings.join(
        geo,
        readings.zip_code == geo.geo_zip,
        "left"
    ).drop("geo_zip")

    # ✅ Read weather as BATCH to avoid stream-stream left outer join issue
    weather = dlt.read("silver_weather_station").select(
        col("station_id").alias("weather_station_id"),
        "temp",
        "humidity",
        "wind_speed",
        col("recorded_at").alias("weather_recorded_at"),
        col("lat").alias("weather_lat"),
        col("lon").alias("weather_lon")
    )

    joined = readings.join(
        weather,
        abs(unix_timestamp(readings.timestamp) - unix_timestamp(weather.weather_recorded_at)) <= 3600,
        "left"
    )

    joined = joined.withColumn(
        "distance_km",
        expr("""
            6371 * acos(
                greatest(-1, least(1,
                    cos(radians(meter_lat)) *
                    cos(radians(weather_lat)) *
                    cos(radians(weather_lon) - radians(meter_lon)) +
                    sin(radians(meter_lat)) *
                    sin(radians(weather_lat))
                ))
            )
        """)
    )

    return joined.select(
        col("id").alias("reading_id"),
        "meter_id",
        "account_id",
        "kwh",
        "voltage",
        "timestamp",
        "status_code",
        "zip_code",
        "city",
        "state",
        "region",
        "meter_lat",
        "meter_lon",
        "weather_station_id",
        "temp",
        "humidity",
        "wind_speed",
        "weather_recorded_at",
        "weather_lat",
        "weather_lon",
        "distance_km",
        "year",
        "month",
        "day",
        "hour"
    )
