# =============================================================================
# GOLD LAYER - Business Intelligence & Analytics
# =============================================================================

import dlt
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark.sql.types import *

# ────────────────────────────────────────────────
# KPI 1: Peak Demand Ratio per Neighborhood
# ────────────────────────────────────────────────
@dlt.table(
    name="kpi_peak_demand_ratio",
    comment="Peak Demand Ratio per ZIP code: Peak Hour Usage / Average Daily Usage",
    table_properties={"quality": "gold"}
)
def kpi_peak_demand_ratio():
    # Read fact_readings
    readings = dlt.read("smart_grid_project.silver_schema.fact_readings")
    
    # Calculate daily metrics per ZIP code
    daily_metrics = readings.groupBy("zip_code", "year", "month", "day").agg(
        sum("kwh").alias("total_daily_kwh"),
        avg("kwh").alias("avg_daily_usage")
    )
    
    # Calculate hourly metrics per ZIP code
    hourly_metrics = readings.groupBy("zip_code", "year", "month", "day", "hour").agg(
        sum("kwh").alias("hourly_kwh")
    )
    
    # Find peak hour per day per ZIP
    window = Window.partitionBy("zip_code", "year", "month", "day").orderBy(desc("hourly_kwh"))
    peak_hours = hourly_metrics.withColumn("rank", row_number().over(window))
    peak_hours = peak_hours.filter(col("rank") == 1).drop("rank")
    peak_hours = peak_hours.withColumnRenamed("hourly_kwh", "peak_hour_usage")
    peak_hours = peak_hours.withColumnRenamed("hour", "peak_hour")
    
    # Join to get both peak and daily metrics
    result = daily_metrics.join(
        peak_hours,
        ["zip_code", "year", "month", "day"],
        "inner"
    )
    
    # Calculate Peak Demand Ratio
    result = result.withColumn(
        "peak_demand_ratio",
        when(
            col("avg_daily_usage") > 0,
            round(col("peak_hour_usage") / col("avg_daily_usage"), 4)
        ).otherwise(lit(0.0))
    )
    
    # Add date column for easier filtering
    result = result.withColumn(
        "date",
        to_date(concat_ws("-", col("year"), col("month"), col("day")))
    )
    
    # Add descriptive labels
    result = result.withColumn(
        "demand_category",
        when(col("peak_demand_ratio") > 3.0, "Very High")
        .when(col("peak_demand_ratio") > 2.0, "High")
        .when(col("peak_demand_ratio") > 1.5, "Moderate")
        .otherwise("Normal")
    )
    
    return result.select(
        "zip_code",
        "date",
        "year",
        "month",
        "day",
        "peak_hour",
        "peak_hour_usage",
        "avg_daily_usage",
        "total_daily_kwh",
        "peak_demand_ratio",
        "demand_category"
    ).orderBy("date", "zip_code")


# ────────────────────────────────────────────────
# KPI 2: Grid Stability Index
# ────────────────────────────────────────────────
@dlt.table(
    name="kpi_grid_stability_index",
    comment="Grid Stability Index: High-Severity Events / Voltage Fluctuations",
    table_properties={"quality": "gold"}
)
def kpi_grid_stability_index():
    # Read grid events
    events = dlt.read("smart_grid_project.silver_schema.silver_grid_events")
    
    # Read meter readings for voltage analysis
    readings = dlt.read("smart_grid_project.silver_schema.fact_readings")
    
    # Count high-severity events per day
    high_severity_events = events.filter(
        col("severity").isin(["high", "critical"])
    ).groupBy("year", "month", "day").agg(
        count("*").alias("high_severity_events"),
        countDistinct("event_type").alias("unique_event_types")
    )
    
    # Identify voltage fluctuations (outside normal range)
    voltage_fluctuations = readings.filter(
        (col("voltage") < 110) | (col("voltage") > 240)
    ).groupBy("year", "month", "day").agg(
        count("*").alias("voltage_fluctuations"),
        avg("voltage").alias("avg_abnormal_voltage"),
        min("voltage").alias("min_voltage"),
        max("voltage").alias("max_voltage")
    )
    
    # Full outer join to get all dates
    result = high_severity_events.join(
        voltage_fluctuations,
        ["year", "month", "day"],
        "full_outer"
    )
    
    # Fill nulls with zeros
    result = result.fillna({
        "high_severity_events": 0,
        "unique_event_types": 0,
        "voltage_fluctuations": 0
    })
    
    # Calculate Grid Stability Index
    # Lower is better (fewer problems)
    result = result.withColumn(
        "stability_index",
        when(
            col("voltage_fluctuations") > 0,
            round(col("high_severity_events") / col("voltage_fluctuations"), 4)
        ).otherwise(
            when(col("high_severity_events") > 0, lit(999.0))  # Many events, no voltage issues = very unstable
            .otherwise(lit(0.0))  # No events, no issues = stable
        )
    )
    
    # Add date column
    result = result.withColumn(
        "date",
        to_date(concat_ws("-", col("year"), col("month"), col("day")))
    )
    
    # Add stability rating
    result = result.withColumn(
        "stability_rating",
        when(col("stability_index") == 0, "Excellent")
        .when(col("stability_index") < 0.5, "Good")
        .when(col("stability_index") < 1.0, "Fair")
        .when(col("stability_index") < 2.0, "Poor")
        .otherwise("Critical")
    )
    
    # Calculate total grid incidents
    result = result.withColumn(
        "total_grid_incidents",
        col("high_severity_events") + col("voltage_fluctuations")
    )
    
    return result.select(
        "date",
        "year",
        "month",
        "day",
        "high_severity_events",
        "unique_event_types",
        "voltage_fluctuations",
        "avg_abnormal_voltage",
        "min_voltage",
        "max_voltage",
        "total_grid_incidents",
        "stability_index",
        "stability_rating"
    ).orderBy("date")


# ────────────────────────────────────────────────
# KPI 3: Climate Impact Factor
# ────────────────────────────────────────────────
@dlt.table(
    name="kpi_climate_impact_factor",
    comment="Climate Impact Factor: kWh change per 1°C temperature increase",
    table_properties={"quality": "gold"}
)
def kpi_climate_impact_factor():
    # Read fact_readings with weather data
    readings = dlt.read("smart_grid_project.silver_schema.fact_readings").filter(
        col("temp").isNotNull() & col("kwh").isNotNull()
    )
    
    # Create temperature buckets (10°F ranges)
    readings = readings.withColumn(
        "temp_bucket",
        (floor(col("temp") / 10) * 10).cast("int")
    )
    
    # Calculate average consumption per ZIP and temperature bucket
    temp_consumption = readings.groupBy("zip_code", "temp_bucket").agg(
        avg("kwh").alias("avg_kwh"),
        count("*").alias("reading_count"),
        avg("temp").alias("avg_temp"),
        min("temp").alias("min_temp"),
        max("temp").alias("max_temp")
    )
    
    # Calculate climate impact factor using window function
    # Compare each bucket to the previous bucket
    window = Window.partitionBy("zip_code").orderBy("temp_bucket")
    
    impact = temp_consumption.withColumn(
        "prev_avg_kwh", lag("avg_kwh").over(window)
    ).withColumn(
        "prev_temp_bucket", lag("temp_bucket").over(window)
    )
    
    # Calculate change in kWh and temperature
    impact = impact.withColumn(
        "kwh_change",
        col("avg_kwh") - col("prev_avg_kwh")
    ).withColumn(
        "temp_change",
        col("temp_bucket") - col("prev_temp_bucket")
    )
    
    # Calculate impact factor (kWh change per degree)
    impact = impact.withColumn(
        "impact_factor",
        when(
            col("temp_change") > 0,
            round(col("kwh_change") / col("temp_change"), 4)
        ).otherwise(lit(0.0))
    )
    
    # Filter out first bucket (no previous to compare)
    impact = impact.filter(col("prev_avg_kwh").isNotNull())
    
    # Add temperature range labels
    impact = impact.withColumn(
        "temp_range",
        concat(
            col("temp_bucket").cast("string"),
            lit("°F - "),
            (col("temp_bucket") + 10).cast("string"),
            lit("°F")
        )
    )
    
    # Add impact category
    impact = impact.withColumn(
        "impact_category",
        when(col("impact_factor") > 2.0, "Very High")
        .when(col("impact_factor") > 1.0, "High")
        .when(col("impact_factor") > 0.5, "Moderate")
        .when(col("impact_factor") > 0, "Low")
        .when(col("impact_factor") < -0.5, "Cooling Effect")
        .otherwise("Neutral")
    )
    
    return impact.select(
        "zip_code",
        "temp_range",
        "temp_bucket",
        "avg_temp",
        "min_temp",
        "max_temp",
        "avg_kwh",
        "prev_avg_kwh",
        "kwh_change",
        "temp_change",
        "impact_factor",
        "impact_category",
        "reading_count"
    ).orderBy("zip_code", "temp_bucket")


# ────────────────────────────────────────────────
# BONUS KPI: Customer Energy Profile
# ────────────────────────────────────────────────
@dlt.table(
    name="kpi_customer_energy_profile",
    comment="Comprehensive energy profile per customer",
    table_properties={"quality": "gold"}
)
def kpi_customer_energy_profile():
    # Read fact_readings
    readings = dlt.read("smart_grid_project.silver_schema.fact_readings")
    
    # Get customer info
    customers = dlt.read("smart_grid_project.silver_schema.dim_customer").filter("is_current = true").select(
        "account_id",
        "name",
        "zip_code",
        "service_type"
    )
    
    # Calculate customer metrics
    customer_metrics = readings.groupBy("account_id").agg(
        count("*").alias("total_readings"),
        sum("kwh").alias("total_kwh"),
        avg("kwh").alias("avg_kwh_per_reading"),
        max("kwh").alias("max_kwh"),
        min("kwh").alias("min_kwh"),
        avg("voltage").alias("avg_voltage"),
        countDistinct("year", "month", "day").alias("active_days"),
        min("timestamp").alias("first_reading_date"),
        max("timestamp").alias("last_reading_date")
    )
    
    # Join with customer dimension
    result = customer_metrics.join(customers, "account_id", "inner")
    
    # Calculate daily average consumption
    result = result.withColumn(
        "avg_kwh_per_day",
        when(
            col("active_days") > 0,
            round(col("total_kwh") / col("active_days"), 2)
        ).otherwise(lit(0.0))
    )
    
    # Categorize consumption level
    result = result.withColumn(
        "consumption_level",
        when(col("avg_kwh_per_day") > 50, "Very High")
        .when(col("avg_kwh_per_day") > 30, "High")
        .when(col("avg_kwh_per_day") > 15, "Medium")
        .otherwise("Low")
    )
    
    # Calculate consistency score (lower std deviation = more consistent)
    # Using coefficient of variation
    result = result.withColumn(
        "usage_variability",
        when(
            col("avg_kwh_per_reading") > 0,
            round((col("max_kwh") - col("min_kwh")) / col("avg_kwh_per_reading"), 2)
        ).otherwise(lit(0.0))
    )
    
    return result.select(
        "account_id",
        "name",
        "zip_code",
        "service_type",
        "total_readings",
        "active_days",
        "first_reading_date",
        "last_reading_date",
        "total_kwh",
        "avg_kwh_per_day",
        "avg_kwh_per_reading",
        "max_kwh",
        "min_kwh",
        "avg_voltage",
        "consumption_level",
        "usage_variability"
    ).orderBy(desc("total_kwh"))


# ────────────────────────────────────────────────
# BONUS KPI: Regional Energy Summary
# ────────────────────────────────────────────────
@dlt.table(
    name="kpi_regional_energy_summary",
    comment="Energy consumption summary by region and service type",
    table_properties={"quality": "gold"}
)
def kpi_regional_energy_summary():
    # Read fact_readings
    readings = dlt.read("smart_grid_project.silver_schema.fact_readings")
    
    # Get customer service types
    customers = dlt.read("smart_grid_project.silver_schema.dim_customer").filter("is_current = true").select(
        "account_id",
        "service_type"
    )
    
    # Join to get service type
    readings = readings.join(customers, "account_id", "inner")
    
    # Aggregate by region and service type
    regional = readings.groupBy("region", "state", "service_type", "year", "month").agg(
        count("*").alias("total_readings"),
        countDistinct("account_id").alias("unique_customers"),
        sum("kwh").alias("total_kwh"),
        avg("kwh").alias("avg_kwh"),
        avg("temp").alias("avg_temp"),
        avg("voltage").alias("avg_voltage")
    )
    
    # Calculate percentages
    window = Window.partitionBy("region", "year", "month")
    regional = regional.withColumn(
        "pct_of_regional_consumption",
        round(
            col("total_kwh") / sum("total_kwh").over(window) * 100,
            2
        )
    )
    
    # Add month name
    regional = regional.withColumn(
        "month_name",
        date_format(to_date(concat_ws("-", col("year"), col("month"), lit("01"))), "MMMM")
    )
    
    return regional.select(
        "region",
        "state",
        "service_type",
        "year",
        "month",
        "month_name",
        "unique_customers",
        "total_readings",
        "total_kwh",
        "avg_kwh",
        "avg_temp",
        "avg_voltage",
        "pct_of_regional_consumption"
    ).orderBy("region", "year", "month", desc("total_kwh"))