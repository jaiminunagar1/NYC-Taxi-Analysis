# Databricks notebook source
# MAGIC %md
# MAGIC # HVFHS (High Volume For-Hire Vehicle Services) - Bronze to Silver Transformation
# MAGIC
# MAGIC ## Objectives
# MAGIC * Transform Bronze HVFHS data into Silver layer
# MAGIC * Apply data quality checks and standardization
# MAGIC * Implement incremental merge logic
# MAGIC * Partition by pickup_date for optimized queries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Bronze Data

# COMMAND ----------

bronze_df = spark.table("nyctaxi.bronze.bronze_fhvhv_trip")
print(f"Bronze records: {bronze_df.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply Transformations

# COMMAND ----------

silver_df = (
    bronze_df
    # Standardize column names to snake_case
    .withColumnRenamed("PULocationID", "pu_location_id")
    .withColumnRenamed("DOLocationID", "do_location_id")
    
    # Apply data quality filters
    .filter(
        (F.col("trip_miles").isNull() | (F.col("trip_miles") >= 0)) &
        (F.col("base_passenger_fare").isNull() | (F.col("base_passenger_fare") >= 0)) &
        (F.col("pickup_datetime") <= F.col("dropoff_datetime"))
    )
    
    # Add derived columns
    .withColumn("pickup_date", F.to_date(F.col("pickup_datetime")))
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_system", F.lit("nyc_taxi"))
    
    # Cast data types for consistency
    .withColumn("pu_location_id", F.col("pu_location_id").cast(IntegerType()))
    .withColumn("do_location_id", F.col("do_location_id").cast(IntegerType()))
    .withColumn("trip_time", F.col("trip_time").cast(IntegerType()))
    
    # Select final columns
    .select(
        "hvfhs_license_num",
        "dispatching_base_num",
        "originating_base_num",
        "request_datetime",
        "on_scene_datetime",
        "pickup_datetime",
        "dropoff_datetime",
        "pu_location_id",
        "do_location_id",
        "trip_miles",
        "trip_time",
        "base_passenger_fare",
        "tolls",
        "bcf",
        "sales_tax",
        "congestion_surcharge",
        "airport_fee",
        "tips",
        "driver_pay",
        "shared_request_flag",
        "shared_match_flag",
        "access_a_ride_flag",
        "wav_request_flag",
        "wav_match_flag",
        "cbd_congestion_fee",
        "pickup_date",
        "source_system",
        "ingestion_timestamp"
    )
    
    # Remove duplicates using comprehensive composite key
    # Different licenses/bases = different trips
    # Added trip_miles, base_passenger_fare, and driver_pay for stronger uniqueness
    .dropDuplicates([
        "hvfhs_license_num",
        "dispatching_base_num",
        "pickup_datetime",
        "dropoff_datetime",
        "pu_location_id",
        "do_location_id",
        "trip_miles",
        "base_passenger_fare",
        "driver_pay"
    ])
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Merge into Silver Table

# COMMAND ----------

silver_table = "nyctaxi.silver.silver_hvfhs_trip"

if spark.catalog.tableExists(silver_table):
    # Perform MERGE for incremental updates
    delta_table = DeltaTable.forName(spark, silver_table)
    
    (
        delta_table.alias("target")
        .merge(
            silver_df.alias("source"),
            """
            target.hvfhs_license_num IS NOT DISTINCT FROM source.hvfhs_license_num
            AND target.dispatching_base_num IS NOT DISTINCT FROM source.dispatching_base_num
            AND target.pickup_datetime IS NOT DISTINCT FROM source.pickup_datetime
            AND target.dropoff_datetime IS NOT DISTINCT FROM source.dropoff_datetime
            AND target.pu_location_id IS NOT DISTINCT FROM source.pu_location_id
            AND target.do_location_id IS NOT DISTINCT FROM source.do_location_id
            AND target.trip_miles IS NOT DISTINCT FROM source.trip_miles
            AND target.base_passenger_fare IS NOT DISTINCT FROM source.base_passenger_fare
            AND target.driver_pay IS NOT DISTINCT FROM source.driver_pay
            """
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    
    print(f"✓ Merged data into {silver_table}")
else:
    # Create table
    (
        silver_df.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("pickup_date")
        .option("overwriteSchema", "true")
        .saveAsTable(silver_table)
    )
    
    print(f"✓ Created {silver_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Results

# COMMAND ----------

silver_count = spark.table(silver_table).count()
print(f"Silver records: {silver_count:,}")

# COMMAND ----------

display(spark.sql(f"""
    SELECT 
        COUNT(*) as total_records,
        MIN(pickup_date) as earliest_date,
        MAX(pickup_date) as latest_date,
        COUNT(DISTINCT pickup_date) as distinct_dates
    FROM {silver_table}
"""))
