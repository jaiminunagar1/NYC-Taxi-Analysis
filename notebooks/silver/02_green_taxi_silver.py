# Databricks notebook source
# MAGIC %md
# MAGIC # Green Taxi - Bronze to Silver Transformation
# MAGIC
# MAGIC ## Objectives
# MAGIC * Transform Bronze Green Taxi data into Silver layer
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

bronze_df = spark.table("nyctaxi.bronze.bronze_green_trip")
print(f"Bronze records: {bronze_df.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply Transformations

# COMMAND ----------

silver_df = (
    bronze_df
    # Standardize column names to snake_case
    .withColumnRenamed("VendorID", "vendor_id")
    .withColumnRenamed("lpep_pickup_datetime", "pickup_datetime")
    .withColumnRenamed("lpep_dropoff_datetime", "dropoff_datetime")
    .withColumnRenamed("RatecodeID", "rate_code_id")
    .withColumnRenamed("PULocationID", "pu_location_id")
    .withColumnRenamed("DOLocationID", "do_location_id")
    
    # Apply data quality filters
    .filter(
        (F.col("trip_distance").isNull() | (F.col("trip_distance") >= 0)) &
        (F.col("fare_amount").isNull() | (F.col("fare_amount") >= 0)) &
        (F.col("pickup_datetime") <= F.col("dropoff_datetime"))
    )
    
    # Add derived columns
    .withColumn("pickup_date", F.to_date(F.col("pickup_datetime")))
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_system", F.lit("nyc_taxi"))
    
    # Cast data types for consistency
    .withColumn("vendor_id", F.col("vendor_id").cast(IntegerType()))
    .withColumn("passenger_count", F.col("passenger_count").cast(IntegerType()))
    .withColumn("rate_code_id", F.col("rate_code_id").cast(IntegerType()))
    .withColumn("pu_location_id", F.col("pu_location_id").cast(IntegerType()))
    .withColumn("do_location_id", F.col("do_location_id").cast(IntegerType()))
    .withColumn("payment_type", F.col("payment_type").cast(IntegerType()))
    .withColumn("trip_type", F.col("trip_type").cast(IntegerType()))
    
    # Select final columns
    .select(
        "vendor_id",
        "pickup_datetime",
        "dropoff_datetime",
        "passenger_count",
        "trip_distance",
        "rate_code_id",
        "store_and_fwd_flag",
        "pu_location_id",
        "do_location_id",
        "payment_type",
        "trip_type",
        "fare_amount",
        "extra",
        "mta_tax",
        "tip_amount",
        "tolls_amount",
        "ehail_fee",
        "improvement_surcharge",
        "total_amount",
        "congestion_surcharge",
        "cbd_congestion_fee",
        "pickup_date",
        "source_system",
        "ingestion_timestamp"
    )
    
    # Remove duplicates using comprehensive composite key
    # Different vendors = different trips, even with same time/location/fare
    .dropDuplicates([
        "vendor_id",
        "pickup_datetime",
        "dropoff_datetime",
        "pu_location_id",
        "do_location_id",
        "passenger_count",
        "trip_distance",
        "fare_amount",
        "total_amount"
    ])
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Merge into Silver Table

# COMMAND ----------

silver_table = "nyctaxi.silver.silver_green_trip"

if spark.catalog.tableExists(silver_table):
    # Perform MERGE for incremental updates
    delta_table = DeltaTable.forName(spark, silver_table)
    
    (
        delta_table.alias("target")
        .merge(
            silver_df.alias("source"),
            """
            target.vendor_id IS NOT DISTINCT FROM source.vendor_id
            AND target.pickup_datetime IS NOT DISTINCT FROM source.pickup_datetime
            AND target.dropoff_datetime IS NOT DISTINCT FROM source.dropoff_datetime
            AND target.pu_location_id IS NOT DISTINCT FROM source.pu_location_id
            AND target.do_location_id IS NOT DISTINCT FROM source.do_location_id
            AND target.passenger_count IS NOT DISTINCT FROM source.passenger_count
            AND target.trip_distance IS NOT DISTINCT FROM source.trip_distance
            AND target.fare_amount IS NOT DISTINCT FROM source.fare_amount
            AND target.total_amount IS NOT DISTINCT FROM source.total_amount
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
