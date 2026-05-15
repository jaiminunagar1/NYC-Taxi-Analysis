# Databricks notebook source
# MAGIC %md
# MAGIC # FHV (For-Hire Vehicle) - Bronze to Silver Transformation
# MAGIC
# MAGIC ## Objectives
# MAGIC * Transform Bronze FHV data into Silver layer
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

bronze_df = spark.table("nyctaxi.bronze.bronze_fhv_trip")
print(f"Bronze records: {bronze_df.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply Transformations

# COMMAND ----------

silver_df = (
    bronze_df
    # Standardize column names to snake_case
    .withColumnRenamed("PUlocationID", "pu_location_id")
    .withColumnRenamed("DOlocationID", "do_location_id")
    .withColumnRenamed("SR_Flag", "sr_flag")
    .withColumnRenamed("Affiliated_base_number", "affiliated_base_number")
    .withColumnRenamed("dropOff_datetime", "dropoff_datetime")
    
    # Apply data quality filters
    .filter(F.col("pickup_datetime") <= F.col("dropoff_datetime"))
    
    # Add derived columns
    .withColumn("pickup_date", F.to_date(F.col("pickup_datetime")))
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_system", F.lit("nyc_taxi"))
    
    # Cast data types for consistency
    .withColumn("pu_location_id", F.col("pu_location_id").cast(IntegerType()))
    .withColumn("do_location_id", F.col("do_location_id").cast(IntegerType()))
    .withColumn("sr_flag", F.col("sr_flag").cast(IntegerType()))
    
    # Select final columns
    .select(
        "dispatching_base_num",
        "pickup_datetime",
        "dropoff_datetime",
        "pu_location_id",
        "do_location_id",
        "sr_flag",
        "affiliated_base_number",
        "pickup_date",
        "source_system",
        "ingestion_timestamp"
    )
    
    # Remove duplicates using comprehensive composite key
    # Different dispatching bases = different trips
    # Added sr_flag and affiliated_base_number for stronger uniqueness
    .dropDuplicates([
        "dispatching_base_num",
        "pickup_datetime",
        "dropoff_datetime",
        "pu_location_id",
        "do_location_id",
        "sr_flag",
        "affiliated_base_number"
    ])
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Merge into Silver Table

# COMMAND ----------

silver_table = "nyctaxi.silver.silver_fhv_trip"

if spark.catalog.tableExists(silver_table):
    # Perform MERGE for incremental updates
    delta_table = DeltaTable.forName(spark, silver_table)
    
    (
        delta_table.alias("target")
        .merge(
            silver_df.alias("source"),
            """
            target.dispatching_base_num IS NOT DISTINCT FROM source.dispatching_base_num
            AND target.pickup_datetime IS NOT DISTINCT FROM source.pickup_datetime
            AND target.dropoff_datetime IS NOT DISTINCT FROM source.dropoff_datetime
            AND target.pu_location_id IS NOT DISTINCT FROM source.pu_location_id
            AND target.do_location_id IS NOT DISTINCT FROM source.do_location_id
            AND target.sr_flag IS NOT DISTINCT FROM source.sr_flag
            AND target.affiliated_base_number IS NOT DISTINCT FROM source.affiliated_base_number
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
