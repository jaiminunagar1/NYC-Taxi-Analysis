# NYC Taxi Silver Layer Transformation

## Overview
This folder contains notebooks for transforming NYC Taxi data from Bronze to Silver layer in the Databricks lakehouse.

## Silver Layer Tables
All tables are stored in the `nyctaxi.silver` schema with the following structure:

### 1. silver_yellow_trip
* **Records**: 56.9M
* **Date Range**: 2007-12-05 to 2026-04-01
* **Partitioned By**: pickup_date
* **Key Columns**: vendor_id, pickup_datetime, dropoff_datetime, pu_location_id, do_location_id, fare_amount

### 2. silver_green_trip
* **Records**: 709K
* **Date Range**: 2008-12-31 to 2026-03-31
* **Partitioned By**: pickup_date
* **Key Columns**: vendor_id, pickup_datetime, dropoff_datetime, pu_location_id, do_location_id, fare_amount, trip_type

### 3. silver_fhv_trip
* **Records**: 28.9M
* **Date Range**: 2025-01-01 to 2026-02-28
* **Partitioned By**: pickup_date
* **Key Columns**: dispatching_base_num, pickup_datetime, dropoff_datetime, pu_location_id, do_location_id

### 4. silver_hvfhs_trip
* **Records**: 306.4M
* **Date Range**: 2025-01-01 to 2026-03-31
* **Partitioned By**: pickup_date
* **Key Columns**: hvfhs_license_num, dispatching_base_num, pickup_datetime, dropoff_datetime, pu_location_id, do_location_id

## Transformation Notebooks

### 01_yellow_taxi_silver.py
Transforms Yellow Taxi data with:
* Standardized column names (snake_case)
* Data quality filters (distance >= 0, fare >= 0, pickup <= dropoff)
* Derived columns (pickup_date, ingestion_timestamp, source_system)
* Incremental MERGE logic for updates

### 02_green_taxi_silver.py
Transforms Green Taxi data with:
* Same transformations as Yellow Taxi
* Additional trip_type column
* ehail_fee column support

### 03_fhv_silver.py
Transforms FHV (For-Hire Vehicle) data with:
* Standardized dispatching and location fields
* SR_Flag and affiliated_base_number tracking
* Simplified schema (no fare details)

### 04_hvfhs_silver.py
Transforms HVFHS (High Volume For-Hire Vehicle) data with:
* Request, on-scene, pickup, and dropoff timestamps
* Comprehensive fare breakdown (base_passenger_fare, tolls, bcf, sales_tax, tips, driver_pay)
* Service flags (shared_request_flag, shared_match_flag, access_a_ride_flag, wav_request_flag, wav_match_flag)

## Data Quality Rules Applied

### All Datasets
* `pickup_datetime <= dropoff_datetime`
* Duplicate removal based on key fields
* NULL-safe comparisons
* snake_case column naming convention
* Added: pickup_date (DATE), ingestion_timestamp (TIMESTAMP), source_system (STRING)

### Taxi Datasets (Yellow & Green)
* `trip_distance >= 0` (NULL allowed)
* `fare_amount >= 0` (NULL allowed)
* Standardized location IDs (pu_location_id, do_location_id)

### HVFHS Dataset
* `trip_miles >= 0` (NULL allowed)
* `base_passenger_fare >= 0` (NULL allowed)

## Incremental Update Pattern

Each notebook implements MERGE logic with **NULL-safe comparisons** to prevent duplicate insertions:

```python
if spark.catalog.tableExists(silver_table):
    delta_table = DeltaTable.forName(spark, silver_table)
    
    (
        delta_table.alias("target")
        .merge(
            silver_df.alias("source"),
            """
            target.field1 IS NOT DISTINCT FROM source.field1
            AND target.field2 IS NOT DISTINCT FROM source.field2
            AND target.field3 IS NOT DISTINCT FROM source.field3
            ...
            """
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    silver_df.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("pickup_date")
        .saveAsTable(silver_table)
```

This ensures:
* Only new records are inserted
* Existing records are updated if changed
* No duplicate processing
* NULL values handled correctly in match conditions
* Efficient incremental loads

## Critical Issue: NULL Handling in MERGE Conditions

### Problem Discovery
During initial implementation, we discovered **massive duplicate accumulation** after multiple runs:
* Yellow Taxi: Bronze 59.8M → Silver 69.5M (+16%)
* FHV: Bronze 28.9M → Silver 57.8M (+100%!)
* Green Taxi: Bronze 757K → Silver 776K
* HVFHS: Bronze 306.4M → Silver 306.4M

### Root Cause
The original MERGE conditions used standard `=` operators:
```sql
target.passenger_count = source.passenger_count
AND target.trip_distance = source.trip_distance
```

**Critical flaw**: In SQL, `NULL = NULL` evaluates to `NULL` (not `TRUE`!).

Records with NULL values in composite key fields (passenger_count, trip_distance, total_amount, sr_flag, affiliated_base_number) did NOT match existing records and were re-inserted as duplicates on every run.

### Solution: IS NOT DISTINCT FROM
Replaced all MERGE conditions with NULL-safe comparisons:
```sql
target.passenger_count IS NOT DISTINCT FROM source.passenger_count
AND target.trip_distance IS NOT DISTINCT FROM source.trip_distance
```

**Why this works**: `IS NOT DISTINCT FROM` treats NULL values as equal:
* `NULL IS NOT DISTINCT FROM NULL` → `TRUE` ✓
* `5 IS NOT DISTINCT FROM 5` → `TRUE` ✓
* `NULL IS NOT DISTINCT FROM 5` → `FALSE` ✓

### Results After Fix
After truncating silver tables and rebuilding with NULL-safe MERGE:
* Yellow Taxi: 56.9M records (-4.91%, removed 2.9M duplicates)
* Green Taxi: 709K records (-6.29%, removed 47K duplicates)
* FHV: 28.9M records (-0.11%, removed 32K duplicates)
* HVFHS: 306.4M records (-0.02%, removed 65K duplicates)

**All silver record counts are now LESS than bronze**, confirming correct deduplication.

### Composite Key Strategy
Each dataset uses a comprehensive composite key for deduplication:

**Yellow/Green Taxi (9 fields)**:
* vendor_id, pickup_datetime, dropoff_datetime, pu_location_id, do_location_id
* passenger_count, trip_distance, fare_amount, total_amount

**FHV (7 fields)**:
* dispatching_base_num, pickup_datetime, dropoff_datetime, pu_location_id, do_location_id
* sr_flag, affiliated_base_number

**HVFHS (9 fields)**:
* hvfhs_license_num, dispatching_base_num, pickup_datetime, dropoff_datetime
* pu_location_id, do_location_id, trip_miles, base_passenger_fare, driver_pay

### Lessons Learned

1. **NULL Handling is Critical**: Always use NULL-safe comparisons (`IS NOT DISTINCT FROM`) in MERGE conditions when key fields can contain NULLs.

2. **Verify Silver ≤ Bronze**: After transformations, silver record counts should NEVER exceed bronze counts. This is a key validation metric.

3. **Test with Multiple Runs**: Run MERGE operations 2-3 times on the same data to verify idempotency. Record counts should remain stable.

4. **Composite Keys Must Be Comprehensive**: Use enough fields to ensure true uniqueness. Different vendors/drivers with identical time/location/fare are DIFFERENT trips.

5. **Document NULL Behavior**: Explicitly document which fields allow NULLs and how they're handled in deduplication and MERGE logic.

## Running the Notebooks

### Option 1: Run All Transformations
```python
# Run in order
%run ./01_yellow_taxi_silver
%run ./02_green_taxi_silver
%run ./03_fhv_silver
%run ./04_hvfhs_silver
```

### Option 2: Run Individual Notebooks
Open each notebook in Databricks and execute all cells.

### Option 3: Schedule as Jobs
Use Databricks Jobs to schedule periodic runs (e.g., daily at 2 AM) for incremental updates.

## Verification Queries

```sql
-- Check all silver tables
SELECT 
    'silver_yellow_trip' as table_name, 
    COUNT(*) as records, 
    MIN(pickup_date) as min_date, 
    MAX(pickup_date) as max_date
FROM nyctaxi.silver.silver_yellow_trip
UNION ALL
SELECT 'silver_green_trip', COUNT(*), MIN(pickup_date), MAX(pickup_date)
FROM nyctaxi.silver.silver_green_trip
UNION ALL
SELECT 'silver_fhv_trip', COUNT(*), MIN(pickup_date), MAX(pickup_date)
FROM nyctaxi.silver.silver_fhv_trip
UNION ALL
SELECT 'silver_hvfhs_trip', COUNT(*), MIN(pickup_date), MAX(pickup_date)
FROM nyctaxi.silver.silver_hvfhs_trip;
```

```sql
-- Sample data from Yellow Taxi
SELECT * FROM nyctaxi.silver.silver_yellow_trip 
WHERE pickup_date = '2026-03-01' 
LIMIT 10;
```

```sql
-- Verify no duplicates (all counts should be 1)
SELECT 
    vendor_id, pickup_datetime, dropoff_datetime, 
    pu_location_id, do_location_id,
    COUNT(*) as duplicate_count
FROM nyctaxi.silver.silver_yellow_trip
GROUP BY vendor_id, pickup_datetime, dropoff_datetime, pu_location_id, do_location_id
HAVING COUNT(*) > 1
LIMIT 10;
```

## Next Steps
* Create Gold layer aggregations for analytics
* Build dashboards using Silver tables
* Implement data quality monitoring
* Set up alerts for data anomalies
