# NYC Taxi Lakehouse - Bronze Layer Architecture

## 🏗️ Enterprise Architecture Overview

This solution implements a **medallion architecture** (Bronze → Silver → Gold) for NYC Taxi data using **Delta Lake** and **Databricks Lakehouse** best practices.

```
┌─────────────────────────────────────────────────────────────────────┐
│                    NYC Taxi Lakehouse Architecture                  │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  📁 OneDrive Source (Parquet Files)                                │
│  └─ fhvhv_tripdata_2025-01.parquet → fhvhv_tripdata_2026-03.parquet│
│  └─ fhv_tripdata_2025-01.parquet → fhv_tripdata_2026-03.parquet    │
│  └─ green_tripdata_2025-01.parquet → green_tripdata_2026-03.parquet│
│  └─ yellow_tripdata_2025-01.parquet → yellow_tripdata_2026-03.parquet│
│                          ⬇️                                         │
│  🔄 Auto Loader (Incremental Ingestion)                            │
│     ├─ Schema Evolution Support                                    │
│     ├─ Checkpoint Management                                       │
│     └─ Exactly-once Processing                                     │
│                          ⬇️                                         │
│  🥉 BRONZE LAYER (NYCtaxi.bronze)                                  │
│     ├─ bronze_fhvhv_trip  ⚡ Partitioned by year/month            │
│     ├─ bronze_fhv_trip    ⚡ Partitioned by year/month            │
│     ├─ bronze_green_trip  ⚡ Partitioned by year/month            │
│     └─ bronze_yellow_trip ⚡ Partitioned by year/month            │
│                          ⬇️                                         │
│  🥈 SILVER LAYER (NYCtaxi.silver) - Future                         │
│     └─ Cleansed, validated, business logic applied                 │
│                          ⬇️                                         │
│  🥇 GOLD LAYER (NYCtaxi.gold) - Future                             │
│     └─ Aggregated metrics, analytics-ready datasets                │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 📁 Project Structure

```
NYC-Taxi-Analysis/
├── 00_setup_catalog_schemas.sql      # Catalog and schema setup
├── README.md                          # This documentation
└── notebooks/
    └── bronze/
        └── 01_bronze_ingestion_master.ipynb   # Parameterized bronze ingestion
```

---

## 🎯 Bronze Layer Responsibilities

The Bronze layer serves as the **raw ingestion zone** with the following responsibilities:

✅ **Ingest raw data** from source systems with minimal transformations  
✅ **Preserve source data fidelity** - store data as-is from source  
✅ **Add ingestion metadata** for lineage and troubleshooting  
✅ **Support incremental ingestion** using Auto Loader  
✅ **Enable schema evolution** to handle source schema changes  
✅ **Partition data** for efficient querying  
✅ **Store in Delta format** for ACID transactions and time travel  

❌ **No business transformations** - keep it raw  
❌ **No data quality rules** - validation happens in Silver layer  
❌ **No aggregations** - business logic belongs in Silver/Gold  

---

## 🚀 Implementation Steps

### Step 1: Set Up Catalog and Schemas

Run the SQL script to create the catalog and schemas:

```sql
-- Execute this file: 00_setup_catalog_schemas.sql
-- This creates:
-- - NYCtaxi catalog
-- - bronze, silver, gold schemas
```

You can run this from:
* **Databricks SQL Editor**: Copy/paste and execute
* **Notebook SQL cell**: Use `%sql` magic command
* **CLI**: `databricks sql execute --file 00_setup_catalog_schemas.sql`

### Step 2: Configure OneDrive Source Path

Before running the bronze ingestion, you need to provide the path to your OneDrive data.

#### **Option A: Mount OneDrive to DBFS** (Recommended)

If your OneDrive folder is mounted to DBFS:

```python
# Mount point example
source_base_path = "/mnt/onedrive/nyctaxi/"
checkpoint_base_path = "/mnt/checkpoints/nyctaxi/bronze/"
```

#### **Option B: Use Cloud Storage Path**

If files are synced to Azure Blob Storage or AWS S3:

```python
# Azure example
source_base_path = "abfss://container@storageaccount.dfs.core.windows.net/nyctaxi/"

# AWS example
source_base_path = "s3://your-bucket/nyctaxi/"
```

#### **Option C: Direct DBFS Path**

If files are uploaded directly to DBFS:

```python
source_base_path = "/FileStore/nyctaxi/"
checkpoint_base_path = "/FileStore/checkpoints/nyctaxi/bronze/"
```

### Step 3: Run Bronze Ingestion Notebook

The notebook `01_bronze_ingestion_master.ipynb` is **parameterized** and can be run for each taxi type.

#### **Interactive Run** (From Notebook UI):

1. Open: `notebooks/bronze/01_bronze_ingestion_master`
2. Set widget parameters:
   * `taxi_type`: yellow
   * `source_base_path`: /mnt/onedrive/nyctaxi/
   * `checkpoint_base_path`: /mnt/checkpoints/nyctaxi/bronze/
3. Click "Run All"

#### **Programmatic Run** (From Another Notebook):

```python
# Run for Yellow taxi
dbutils.notebook.run(
    "/Users/jaiminunagar@gmail.com/NYC-Taxi-Analysis/notebooks/bronze/01_bronze_ingestion_master",
    timeout_seconds=3600,
    arguments={
        "taxi_type": "yellow",
        "source_base_path": "/mnt/onedrive/nyctaxi/",
        "checkpoint_base_path": "/mnt/checkpoints/nyctaxi/bronze/"
    }
)

# Run for Green taxi
dbutils.notebook.run(
    "/Users/jaiminunagar@gmail.com/NYC-Taxi-Analysis/notebooks/bronze/01_bronze_ingestion_master",
    timeout_seconds=3600,
    arguments={
        "taxi_type": "green",
        "source_base_path": "/mnt/onedrive/nyctaxi/",
        "checkpoint_base_path": "/mnt/checkpoints/nyctaxi/bronze/"
    }
)

# Repeat for fhv and fhvhv...
```

---

## 🔄 Databricks Workflow Configuration

For **production-grade automation**, create a **Databricks Workflow** (Job) that orchestrates all 4 bronze ingestion tasks in parallel.

### Workflow JSON Configuration

```json
{
  "name": "NYC_Taxi_Bronze_Ingestion",
  "tasks": [
    {
      "task_key": "ingest_yellow",
      "notebook_task": {
        "notebook_path": "/Users/jaiminunagar@gmail.com/NYC-Taxi-Analysis/notebooks/bronze/01_bronze_ingestion_master",
        "base_parameters": {
          "taxi_type": "yellow",
          "source_base_path": "/mnt/onedrive/nyctaxi/",
          "checkpoint_base_path": "/mnt/checkpoints/nyctaxi/bronze/"
        }
      },
      "new_cluster": {
        "spark_version": "15.4.x-scala2.12",
        "node_type_id": "Standard_DS3_v2",
        "num_workers": 2
      }
    },
    {
      "task_key": "ingest_green",
      "notebook_task": {
        "notebook_path": "/Users/jaiminunagar@gmail.com/NYC-Taxi-Analysis/notebooks/bronze/01_bronze_ingestion_master",
        "base_parameters": {
          "taxi_type": "green",
          "source_base_path": "/mnt/onedrive/nyctaxi/",
          "checkpoint_base_path": "/mnt/checkpoints/nyctaxi/bronze/"
        }
      },
      "new_cluster": {
        "spark_version": "15.4.x-scala2.12",
        "node_type_id": "Standard_DS3_v2",
        "num_workers": 2
      }
    },
    {
      "task_key": "ingest_fhv",
      "notebook_task": {
        "notebook_path": "/Users/jaiminunagar@gmail.com/NYC-Taxi-Analysis/notebooks/bronze/01_bronze_ingestion_master",
        "base_parameters": {
          "taxi_type": "fhv",
          "source_base_path": "/mnt/onedrive/nyctaxi/",
          "checkpoint_base_path": "/mnt/checkpoints/nyctaxi/bronze/"
        }
      },
      "new_cluster": {
        "spark_version": "15.4.x-scala2.12",
        "node_type_id": "Standard_DS3_v2",
        "num_workers": 2
      }
    },
    {
      "task_key": "ingest_fhvhv",
      "notebook_task": {
        "notebook_path": "/Users/jaiminunagar@gmail.com/NYC-Taxi-Analysis/notebooks/bronze/01_bronze_ingestion_master",
        "base_parameters": {
          "taxi_type": "fhvhv",
          "source_base_path": "/mnt/onedrive/nyctaxi/",
          "checkpoint_base_path": "/mnt/checkpoints/nyctaxi/bronze/"
        }
      },
      "new_cluster": {
        "spark_version": "15.4.x-scala2.12",
        "node_type_id": "Standard_DS3_v2",
        "num_workers": 2
      }
    }
  ],
  "schedule": {
    "quartz_cron_expression": "0 0 2 * * ?",
    "timezone_id": "America/New_York"
  },
  "max_concurrent_runs": 1,
  "email_notifications": {
    "on_failure": ["your-email@domain.com"]
  }
}
```

### Create Workflow via Databricks UI

1. **Workflows** → **Create Job**
2. Add 4 tasks (one per taxi type)
3. Set each task to use the same notebook with different parameters
4. Configure parallel execution (no dependencies between tasks)
5. Set schedule: Daily at 2 AM ET
6. Save and run

---

## 📊 Bronze Tables Schema

Each bronze table includes:

### Original Columns
* All columns from source Parquet files (schema preserved)

### Metadata Columns (Added by Ingestion)
| Column Name          | Type      | Description                                    |
|---------------------|-----------|------------------------------------------------|
| `source_file_name`  | STRING    | Full path of the source Parquet file          |
| `ingestion_timestamp` | TIMESTAMP | When the record was ingested into bronze       |
| `load_date`         | DATE      | Date of ingestion (for partition pruning)     |
| `taxi_type`         | STRING    | Type of taxi: yellow, green, fhv, fhvhv       |
| `year`              | INT       | Extracted from filename (e.g., 2025)          |
| `month`             | INT       | Extracted from filename (e.g., 01 for January) |

### Partitioning Strategy
* **Partition columns**: `year`, `month`
* **Benefits**:
  * Efficient time-based queries
  * Faster partition pruning
  * Easier data lifecycle management

---

## 🔍 Auto Loader Configuration Details

### Key Features Enabled

1. **Incremental Processing**
   * Auto Loader tracks processed files using checkpoints
   * Only new files are processed on subsequent runs
   * Exactly-once semantics guaranteed

2. **Schema Evolution**
   * `schemaEvolutionMode: addNewColumns`
   * New columns in source files are automatically added
   * Existing columns are preserved
   * No manual schema updates required

3. **Checkpoint Management**
   * Checkpoint location: `{checkpoint_base_path}/{taxi_type}_checkpoint`
   * Stores file tracking metadata
   * Enables fault tolerance and exactly-once processing

4. **Trigger Mode: Available Now**
   * Processes all available files then stops
   * Ideal for scheduled batch processing
   * Alternative: `processingTime='1 hour'` for continuous streaming

### Auto Loader Options

```python
.option("cloudFiles.format", "parquet")
.option("cloudFiles.inferColumnTypes", "true")
.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
.option("cloudFiles.maxFilesPerTrigger", "10")
```

---

## 🛡️ Error Handling and Monitoring

### Built-in Validation

The notebook includes:

1. **Source Path Validation**
   * Checks if source path is accessible
   * Lists matching files before processing
   * Fails fast if path is invalid

2. **Data Quality Checks**
   * Validates year/month extraction
   * Detects NULL values in partition columns
   * Reports file processing counts

3. **Table Statistics**
   * OPTIMIZE after ingestion
   * ANALYZE TABLE for statistics
   * Record counts by partition

### Monitoring Queries

```sql
-- Check record counts by taxi type and partition
SELECT 
    taxi_type,
    year,
    month,
    COUNT(*) as record_count
FROM NYCtaxi.bronze.bronze_yellow_trip
GROUP BY taxi_type, year, month
ORDER BY year DESC, month DESC;

-- Check latest ingestion timestamp
SELECT 
    taxi_type,
    MAX(ingestion_timestamp) as last_ingestion,
    COUNT(DISTINCT source_file_name) as files_processed
FROM NYCtaxi.bronze.bronze_yellow_trip
GROUP BY taxi_type;

-- View table history (Time Travel)
DESCRIBE HISTORY NYCtaxi.bronze.bronze_yellow_trip;
```

---

## 🔧 OneDrive Integration Options

### Option 1: OneDrive to Azure Blob Sync (Recommended)

**Use Case**: Enterprise production environments

**Setup**:
1. Enable OneDrive for Business sync to Azure Blob Storage
2. Use Azure Data Factory or Power Automate for automated sync
3. Access via ADLS Gen2 path

```python
source_base_path = "abfss://nyctaxi@yourstorage.dfs.core.windows.net/"
```

**Pros**:
* ✅ Production-grade reliability
* ✅ High throughput
* ✅ Built-in authentication with Azure AD

### Option 2: Mount OneDrive via DBFS

**Use Case**: Development and testing

**Setup**:
```python
# Mount OneDrive (requires appropriate credentials)
dbutils.fs.mount(
    source = "https://<your-onedrive-url>",
    mount_point = "/mnt/onedrive/nyctaxi",
    extra_configs = {
        "authentication": "OAuth",
        "clientId": "<client-id>",
        "clientSecret": "<client-secret>",
        "tenantId": "<tenant-id>"
    }
)

source_base_path = "/mnt/onedrive/nyctaxi/"
```

### Option 3: Manual Upload to DBFS

**Use Case**: Small-scale testing

**Setup**:
1. Databricks UI → Data → DBFS → Upload files
2. Upload to `/FileStore/nyctaxi/`

```python
source_base_path = "/FileStore/nyctaxi/"
```

**Pros**:
* ✅ Simple for small datasets
* ✅ No external dependencies

**Cons**:
* ❌ Manual process
* ❌ Not scalable

---

## 📈 Performance Best Practices

### 1. Auto Loader File Throttling

```python
.option("cloudFiles.maxFilesPerTrigger", "10")
```
* Processes 10 files per trigger
* Prevents cluster overload
* Adjust based on file sizes

### 2. Delta Lake Optimizations

```python
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
```
* **Optimize Write**: Reduces small file problem
* **Auto Compact**: Merges small files automatically

### 3. Partitioning Strategy

* Partition by `year` and `month`
* Typical query patterns: time-based filters
* Avoid over-partitioning (< 1GB per partition is too small)

### 4. Regular Maintenance

```sql
-- Run weekly
OPTIMIZE NYCtaxi.bronze.bronze_yellow_trip;

-- Run monthly
VACUUM NYCtaxi.bronze.bronze_yellow_trip RETAIN 168 HOURS;
```

---

## 🎓 Next Steps

### Immediate Actions
1. ✅ Run `00_setup_catalog_schemas.sql` to create catalog/schemas
2. ✅ Configure your OneDrive source path
3. ✅ Test run the bronze ingestion notebook for one taxi type
4. ✅ Validate data in bronze tables
5. ✅ Set up Databricks Workflow for all 4 taxi types

### Future Enhancements
* **Silver Layer**: Data cleansing, validation, type casting
* **Gold Layer**: Business aggregates and analytics datasets
* **Data Quality**: Great Expectations or Databricks Quality Monitoring
* **Cost Optimization**: Analyze cluster sizing and autoscaling
* **Security**: Row-level security and column masking in Unity Catalog

---

## 📞 Support and Troubleshooting

### Common Issues

**Issue**: "Path not found" error  
**Solution**: Verify OneDrive path is mounted or accessible

**Issue**: "NULL year/month values"  
**Solution**: Check filename pattern matches `{type}_tripdata_YYYY-MM.parquet`

**Issue**: "Schema mismatch" error  
**Solution**: Enable `mergeSchema: true` and `schemaEvolutionMode: addNewColumns`

### Useful Commands

```python
# List files in source path
display(dbutils.fs.ls("/mnt/onedrive/nyctaxi/"))

# Check checkpoint status
display(dbutils.fs.ls("/mnt/checkpoints/nyctaxi/bronze/yellow_checkpoint/"))

# Read table metadata
spark.sql("DESCRIBE DETAIL NYCtaxi.bronze.bronze_yellow_trip").display()
```

---

## 📝 Version History

* **v1.0** - Initial bronze layer implementation with Auto Loader
* Catalog: NYCtaxi
* Schemas: bronze, silver, gold
* Tables: 4 bronze tables (fhvhv, fhv, green, yellow)
* Features: Auto Loader, schema evolution, partitioning, metadata tracking

---

**Built with ❤️ using Databricks Lakehouse Platform**
