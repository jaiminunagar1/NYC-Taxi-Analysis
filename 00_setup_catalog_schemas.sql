-- ============================================================================
-- NYC Taxi Lakehouse - Catalog and Schema Setup
-- ============================================================================
-- Purpose: Initialize the NYCtaxi catalog and create bronze, silver, gold schemas
-- Enterprise Architecture: Separate schemas for data quality layers
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Step 1: Create NYCtaxi Catalog
-- ----------------------------------------------------------------------------
CREATE CATALOG IF NOT EXISTS NYCtaxi
COMMENT 'Enterprise NYC Taxi Lakehouse - Contains bronze (raw), silver (cleansed), and gold (aggregated) data layers';

-- Verify catalog creation
DESCRIBE CATALOG NYCtaxi;

-- ----------------------------------------------------------------------------
-- Step 2: Create Bronze Schema (Raw Ingestion Layer)
-- ----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS NYCtaxi.bronze
COMMENT 'Bronze Layer - Raw ingestion from source systems with minimal transformations. Contains Auto Loader checkpoint data and raw trip records from all taxi types.';

-- Set bronze schema properties
ALTER SCHEMA NYCtaxi.bronze SET DBPROPERTIES (
  'layer' = 'bronze',
  'purpose' = 'raw_ingestion',
  'data_quality' = 'unvalidated',
  'owner_team' = 'data_engineering',
  'created_date' = '2025-01-01'
);

-- ----------------------------------------------------------------------------
-- Step 3: Create Silver Schema (Cleansed & Conformed Layer)
-- ----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS NYCtaxi.silver
COMMENT 'Silver Layer - Cleansed, validated, and conformed data. Business logic applied, data quality rules enforced.';

-- Set silver schema properties
ALTER SCHEMA NYCtaxi.silver SET DBPROPERTIES (
  'layer' = 'silver',
  'purpose' = 'cleansed_conformed',
  'data_quality' = 'validated',
  'owner_team' = 'data_engineering',
  'created_date' = '2025-01-01'
);

-- ----------------------------------------------------------------------------
-- Step 4: Create Gold Schema (Business Aggregates Layer)
-- ----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS NYCtaxi.gold
COMMENT 'Gold Layer - Business-level aggregates, metrics, and analytics-ready datasets for reporting and ML.';

-- Set gold schema properties
ALTER SCHEMA NYCtaxi.gold SET DBPROPERTIES (
  'layer' = 'gold',
  'purpose' = 'business_aggregates',
  'data_quality' = 'production_ready',
  'owner_team' = 'analytics',
  'created_date' = '2025-01-01'
);

-- ----------------------------------------------------------------------------
-- Step 5: Verification Queries
-- ----------------------------------------------------------------------------

-- Show all schemas in NYCtaxi catalog
SHOW SCHEMAS IN NYCtaxi;

-- Verify schema details
DESCRIBE SCHEMA EXTENDED NYCtaxi.bronze;
DESCRIBE SCHEMA EXTENDED NYCtaxi.silver;
DESCRIBE SCHEMA EXTENDED NYCtaxi.gold;

-- ----------------------------------------------------------------------------
-- Step 6: Set Default Catalog (Optional - for convenience)
-- ----------------------------------------------------------------------------
USE CATALOG NYCtaxi;
USE SCHEMA bronze;

-- Show current context
SELECT current_catalog(), current_schema();

-- ============================================================================
-- Setup Complete
-- ============================================================================
-- Next Steps:
-- 1. Run the bronze ingestion notebook: 01_bronze_ingestion_master
-- 2. Monitor Auto Loader checkpoint locations
-- 3. Verify Delta table creation in bronze schema
-- ============================================================================
