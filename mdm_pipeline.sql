-- =============================================================================
-- Healthcare Facility MDM Pipeline -- Snowflake Schema and Data Load
-- =============================================================================
-- Run sections in order in your Snowflake worksheet.
-- Upload CSV files to MDM_INTERNAL_STAGE before running Section 7.
-- =============================================================================
 
 
-- Section 1: Environment Setup
 
CREATE DATABASE IF NOT EXISTS HEALTHCARE_FACILITY_RECORDS;
USE DATABASE HEALTHCARE_FACILITY_RECORDS;
 
CREATE SCHEMA IF NOT EXISTS RECORDS;
USE SCHEMA RECORDS;
 
CREATE WAREHOUSE IF NOT EXISTS DATA_WAREHOUSE
    WAREHOUSE_SIZE = 'X-SMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE;
 
USE WAREHOUSE DATA_WAREHOUSE;
 
 
-- Section 2: Raw Staging Table
-- Holds all raw provider records as ingested from source systems, pre-mastering.
 
CREATE OR REPLACE TABLE RAW_RECORDS (
    record_id       VARCHAR(50)  PRIMARY KEY,
    npi             VARCHAR(20),
    facility_name   VARCHAR(255),
    facility_type   VARCHAR(100),
    specialty       VARCHAR(100),
    address         VARCHAR(255),
    city            VARCHAR(100),
    state           CHAR(2),
    zip_code        VARCHAR(10),
    phone           VARCHAR(30),
    email           VARCHAR(255),
    source_system   VARCHAR(50),
    active          BOOLEAN,
    created_date    DATE,
    loaded_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
 
 
-- Section 3: Master Golden Record Table
-- One row per unique real-world facility after deduplication and mastering.
 
CREATE OR REPLACE TABLE MASTER_PROVIDERS (
    record_id           VARCHAR(50)  PRIMARY KEY,
    npi                 VARCHAR(20),
    facility_name       VARCHAR(255),
    facility_type       VARCHAR(100),
    specialty           VARCHAR(100),
    address             VARCHAR(255),
    city                VARCHAR(100),
    state               CHAR(2),
    zip_code            VARCHAR(10),
    phone               VARCHAR(30),
    email               VARCHAR(255),
    source_system       VARCHAR(50),
    active              BOOLEAN,
    created_date        DATE,
    cluster_id          VARCHAR(50),
    cluster_size        INT,
    source_systems      VARCHAR(500),
    dq_score            FLOAT,
    is_golden_record    BOOLEAN,
    master_id           VARCHAR(30),
    mastered_at         TIMESTAMP_NTZ,
    associated_products VARCHAR(500),
    loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
 
 
-- Section 4: Data Lineage Table
-- Full audit trail mapping every raw record to its cluster and golden status.
 
CREATE OR REPLACE TABLE DATA_LINEAGE (
    cluster_id      VARCHAR(50),
    record_id       VARCHAR(50)  PRIMARY KEY,
    source_system   VARCHAR(50),
    dq_score        FLOAT,
    is_golden       BOOLEAN,
    loaded_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
 
 
-- Section 5: Product Reference Table
-- J&J product catalog for product-to-site coverage analysis.
-- Populate when associated_products pipeline stage is complete.
 
CREATE OR REPLACE TABLE REF_PRODUCTS (
    product_id          VARCHAR(10)  PRIMARY KEY,
    product_name        VARCHAR(100),
    category            VARCHAR(100),
    therapeutic_area    VARCHAR(100),
    loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
 
 
-- Section 6: File Format and Stage Setup
 
CREATE OR REPLACE FILE FORMAT MDM_CSV_FORMAT
    TYPE = 'CSV'
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    SKIP_HEADER = 1
    NULL_IF = ('NULL', 'null', '', 'None')
    EMPTY_FIELD_AS_NULL = TRUE
    DATE_FORMAT = 'AUTO'
    TIMESTAMP_FORMAT = 'AUTO';
 
-- Internal stage for CSV uploads
-- Upload via Snowflake UI or SnowSQL:
--   PUT file://data/output/golden_records.csv @MDM_INTERNAL_STAGE;
--   PUT file://data/output/lineage_records.csv @MDM_INTERNAL_STAGE;
 
CREATE OR REPLACE STAGE MDM_INTERNAL_STAGE
    FILE_FORMAT = MDM_CSV_FORMAT;
 
 
-- Section 7: Load Staged Files into Tables
 
COPY INTO MASTER_PROVIDERS (
    record_id, npi, facility_name, facility_type, specialty,
    address, city, state, zip_code, phone, email,
    source_system, active, created_date, cluster_id,
    cluster_size, source_systems, dq_score, is_golden_record,
    master_id, mastered_at, associated_products
)
FROM @MDM_INTERNAL_STAGE/golden_records.csv
FILE_FORMAT = MDM_CSV_FORMAT
ON_ERROR = 'CONTINUE';
-- Note: Add FORCE = TRUE; if reloading previously staged files during development.
 
COPY INTO DATA_LINEAGE (
    cluster_id, record_id, source_system, dq_score, is_golden
)
FROM @MDM_INTERNAL_STAGE/lineage_records.csv
FILE_FORMAT = MDM_CSV_FORMAT
ON_ERROR = 'CONTINUE';
  
-- Section 8: Reporting Views
-- Six views providing business intelligence on top of the master data.
 
 
-- View 1: Site density by state
-- Shows how many facilities exist per state. Identifies geographic coverage gaps.
 
CREATE OR REPLACE VIEW SITE_DENSITY_STATE AS
SELECT
    state,
    COUNT(facility_name) AS facility_count
FROM MASTER_PROVIDERS
GROUP BY state
ORDER BY facility_count DESC;
 
 
-- View 2: Site density by city
-- Granular geographic breakdown of facility concentration.
 
CREATE OR REPLACE VIEW SITE_DENSITY_CITY AS
SELECT
    city,
    state,
    COUNT(facility_name) AS facility_count
FROM MASTER_PROVIDERS
GROUP BY city, state
ORDER BY facility_count DESC;
 
 
-- View 3: Data quality by source system
-- Identifies which source systems contribute the cleanest data.
 
CREATE OR REPLACE VIEW QUALITY_BY_SOURCE_SYSTEM AS
SELECT
    source_systems,
    COUNT(record_id)     AS facility_count,
    AVG(dq_score)        AS avg_dq_score,
    MIN(dq_score)        AS min_dq_score,
    MAX(dq_score)        AS max_dq_score
FROM MASTER_PROVIDERS
GROUP BY source_systems
ORDER BY avg_dq_score DESC;
 
 
-- View 4: Product to site coverage
CREATE OR REPLACE VIEW PRODUCT_TO_SITE_COVERAGE AS
SELECT
    facility_name,
    state,
    specialty,
    associated_products,
    CASE 
        WHEN associated_products IS NULL OR associated_products = '[]'
        THEN FALSE 
        ELSE TRUE 
    END AS has_product_coverage
FROM MASTER_PROVIDERS
ORDER BY has_product_coverage ASC;
 
 
-- View 5: Duplicate cluster analysis
-- Surfaces facilities with the most duplicate records across source systems.
-- Higher cluster_size indicates greater data fragmentation for that entity.
 
CREATE OR REPLACE VIEW DUPLICATE_CLUSTER_ANALYSIS AS
SELECT
    facility_name,
    state,
    cluster_id,
    cluster_size,
    source_systems
FROM MASTER_PROVIDERS
WHERE cluster_size > 1
ORDER BY cluster_size DESC;
 
 
-- View 6: Active facility coverage by specialty
-- Shows how many active facilities exist per medical specialty.
-- Supports drug targeting and sales coverage decisions.
 
CREATE OR REPLACE VIEW ACTIVE_FACILITY_COVERAGE_BY_SPECIALTY AS
SELECT
    specialty,
    COUNT(facility_name) AS active_facility_count
FROM MASTER_PROVIDERS
WHERE active = TRUE
GROUP BY specialty
ORDER BY active_facility_count DESC;

