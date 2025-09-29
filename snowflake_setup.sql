-- Minimal Snowflake setup (run in Worksheets)
-- Adjust ROLE/WAREHOUSE names as needed.

-- 1) Create a dedicated role (optional, good practice)
CREATE ROLE IF NOT EXISTS DEPUTY_ETL_ROLE;

-- 2) Create a warehouse
CREATE WAREHOUSE IF NOT EXISTS WH_ETL
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

-- 3) Create database & schema
CREATE DATABASE IF NOT EXISTS DEPUTY_DB;
CREATE SCHEMA IF NOT EXISTS DEPUTY_DB.RAW;

-- 4) Grant minimal privileges (adjust to your org's policy)
GRANT USAGE ON WAREHOUSE WH_ETL TO ROLE DEPUTY_ETL_ROLE;
GRANT USAGE ON DATABASE DEPUTY_DB TO ROLE DEPUTY_ETL_ROLE;
GRANT USAGE ON SCHEMA DEPUTY_DB.RAW TO ROLE DEPUTY_ETL_ROLE;
GRANT CREATE TABLE ON SCHEMA DEPUTY_DB.RAW TO ROLE DEPUTY_ETL_ROLE;

-- 5) Create a normalized TIMESHEETS table (feel free to extend)
CREATE TABLE IF NOT EXISTS DEPUTY_DB.RAW.TIMESHEETS_REPORT (
  PAYROLL_ID           NUMBER,
  DISPLAY_NAME         STRING,
  TIMESHEET_DATE       DATE,
  START_TIME           TIME,          -- Timesheet Start Time
  END_TIME             TIME,          -- Timesheet End Time
  TOTAL_HOURS          NUMBER(10,2),  -- Timesheet Total Time 
  AREA_NAME            STRING,
  LOCATION_NAME        STRING,
  DISCARDED            BOOLEAN,
  IS_LEAVE             BOOLEAN,
  TIME_APPROVED        TIMESTAMP_TZ,
  FIRST_NAME           STRING,
  LAST_NAME            STRING,
  EMAIL                STRING,
  -- للاحتفاظ بالـ JSON الأصلي
  SOURCE_RAW           VARIANT
);
