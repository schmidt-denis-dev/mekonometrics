-- Bootstrap core DWH schemas on first PostgreSQL initialization.
-- Tables inside `raw` are auto-created per connector by ingestion/core/loader.py.
-- `staging` and `marts` are reserved for downstream dbt Core transformations.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;
