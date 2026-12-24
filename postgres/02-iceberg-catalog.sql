-- Iceberg JDBC catalog: a separate database (and owner) from the bank's ledger.
-- Runs automatically on a fresh Postgres volume. Safe to run more than once.

SELECT 'CREATE ROLE iceberg WITH LOGIN PASSWORD ''iceberg_pass'''
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'iceberg')\gexec

SELECT 'CREATE DATABASE iceberg_catalog OWNER iceberg'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'iceberg_catalog')\gexec