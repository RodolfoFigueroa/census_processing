#!/usr/bin/env bash
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    \getenv census_db POSTGRES_CENSUS_DB
    \getenv census_owner POSTGRES_CENSUS_USER
    \getenv census_password POSTGRES_CENSUS_PASSWORD
    \getenv census_reader POSTGRES_CENSUS_READER_USER
    \getenv reader_password POSTGRES_CENSUS_READER_PASSWORD
    CREATE USER :"census_owner" WITH PASSWORD :'census_password';
    CREATE DATABASE :"census_db" OWNER :"census_owner";
    CREATE USER :"census_reader" WITH PASSWORD :'reader_password';
    GRANT CONNECT ON DATABASE :"census_db" TO :"census_reader";

    CREATE USER $POSTGRES_DAGSTER_USER WITH PASSWORD '$POSTGRES_DAGSTER_PASSWORD';
    CREATE DATABASE $POSTGRES_DAGSTER_DB OWNER $POSTGRES_DAGSTER_USER;
EOSQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_CENSUS_DB" <<-'EOSQL'
    \getenv census_owner POSTGRES_CENSUS_USER
    \getenv census_reader POSTGRES_CENSUS_READER_USER
    CREATE EXTENSION postgis;

    GRANT USAGE ON SCHEMA public TO :"census_reader";
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO :"census_reader";
    GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO :"census_reader";

    -- Census loaders and dbt create schemas and relations as the census owner.
    ALTER DEFAULT PRIVILEGES FOR ROLE :"census_owner" GRANT USAGE ON SCHEMAS TO :"census_reader";
    ALTER DEFAULT PRIVILEGES FOR ROLE :"census_owner" GRANT SELECT ON TABLES TO :"census_reader";
    ALTER DEFAULT PRIVILEGES FOR ROLE :"census_owner" GRANT SELECT ON SEQUENCES TO :"census_reader";
EOSQL
