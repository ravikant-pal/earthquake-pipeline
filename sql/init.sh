#!/bin/bash
set -e

echo ">>> Creating earthquakes database..."
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-SQL
    CREATE DATABASE earthquakes;
SQL

echo ">>> Creating earthquakes_raw (partitioned)..."
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "earthquakes" \
    -f /sql/create_raw.sql

echo ">>> Creating earthquakes_analytical + view + procedure..."
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "earthquakes" \
    -f /sql/create_analytical.sql

echo ">>> Schema ready."