#!/bin/bash

echo "Initializing ClickHouse tables..."

until clickhouse-client --host localhost --query "SELECT 1" &> /dev/null; do
    echo "Waiting for ClickHouse to be ready..."
    sleep 2
done

echo "ClickHouse is ready. Creating tables..."

clickhouse-client --host localhost --multiquery < /scripts/ddl_optimized.sql

echo "Tables created successfully!"
echo ""
echo "Listing tables:"
clickhouse-client --host localhost --query "SHOW TABLES FROM transactions"
