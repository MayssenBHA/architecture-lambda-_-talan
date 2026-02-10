-- =============================================================================
-- ClickHouse Init Script - Creates database and tables for Serving Layer
-- =============================================================================

CREATE DATABASE IF NOT EXISTS flights;

-- ─────────────────────────────────────────────────────────────
-- BATCH LAYER TABLES (Historical 2017 data)
-- ─────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS flights.batch_monthly_kpis (
    YEAR             UInt16,
    MONTH            UInt8,
    total_flights    UInt64,
    total_cancelled  UInt64,
    total_delayed    UInt64,
    avg_arr_delay    Nullable(Float64),
    avg_dep_delay    Nullable(Float64),
    avg_distance     Nullable(Float64),
    avg_air_time     Nullable(Float64),
    cancellation_rate Nullable(Float64),
    delay_rate       Nullable(Float64),
    avg_carrier_delay      Nullable(Float64),
    avg_weather_delay      Nullable(Float64),
    avg_nas_delay          Nullable(Float64),
    avg_security_delay     Nullable(Float64),
    avg_late_aircraft_delay Nullable(Float64)
) ENGINE = ReplacingMergeTree()
ORDER BY (YEAR, MONTH);

CREATE TABLE IF NOT EXISTS flights.batch_airport_kpis (
    YEAR             UInt16,
    MONTH            UInt8,
    ORIGIN           String,
    total_flights    UInt64,
    total_cancelled  UInt64,
    total_delayed    UInt64,
    avg_arr_delay    Nullable(Float64),
    avg_dep_delay    Nullable(Float64),
    cancellation_rate Nullable(Float64),
    delay_rate       Nullable(Float64)
) ENGINE = ReplacingMergeTree()
ORDER BY (YEAR, MONTH, ORIGIN);

CREATE TABLE IF NOT EXISTS flights.batch_carrier_kpis (
    YEAR             UInt16,
    MONTH            UInt8,
    OP_CARRIER       String,
    total_flights    UInt64,
    total_cancelled  UInt64,
    total_delayed    UInt64,
    avg_arr_delay    Nullable(Float64),
    avg_dep_delay    Nullable(Float64),
    cancellation_rate Nullable(Float64),
    delay_rate       Nullable(Float64),
    avg_distance     Nullable(Float64)
) ENGINE = ReplacingMergeTree()
ORDER BY (YEAR, MONTH, OP_CARRIER);

CREATE TABLE IF NOT EXISTS flights.batch_route_kpis (
    YEAR             UInt16,
    MONTH            UInt8,
    ORIGIN           String,
    DEST             String,
    total_flights    UInt64,
    avg_arr_delay    Nullable(Float64),
    avg_air_time     Nullable(Float64),
    avg_distance     Nullable(Float64),
    delay_rate       Nullable(Float64),
    efficiency_pct   Nullable(Float64)
) ENGINE = ReplacingMergeTree()
ORDER BY (YEAR, MONTH, ORIGIN, DEST);

-- ─────────────────────────────────────────────────────────────
-- SPEED LAYER TABLES (Real-Time 2018 data)
-- ─────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS flights.speed_monthly_kpis (
    YEAR             UInt16,
    MONTH            UInt8,
    total_flights    UInt64,
    total_cancelled  UInt64,
    total_delayed    UInt64,
    avg_arr_delay    Nullable(Float64),
    avg_dep_delay    Nullable(Float64),
    avg_distance     Nullable(Float64),
    avg_air_time     Nullable(Float64),
    cancellation_rate Nullable(Float64),
    delay_rate       Nullable(Float64)
) ENGINE = ReplacingMergeTree()
ORDER BY (YEAR, MONTH);

CREATE TABLE IF NOT EXISTS flights.speed_airport_kpis (
    YEAR             UInt16,
    MONTH            UInt8,
    ORIGIN           String,
    total_flights    UInt64,
    total_cancelled  UInt64,
    total_delayed    UInt64,
    avg_arr_delay    Nullable(Float64),
    avg_dep_delay    Nullable(Float64),
    cancellation_rate Nullable(Float64),
    delay_rate       Nullable(Float64)
) ENGINE = ReplacingMergeTree()
ORDER BY (YEAR, MONTH, ORIGIN);

CREATE TABLE IF NOT EXISTS flights.speed_carrier_kpis (
    YEAR             UInt16,
    MONTH            UInt8,
    OP_CARRIER       String,
    total_flights    UInt64,
    total_cancelled  UInt64,
    total_delayed    UInt64,
    avg_arr_delay    Nullable(Float64),
    avg_dep_delay    Nullable(Float64),
    cancellation_rate Nullable(Float64),
    delay_rate       Nullable(Float64),
    avg_distance     Nullable(Float64)
) ENGINE = ReplacingMergeTree()
ORDER BY (YEAR, MONTH, OP_CARRIER);

-- ─────────────────────────────────────────────────────────────
-- MERGED VIEWS (Union batch + speed for the serving layer)
-- ─────────────────────────────────────────────────────────────

CREATE VIEW IF NOT EXISTS flights.merged_monthly_kpis AS
SELECT YEAR, MONTH, total_flights, total_cancelled, total_delayed,
       avg_arr_delay, avg_dep_delay, avg_distance, avg_air_time,
       cancellation_rate, delay_rate, 'batch' AS layer
FROM flights.batch_monthly_kpis
UNION ALL
SELECT YEAR, MONTH, total_flights, total_cancelled, total_delayed,
       avg_arr_delay, avg_dep_delay, avg_distance, avg_air_time,
       cancellation_rate, delay_rate, 'speed' AS layer
FROM flights.speed_monthly_kpis;

CREATE VIEW IF NOT EXISTS flights.merged_airport_kpis AS
SELECT YEAR, MONTH, ORIGIN, total_flights, total_cancelled, total_delayed,
       avg_arr_delay, avg_dep_delay, cancellation_rate, delay_rate, 'batch' AS layer
FROM flights.batch_airport_kpis
UNION ALL
SELECT YEAR, MONTH, ORIGIN, total_flights, total_cancelled, total_delayed,
       avg_arr_delay, avg_dep_delay, cancellation_rate, delay_rate, 'speed' AS layer
FROM flights.speed_airport_kpis;

CREATE VIEW IF NOT EXISTS flights.merged_carrier_kpis AS
SELECT YEAR, MONTH, OP_CARRIER, total_flights, total_cancelled, total_delayed,
       avg_arr_delay, avg_dep_delay, cancellation_rate, delay_rate, avg_distance, 'batch' AS layer
FROM flights.batch_carrier_kpis
UNION ALL
SELECT YEAR, MONTH, OP_CARRIER, total_flights, total_cancelled, total_delayed,
       avg_arr_delay, avg_dep_delay, cancellation_rate, delay_rate, avg_distance, 'speed' AS layer
FROM flights.speed_carrier_kpis;
