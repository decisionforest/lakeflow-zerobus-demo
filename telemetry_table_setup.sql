CREATE OR REPLACE TABLE unity.defaultz.telemetry_raw (
    device_id STRING,
    device_type STRING,
    timestamp TIMESTAMP,
    temperature_celsius DOUBLE,
    cpu_percent DOUBLE,
    memory_mb INT,
    vibration_level DOUBLE,
    power_consumption_watts DOUBLE,
    disk_usage_percent DOUBLE,
    network_errors INT,
    status STRING,
    error_code STRING,
    uptime_hours INT,
    production_count INT
)