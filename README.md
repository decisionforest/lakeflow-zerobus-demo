# Databricks Lakeflow & Zerobus Demo

This repository demonstrates a real-time factory IoT telemetry pipeline using Databricks Zerobus for direct streaming ingestion. 

It includes a complete Lakeflow pipeline for data cleaning, aggregations and alerting.

## Project Structure

```
lakeflow-zerobus-demo/
├── telemetry_generator_zerobus.py  # Zerobus streaming telemetry generator
├── transformations.dbc             # Lakeflow pipeline
├── telemetry_table_setup.sql       # Table creation script
└── generate_proto.sh.template      # Template for proto generation script
```

## Prerequisites

- Python 3.8+
- Databricks workspace with Unity Catalog enabled
- Databricks Personal Access Token (PAT)
- Zerobus access

## Quick Start

1) Install the Zerobus SDK

2) Configure credentials

Create `cloud_config.json` with your values:

```json
{
  "databricks_pat_token": "YOUR_DATABRICKS_PAT_TOKEN",
  "zerobus_endpoint": "YOUR_ZEROBUS_ENDPOINT",
  "workspace_url": "https://YOUR_WORKSPACE.cloud.databricks.com",
  "table_name": "YOUR_CATALOG.YOUR_SCHEMA.YOUR_TABLE_NAME"
}
```

3) Create the Unity Catalog table

In Databricks SQL, run the contents of `telemetry_table_setup.sql`.

4) Generate the telemetry schema (.proto)

```bash
./generate_proto.sh
```

5) Generate the protobuf file (pb2)

```bash
python3 -m grpc_tools.protoc -I. --python_out=. telemetry_schema.proto
```

## Usage

### Run the Zerobus Telemetry Generator

```bash
python telemetry_generator_zerobus.py
```

The generator will:
- Generate telemetry data every 3 seconds from 9 simulated factory devices
- Send data directly to the managed table
- Inject periodic anomalies (temperature spikes, CPU overload, status errors)
- Flush batches every 60 seconds

## Lakeflow Pipeline

Use `transformations.dbc` as the source for a Lakeflow pipeline in Databricks.