# telemetry_generator_zerobus.py
#
# Minimal functional implementation for generating factory IoT telemetry and pushing from Zerobus to Delta.
#
# Prerequisites:
# 1. Zerobus private preview access
# 2. Create target Unity Catalog table
# 3. Install SDK
# 4. Generate protobuf schema for your Delta table and protobuf file


import asyncio
import random
import time
import os
import json
from datetime import datetime, timezone
from typing import Dict, Any, List
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Import Zerobus SDK
try:
    import telemetry_schema_pb2
    from zerobus_sdk.aio import ZerobusSdk
    from zerobus_sdk import TableProperties, StreamConfigurationOptions
    logger.info("Zerobus SDK imported successfully")
except ImportError as e:
    logger.error(f"Error importing Zerobus SDK: {e}")
    exit(1)

# CONFIGURATION

def load_config(config_path: str = "cloud_config.json") -> Dict[str, Any]:
    """Load configuration from JSON file."""
    if os.path.exists(config_path):
        with open(config_path, 'r') as f:
            return json.load(f)
    return {}

# Load configuration
CONFIG = load_config()

# Databricks Configuration
WORKSPACE_URL = CONFIG.get("workspace_url", "")
TABLE_NAME = CONFIG.get("table_name", "")
PAT_TOKEN = CONFIG.get("databricks_pat_token", "")
SERVER_ENDPOINT = CONFIG.get("zerobus_endpoint", "")

# Factory devices configuration
FACTORY_DEVICES = [
    {"id": "Assembly-Line-01", "type": "assembly", "base_temp": 45.0},
    {"id": "Assembly-Line-02", "type": "assembly", "base_temp": 47.0},
    {"id": "Packaging-Unit-A", "type": "packaging", "base_temp": 38.0},
    {"id": "Packaging-Unit-B", "type": "packaging", "base_temp": 40.0},
    {"id": "Quality-Check-Station", "type": "quality", "base_temp": 35.0},
    {"id": "Welding-Robot-X1", "type": "welding", "base_temp": 65.0},
    {"id": "Welding-Robot-X2", "type": "welding", "base_temp": 63.0},
    {"id": "Paint-Booth-01", "type": "painting", "base_temp": 42.0},
    {"id": "Conveyor-System-Main", "type": "transport", "base_temp": 30.0}
]

# Generation settings
GENERATION_INTERVAL = 3
BATCH_FLUSH_INTERVAL = 60

# TELEMETRY GENERATION FUNCTIONS

def generate_device_telemetry(device: Dict[str, Any]) -> Dict[str, Any]:
    """Generate realistic telemetry data for a device."""
    device_id = device["id"]
    device_type = device["type"]
    base_temp = device["base_temp"]

    # Device-specific characteristics
    characteristics = {
        "welding": {"temp_range": (-5, 10), "cpu_range": (30, 85), "vib_range": (1.5, 4.0), "power_range": (800, 1500)},
        "assembly": {"temp_range": (-3, 10), "cpu_range": (20, 85), "vib_range": (0.5, 2.5), "power_range": (400, 900)},
        "packaging": {"temp_range": (-2, 8), "cpu_range": (15, 85), "vib_range": (0.2, 2.0), "power_range": (300, 700)},
        "default": {"temp_range": (-5, 10), "cpu_range": (10, 85), "vib_range": (0.1, 2.0), "power_range": (200, 600)}
    }

    char = characteristics.get(device_type, characteristics["default"])

    return {
        "device_id": device_id,
        "device_type": device_type,
        "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000000),
        "temperature_celsius": round(base_temp + random.uniform(*char["temp_range"]), 2),
        "cpu_percent": round(random.uniform(*char["cpu_range"]), 2),
        "memory_mb": random.randint(2048, 16384),
        "vibration_level": round(random.uniform(*char["vib_range"]), 3),
        "power_consumption_watts": round(random.uniform(*char["power_range"]), 1),
        "disk_usage_percent": round(random.uniform(20, 85), 2),
        "network_errors": random.randint(0, 2),
        "status": random.choice(["OPERATIONAL", "WARNING", "MAINTENANCE"]),
        "error_code": random.choice(["NONE", "VIBRATION_ALERT", "OVERLOAD"]),
        "uptime_hours": random.randint(1, 8760),
        "production_count": random.randint(0, 1000) if device_type in ["assembly", "packaging"] else 0
    }

def apply_anomalies(telemetry_data: Dict[str, Any], current_time: float, 
                   anomaly_timers: Dict[str, float]) -> Dict[str, Any]:
    """Apply periodic anomalies to telemetry data."""
    device_id = telemetry_data["device_id"]

    # Temperature spike every 10 seconds
    if current_time - anomaly_timers.get("temp_spike", 0) >= 10:
        if random.choice([True, False]): 
            telemetry_data["temperature_celsius"] = round(random.uniform(101, 120), 2)
            telemetry_data["error_code"] = "TEMP_HIGH"
            anomaly_timers["temp_spike"] = current_time
            logger.warning(f"TEMPERATURE SPIKE: {device_id} - {telemetry_data['temperature_celsius']}°C")

    # CPU spike every 5 seconds
    if current_time - anomaly_timers.get("cpu_spike", 0) >= 5:
        if random.choice([True, False]): 
            telemetry_data["cpu_percent"] = round(random.uniform(98, 100), 2)
            telemetry_data["error_code"] = "CPU_OVERLOAD"
            anomaly_timers["cpu_spike"] = current_time
            logger.warning(f"CPU SPIKE: {device_id} - {telemetry_data['cpu_percent']}%")

    # Status error every 20 seconds
    if current_time - anomaly_timers.get("status_error", 0) >= 20:
        if random.choice([True, False]):
            telemetry_data["status"] = "ERROR"
            telemetry_data["error_code"] = "CRITICAL_ERROR"
            anomaly_timers["status_error"] = current_time
            logger.warning(f"STATUS ERROR: {device_id} - {telemetry_data['status']}")

    return telemetry_data

# ZEROBUS FUNCTIONS

async def create_zerobus_stream():
    """Create and return a Zerobus stream."""
    try:
        logger.info(f"Connecting to Zerobus endpoint: {SERVER_ENDPOINT}")
        logger.info(f"Target table: {TABLE_NAME}")

        # Initialize SDK
        sdk_handle = ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL, PAT_TOKEN)

        # Create table properties
        table_properties = TableProperties(TABLE_NAME, telemetry_schema_pb2.TelemetryRaw.DESCRIPTOR)


        stream = await sdk_handle.create_stream(table_properties)
        logger.info(f"Stream created successfully: {stream.stream_id}")

        return stream

    except Exception as e:
        logger.error(f"Failed to create Zerobus stream: {e}")
        raise

def create_protobuf_record(telemetry_data: Dict[str, Any]):
    """Convert telemetry data to protobuf record."""
    return telemetry_schema_pb2.TelemetryRaw(
        device_id=telemetry_data["device_id"],
        device_type=telemetry_data["device_type"],
        timestamp=telemetry_data["timestamp"],
        temperature_celsius=telemetry_data["temperature_celsius"],
        cpu_percent=telemetry_data["cpu_percent"],
        memory_mb=telemetry_data["memory_mb"],
        vibration_level=telemetry_data["vibration_level"],
        power_consumption_watts=telemetry_data["power_consumption_watts"],
        disk_usage_percent=telemetry_data["disk_usage_percent"],
        network_errors=telemetry_data["network_errors"],
        status=telemetry_data["status"],
        error_code=telemetry_data["error_code"],
        uptime_hours=telemetry_data["uptime_hours"],
        production_count=telemetry_data["production_count"]
    )

async def send_telemetry_batch(stream, devices: List[Dict[str, Any]], 
                              anomaly_timers: Dict[str, float]) -> int:
    """Generate and send telemetry for all devices."""
    records_sent = 0
    current_time = time.time()

    for device in devices:
        try:
            # Generate base telemetry
            telemetry_data = generate_device_telemetry(device)

            # Apply anomalies
            telemetry_data = apply_anomalies(telemetry_data, current_time, anomaly_timers)

            # Create protobuf record
            record = create_protobuf_record(telemetry_data)

            # Send to Zerobus
            await stream.ingest_record(record)
            records_sent += 1

        except Exception as e:
            logger.error(f"Error sending telemetry for {device['id']}: {e}")

    return records_sent

# MAIN EXECUTION

async def run_telemetry_generator(max_cycles: int = None):
    """Main telemetry generation loop."""
    logger.info("Starting Zerobus telemetry generator")
    logger.info(f"Devices: {len(FACTORY_DEVICES)}")
    logger.info(f"Generation interval: {GENERATION_INTERVAL}s")
    logger.info("Press Ctrl+C to stop")

    stream = await create_zerobus_stream()

    cycle_count = 0
    total_records = 0
    last_flush_time = time.time()
    anomaly_timers = {}

    try:
        while True:
            if max_cycles and cycle_count >= max_cycles:
                break

            cycle_start = time.time()
            cycle_count += 1

            # Send telemetry batch
            batch_records = await send_telemetry_batch(stream, FACTORY_DEVICES, anomaly_timers)
            total_records += batch_records

            # Periodic flush and reporting
            current_time = time.time()
            if current_time - last_flush_time >= BATCH_FLUSH_INTERVAL:
                await stream.flush()
                logger.info(f"=== STATUS: Cycle {cycle_count}, Records sent: {total_records} ===")
                last_flush_time = current_time

            # Control timing
            cycle_duration = time.time() - cycle_start
            sleep_time = max(0, GENERATION_INTERVAL - cycle_duration)
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)

    except KeyboardInterrupt:
        logger.info("Shutting down gracefully...")
    finally:
        if stream:
            await stream.flush()
            await stream.close()
            logger.info(f"Final stats: {cycle_count} cycles, {total_records} records sent")

def validate_config() -> bool:
    """Validate configuration."""
    if "your-workspace" in WORKSPACE_URL:
        logger.error("Please update WORKSPACE_URL in config")
        return False
    if "your_personal_access_token" in PAT_TOKEN:
        logger.error("Please update PAT_TOKEN in config")
        return False
    return True

async def main():
    """Entry point."""
    if not validate_config():
        logger.error("Configuration validation failed")
        return

    await run_telemetry_generator()

if __name__ == "__main__":
    asyncio.run(main())
