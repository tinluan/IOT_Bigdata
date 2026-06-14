"""
Smart Building IoT data generator and ETL pipeline.

Generates simulated sensor data for a 3-floor building (temperature,
humidity, energy, occupancy) plus real weather from Open-Meteo API,
then loads everything into InfluxDB or exports to CSV.

Author: TRAN Trong-Tin
Course: Big Data Technologies and Applications
Program: Executive Master in Digital Twins for Infrastructures & Cities 2025-2026

Usage:
  python generate_data.py               # load into InfluxDB
  python generate_data.py --export      # export CSV + line protocol
  python generate_data.py --days 14     # 14 days instead of default 7
"""

import os
import sys
import csv
import math
import random
import time
import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()

# InfluxDB connection settings
INFLUXDB_URL    = os.getenv("INFLUXDB_URL", "http://localhost:8086")
INFLUXDB_TOKEN  = os.getenv("INFLUXDB_TOKEN", "my-super-secret-token")
INFLUXDB_ORG    = os.getenv("INFLUXDB_ORG", "smartbuilding")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET", "smart_building")

# Weather API location
WEATHER_CITY = os.getenv("WEATHER_CITY", "Barcelona")
WEATHER_LAT  = float(os.getenv("WEATHER_LAT", "41.39"))
WEATHER_LON  = float(os.getenv("WEATHER_LON", "2.17"))

BUILDING_NAME = "HQ"

# Room layout: 6 rooms across 3 floors, different zone types
ROOMS = [
    {"room": "101", "floor": "1", "zone": "office"},
    {"room": "102", "floor": "1", "zone": "office"},
    {"room": "201", "floor": "2", "zone": "lab"},
    {"room": "202", "floor": "2", "zone": "lab"},
    {"room": "301", "floor": "3", "zone": "meeting"},
    {"room": "lobby", "floor": "1", "zone": "common"},
]

FLOORS = ["1", "2", "3"]
ZONES  = ["office", "lab", "meeting", "common"]


def _time_factor(dt):
    """0-1 factor based on time of day. Peaks around 14h, lowest at 4h."""
    hour = dt.hour + dt.minute / 60.0
    return 0.5 + 0.5 * math.sin(math.pi * (hour - 4) / 12)


def generate_temperature(dt, room):
    """Indoor temp (roughly 18-28 C) with diurnal cycle and floor offset."""
    base = 20.0
    diurnal = 5.0 * _time_factor(dt)
    floor_offset = (int(room["floor"]) - 1) * 0.5
    noise = random.gauss(0, 0.5)
    return round(base + diurnal + floor_offset + noise, 2)


def generate_humidity(dt, temp):
    """Humidity (30-70%), inversely related to temperature."""
    base_hum = 65.0 - (temp - 18.0) * 2.5
    noise = random.gauss(0, 3.0)
    return round(max(25.0, min(80.0, base_hum + noise)), 2)


def compute_comfort_index(temp, humidity):
    """Simple comfort score 0-100. Best at temp=22, humidity=45."""
    temp_score = max(0, 100 - abs(temp - 22.0) * 10)
    hum_score  = max(0, 100 - abs(humidity - 45.0) * 2)
    return round((temp_score + hum_score) / 2, 1)


def generate_power(dt, floor):
    """Power consumption in kW per floor, lower on weekends."""
    base = 8.0 + int(floor) * 2.0
    factor = _time_factor(dt)
    if dt.weekday() >= 5:  # weekend
        factor *= 0.3
    noise = random.gauss(0, 1.0)
    return round(max(1.0, base * factor + noise), 2)


def generate_occupancy(dt, zone):
    """People count + motion detection per zone."""
    max_people = {"office": 30, "lab": 15, "meeting": 10, "common": 50}
    cap = max_people.get(zone, 20)
    factor = _time_factor(dt)
    if dt.weekday() >= 5:
        factor *= 0.1
    people = int(cap * factor * random.uniform(0.5, 1.0))
    people = max(0, people)
    return people, people > 0


# -- Weather data (Open-Meteo API) --

def fetch_weather(days_back):
    """Get hourly weather from Open-Meteo. Falls back to synthetic data on failure."""
    end_date   = datetime.now().strftime("%Y-%m-%d")
    start_date = (datetime.now() - timedelta(days=days_back)).strftime("%Y-%m-%d")

    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": WEATHER_LAT,
        "longitude": WEATHER_LON,
        "hourly": "temperature_2m,wind_speed_10m,rain",
        "start_date": start_date,
        "end_date": end_date,
        "timezone": "auto",
    }

    safe_print("  Fetching weather for {} ({}, {})...".format(WEATHER_CITY, WEATHER_LAT, WEATHER_LON))
    try:
        resp = requests.get(url, params=params, timeout=15)
        resp.raise_for_status()
        data = resp.json()
    except Exception as e:
        safe_print("  Weather API error: {}. Using synthetic data instead.".format(e))
        return _synthetic_weather(days_back)

    hourly = data.get("hourly", {})
    times = hourly.get("time", [])
    temps = hourly.get("temperature_2m", [])
    winds = hourly.get("wind_speed_10m", [])
    rains = hourly.get("rain", [])

    records = []
    for i in range(len(times)):
        records.append({
            "timestamp": datetime.fromisoformat(times[i]).replace(tzinfo=timezone.utc),
            "outdoor_temp_c": temps[i] if i < len(temps) else 20.0,
            "wind_speed_kmh": winds[i] if i < len(winds) else 5.0,
            "rain_mm": rains[i] if i < len(rains) else 0.0,
        })

    safe_print("  Got {} hourly weather records".format(len(records)))
    return records


def _synthetic_weather(days_back):
    """Fallback weather generator when API is unavailable."""
    records = []
    now = datetime.now(timezone.utc)
    dt = now - timedelta(days=days_back)
    while dt <= now:
        factor = _time_factor(dt)
        records.append({
            "timestamp": dt,
            "outdoor_temp_c": round(12 + 10 * factor + random.gauss(0, 1.5), 1),
            "wind_speed_kmh": round(max(0, 10 + random.gauss(0, 5)), 1),
            "rain_mm": round(max(0, random.expovariate(2)), 2),
        })
        dt += timedelta(hours=1)
    safe_print("  Generated {} synthetic weather records".format(len(records)))
    return records


# -- Timestamp generation --

def make_timestamps(days_back, interval_min):
    """Build list of timestamps covering the simulation window."""
    now = datetime.now(timezone.utc)
    start = now - timedelta(days=days_back)
    result = []
    dt = start
    while dt <= now:
        result.append(dt)
        dt += timedelta(minutes=interval_min)
    return result


# -- Export mode: write CSV + Line Protocol files --

def export_data(days_back, interval_min):
    """Export all generated data to CSV files and InfluxDB line protocol."""
    safe_print("=" * 55)
    safe_print("  Smart Building IoT - Data Export")
    safe_print("=" * 55)
    safe_print("")

    out_dir = Path("data_export")
    out_dir.mkdir(exist_ok=True)

    timestamps = make_timestamps(days_back, interval_min)
    safe_print("Time range: {} -> {}".format(timestamps[0], timestamps[-1]))
    safe_print("Timestamps: {} ({}-min intervals, {} days)".format(
        len(timestamps), interval_min, days_back))
    safe_print("")

    # Extract
    safe_print("--- EXTRACT ---")
    weather_data = fetch_weather(days_back)
    safe_print("")

    # Transform + write out
    safe_print("--- TRANSFORM & EXPORT ---")
    lp_lines = []

    # Environment
    safe_print("  Processing environment data...")
    env_rows = []
    for dt in timestamps:
        for room in ROOMS:
            temp = generate_temperature(dt, room)
            hum = generate_humidity(dt, temp)
            ci = compute_comfort_index(temp, hum)
            env_rows.append({
                "timestamp": dt.isoformat(),
                "room": room["room"], "floor": room["floor"],
                "zone": room["zone"], "building": BUILDING_NAME,
                "temperature_c": temp, "humidity_pct": hum, "comfort_index": ci,
            })
            ts = int(dt.timestamp())
            lp_lines.append(
                "environment,room={},floor={},zone={},building={} "
                "temperature_c={},humidity_pct={},comfort_index={} {}".format(
                    room["room"], room["floor"], room["zone"], BUILDING_NAME,
                    temp, hum, ci, ts
                ))
    _write_csv(out_dir / "environment.csv", env_rows,
               ["timestamp", "room", "floor", "zone", "building",
                "temperature_c", "humidity_pct", "comfort_index"])
    safe_print("    {} records".format(len(env_rows)))

    # Energy
    safe_print("  Processing energy data...")
    energy_rows = []
    cumulative = {f: 0.0 for f in FLOORS}
    for dt in timestamps:
        for floor in FLOORS:
            power = generate_power(dt, floor)
            cumulative[floor] += power * (interval_min / 60.0)
            energy_rows.append({
                "timestamp": dt.isoformat(),
                "floor": floor, "building": BUILDING_NAME,
                "meter_id": "M{}".format(floor.zfill(2)),
                "power_kw": power,
                "energy_kwh": round(cumulative[floor], 3),
            })
            ts = int(dt.timestamp())
            lp_lines.append(
                "energy,floor={},building={},meter_id=M{} "
                "power_kw={},energy_kwh={} {}".format(
                    floor, BUILDING_NAME, floor.zfill(2),
                    power, round(cumulative[floor], 3), ts
                ))
    _write_csv(out_dir / "energy.csv", energy_rows,
               ["timestamp", "floor", "building", "meter_id", "power_kw", "energy_kwh"])
    safe_print("    {} records".format(len(energy_rows)))

    # Occupancy
    safe_print("  Processing occupancy data...")
    occ_rows = []
    for dt in timestamps:
        for zone in ZONES:
            people, motion = generate_occupancy(dt, zone)
            floor = {"office": "1", "lab": "2", "meeting": "3", "common": "1"}[zone]
            occ_rows.append({
                "timestamp": dt.isoformat(),
                "zone": zone, "floor": floor, "building": BUILDING_NAME,
                "people_count": people, "motion_detected": motion,
            })
            ts = int(dt.timestamp())
            lp_lines.append(
                "occupancy,zone={},floor={},building={} "
                "people_count={}i,motion_detected={} {}".format(
                    zone, floor, BUILDING_NAME,
                    people, str(motion).lower(), ts
                ))
    _write_csv(out_dir / "occupancy.csv", occ_rows,
               ["timestamp", "zone", "floor", "building", "people_count", "motion_detected"])
    safe_print("    {} records".format(len(occ_rows)))

    # Weather
    safe_print("  Processing weather data...")
    weather_rows = []
    for rec in weather_data:
        weather_rows.append({
            "timestamp": rec["timestamp"].isoformat(),
            "city": WEATHER_CITY,
            "outdoor_temp_c": rec["outdoor_temp_c"],
            "wind_speed_kmh": rec["wind_speed_kmh"],
            "rain_mm": rec["rain_mm"],
        })
        ts = int(rec["timestamp"].timestamp())
        lp_lines.append(
            "weather,city={} outdoor_temp_c={},wind_speed_kmh={},rain_mm={} {}".format(
                WEATHER_CITY, rec["outdoor_temp_c"], rec["wind_speed_kmh"],
                rec["rain_mm"], ts
            ))
    _write_csv(out_dir / "weather.csv", weather_rows,
               ["timestamp", "city", "outdoor_temp_c", "wind_speed_kmh", "rain_mm"])
    safe_print("    {} records".format(len(weather_rows)))

    # Line protocol file
    lp_file = out_dir / "influxdb_line_protocol.txt"
    with open(lp_file, "w", encoding="utf-8") as f:
        f.write("\n".join(lp_lines))
    safe_print("  Wrote line protocol: {}".format(lp_file))

    # Summary
    total = len(env_rows) + len(energy_rows) + len(occ_rows) + len(weather_rows)
    safe_print("")
    safe_print("--- SUMMARY ---")
    safe_print("  Environment : {:>8,}".format(len(env_rows)))
    safe_print("  Energy      : {:>8,}".format(len(energy_rows)))
    safe_print("  Occupancy   : {:>8,}".format(len(occ_rows)))
    safe_print("  Weather     : {:>8,}".format(len(weather_rows)))
    safe_print("  -------------------------")
    safe_print("  TOTAL       : {:>8,}".format(total))
    safe_print("")
    safe_print("Output directory: {}".format(out_dir.resolve()))
    safe_print("Done! To import into InfluxDB manually:")
    safe_print("  influx write -b smart_building -f data_export/influxdb_line_protocol.txt")


def _write_csv(filepath, rows, fieldnames):
    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


# -- InfluxDB load mode --

def load_to_influxdb(days_back, interval_min):
    """Generate data and write directly into InfluxDB."""
    try:
        from influxdb_client import InfluxDBClient, Point, WritePrecision
        from influxdb_client.client.write_api import SYNCHRONOUS
    except ImportError:
        safe_print("Error: influxdb-client not installed. Run: pip install influxdb-client")
        return

    safe_print("=" * 55)
    safe_print("  Smart Building IoT - ETL Pipeline")
    safe_print("=" * 55)
    safe_print("")

    safe_print("Connecting to InfluxDB at {}...".format(INFLUXDB_URL))
    client = InfluxDBClient(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)

    try:
        health = client.health()
        safe_print("  Status: {}".format(health.status))
    except Exception as e:
        safe_print("  Connection failed: {}".format(e))
        safe_print("  Make sure InfluxDB is running (docker compose up -d)")
        safe_print("  Or use --export to write CSV files instead.")
        return

    write_api = client.write_api(write_options=SYNCHRONOUS)
    timestamps = make_timestamps(days_back, interval_min)

    safe_print("")
    safe_print("Time range: {} -> {}".format(timestamps[0], timestamps[-1]))
    safe_print("Timestamps: {} ({}-min intervals, {} days)".format(
        len(timestamps), interval_min, days_back))
    safe_print("")

    # Extract
    safe_print("--- EXTRACT ---")
    weather_data = fetch_weather(days_back)
    safe_print("")

    # Transform + Load
    safe_print("--- TRANSFORM & LOAD ---")
    t0 = time.time()

    # Environment
    safe_print("  Loading environment data...")
    points = []
    for dt in timestamps:
        for room in ROOMS:
            temp = generate_temperature(dt, room)
            hum = generate_humidity(dt, temp)
            ci = compute_comfort_index(temp, hum)
            p = (Point("environment")
                 .tag("room", room["room"])
                 .tag("floor", room["floor"])
                 .tag("zone", room["zone"])
                 .tag("building", BUILDING_NAME)
                 .field("temperature_c", temp)
                 .field("humidity_pct", hum)
                 .field("comfort_index", ci)
                 .time(dt, WritePrecision.S))
            points.append(p)
    _batch_write(write_api, points, "environment")

    # Energy
    safe_print("  Loading energy data...")
    points = []
    cumulative = {f: 0.0 for f in FLOORS}
    for dt in timestamps:
        for floor in FLOORS:
            power = generate_power(dt, floor)
            cumulative[floor] += power * (interval_min / 60.0)
            p = (Point("energy")
                 .tag("floor", floor)
                 .tag("building", BUILDING_NAME)
                 .tag("meter_id", "M{}".format(floor.zfill(2)))
                 .field("power_kw", power)
                 .field("energy_kwh", round(cumulative[floor], 3))
                 .time(dt, WritePrecision.S))
            points.append(p)
    _batch_write(write_api, points, "energy")

    # Occupancy
    safe_print("  Loading occupancy data...")
    points = []
    for dt in timestamps:
        for zone in ZONES:
            people, motion = generate_occupancy(dt, zone)
            floor = {"office": "1", "lab": "2", "meeting": "3", "common": "1"}[zone]
            p = (Point("occupancy")
                 .tag("zone", zone)
                 .tag("floor", floor)
                 .tag("building", BUILDING_NAME)
                 .field("people_count", people)
                 .field("motion_detected", motion)
                 .time(dt, WritePrecision.S))
            points.append(p)
    _batch_write(write_api, points, "occupancy")

    # Weather
    safe_print("  Loading weather data...")
    points = []
    for rec in weather_data:
        p = (Point("weather")
             .tag("city", WEATHER_CITY)
             .field("outdoor_temp_c", rec["outdoor_temp_c"])
             .field("wind_speed_kmh", rec["wind_speed_kmh"])
             .field("rain_mm", rec["rain_mm"])
             .time(rec["timestamp"], WritePrecision.S))
        points.append(p)
    _batch_write(write_api, points, "weather")

    elapsed = time.time() - t0
    total_env = len(timestamps) * len(ROOMS)
    total_nrg = len(timestamps) * len(FLOORS)
    total_occ = len(timestamps) * len(ZONES)
    total_wth = len(weather_data)
    total = total_env + total_nrg + total_occ + total_wth

    safe_print("")
    safe_print("Load time: {:.1f}s".format(elapsed))
    safe_print("")
    safe_print("--- SUMMARY ---")
    safe_print("  Environment : {:>8,}".format(total_env))
    safe_print("  Energy      : {:>8,}".format(total_nrg))
    safe_print("  Occupancy   : {:>8,}".format(total_occ))
    safe_print("  Weather     : {:>8,}".format(total_wth))
    safe_print("  -------------------------")
    safe_print("  TOTAL       : {:>8,}".format(total))
    safe_print("")
    safe_print("Done! Open Grafana at http://localhost:3000")

    client.close()


def _batch_write(write_api, points, measurement, batch_size=5000):
    """Write points in batches to avoid memory issues."""
    for i in range(0, len(points), batch_size):
        batch = points[i:i + batch_size]
        write_api.write(bucket=INFLUXDB_BUCKET, org=INFLUXDB_ORG, record=batch)
    safe_print("    Wrote {:,} points -> '{}'".format(len(points), measurement))


def safe_print(msg):
    """Print with encoding fallback for Windows console."""
    try:
        print(msg)
    except UnicodeEncodeError:
        print(msg.encode("ascii", "replace").decode("ascii"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Smart Building IoT data generator")
    parser.add_argument("--export", action="store_true",
                        help="Export to CSV files instead of loading into InfluxDB")
    parser.add_argument("--days", type=int, default=7,
                        help="Days of historical data (default: 7)")
    parser.add_argument("--interval", type=int, default=5,
                        help="Interval between readings in minutes (default: 5)")
    args = parser.parse_args()

    random.seed(42)

    if args.export:
        export_data(args.days, args.interval)
    else:
        load_to_influxdb(args.days, args.interval)
