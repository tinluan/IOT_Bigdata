# Smart Building IoT Monitoring System

**Author:** TRAN Trong-Tin  
**Course:** Big Data Technologies and Applications  
**Program:** Executive Master in Digital Twins for Infrastructures & Cities 2025–2026

---

An IoT monitoring system for a smart building that collects sensor data (temperature, humidity, energy, occupancy) along with real weather data, stores everything in InfluxDB, and visualizes it through Grafana dashboards.

## Architecture

```
  Data Sources                  ETL Pipeline             Storage             Visualization
+------------------+         +---------------+       +------------+       +------------+
| Temp & Humidity  |         |               |       |            |       |            |
| Energy meters    | ------> | Python script | ----> | InfluxDB   | ----> | Grafana    |
| Occupancy        |         | (generate_    |       | (time-     |       | (12 panel  |
| Weather API      |         |  data.py)     |       |  series)   |       |  dashboard)|
+------------------+         +---------------+       +------------+       +------------+
```

## Data Sources

| Source | Type | Metrics |
|--------|------|---------|
| Temperature & Humidity sensors | Simulated IoT (6 rooms, 3 floors) | `temperature_c`, `humidity_pct`, `comfort_index` |
| Energy meters | Simulated IoT (per floor) | `power_kw`, `energy_kwh` |
| Occupancy sensors | Simulated IoT (4 zones) | `people_count`, `motion_detected` |
| Weather (Open-Meteo API) | Real external API | `outdoor_temp_c`, `wind_speed_kmh`, `rain_mm` |

## InfluxDB Schema

**Bucket:** `smart_building`

| Measurement | Tags | Fields |
|-------------|------|--------|
| `environment` | room, floor, zone, building | temperature_c, humidity_pct, comfort_index |
| `energy` | floor, building, meter_id | power_kw, energy_kwh |
| `occupancy` | zone, floor, building | people_count, motion_detected |
| `weather` | city | outdoor_temp_c, wind_speed_kmh, rain_mm |

## Getting Started

### Prerequisites

- Docker & Docker Compose
- Python 3.8+

### 1. Start the services

```bash
docker compose up -d
```

This starts:
- **InfluxDB** on http://localhost:8086 (user: admin / pass: adminpassword)
- **Grafana** on http://localhost:3000 (user: admin / pass: admin)

The InfluxDB datasource is auto-provisioned in Grafana so you don't need to configure it manually.

### 2. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 3. Run the ETL pipeline

```bash
python generate_data.py
```

This simulates 7 days of sensor data (5-min intervals, ~50k data points) and loads it into InfluxDB.

If you don't have InfluxDB running, you can export to CSV files instead:

```bash
python generate_data.py --export
```

### 4. Import the Grafana dashboard

1. Open Grafana at http://localhost:3000
2. Go to Dashboards > Import
3. Upload `grafana-dashboard.json`
4. Select the InfluxDB datasource and click Import

## Dashboard Panels

The Grafana dashboard has 12 panels covering different visualization types:

| # | Type | Description |
|---|------|-------------|
| 1 | Time series | Temperature trends per room |
| 2 | Gauge | Current humidity levels |
| 3 | Stat | Total energy consumption today |
| 4 | Bar chart | Power draw comparison by floor |
| 5 | Heatmap | Temperature distribution over time |
| 6 | Pie chart | People distribution across zones |
| 7 | Time series | Indoor vs outdoor temperature |
| 8 | Table | Alert conditions (high temp / high occupancy) |
| 9 | Table | Latest sensor readings |
| 10 | State timeline | Motion activity per zone |
| 11 | Bar gauge | Comfort index per room |
| 12 | Time series | Weather conditions (wind + rain) |

## ETL Pipeline

The `generate_data.py` script follows an Extract-Transform-Load pattern:

1. **Extract** — Generates sensor readings using mathematical models (sinusoidal diurnal patterns, floor-based offsets, weekend effects). Also fetches real weather data from the Open-Meteo API for Barcelona.

2. **Transform** — Adds metadata tags (room, floor, zone, building), normalizes values, and computes a derived comfort index from temperature and humidity.

3. **Load** — Writes data into InfluxDB in batches of 5000 points using the official Python client.

## Configuration

See `.env.example` for available settings:

```
INFLUXDB_URL=http://localhost:8086
INFLUXDB_TOKEN=my-super-secret-token
INFLUXDB_ORG=smartbuilding
INFLUXDB_BUCKET=smart_building
WEATHER_CITY=Barcelona
WEATHER_LAT=41.39
WEATHER_LON=2.17
```

## Project Structure

```
.
├── docker-compose.yml          # InfluxDB + Grafana containers
├── generate_data.py            # ETL pipeline script
├── grafana-dashboard.json      # Grafana dashboard definition
├── requirements.txt            # Python dependencies
├── .env.example                # Configuration template
├── grafana/
│   └── provisioning/
│       └── datasources/
│           └── influxdb.yml    # Auto-provisioned datasource
└── README.md
```

## License

This project was developed as part of the Big Data Technologies and Applications course, Executive Master in Digital Twins for Infrastructures & Cities (2025-2026).
