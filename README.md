# NYC Taxi Trip Analytics — PySpark on AWS

A PySpark data pipeline that analyses the NYC taxi trip dataset stored on AWS S3. Computes trip distances using custom UDFs (Haversine and Manhattan), aggregates trips by hour and day of week, identifies the busiest pickup and dropoff zones, and writes all results back to S3 as CSVs.

## Features

- Reads NYC taxi raw data directly from S3
- Custom PySpark UDFs for geospatial distance calculations:
  - **Haversine** — great-circle distance (km) between coordinates
  - **Manhattan** — coordinate-based distance approximation
- Aggregations:
  - Total trips and total distance across the full dataset
  - Top 10 busiest **pickup zones** (by rounded lat/lon)
  - Top 10 busiest **dropoff zones**
  - Trips and average duration **by hour of day**
  - Trips and average duration **by day of week**
- All output written to separate S3 prefixes as Parquet-compatible CSVs

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Processing | Apache Spark (PySpark) |
| Storage | AWS S3 |
| Language | Python 3 |
| Libraries | pyspark, math |

## Project Structure

```
nyc-taxi-analytics-spark/
├── spark_analytics.py    # Main PySpark job
├── s3-config.yaml        # S3 bucket configuration
└── project-report.docx  # Full project report
```

## How It Works

```
S3 raw/train.csv
    ↓
Cast column types (lat/lon as double, timestamps)
    ↓
Apply haversine_udf + manhattan_udf per row
    ↓
Aggregate:
  ├── Overall totals      → s3://.../aggregates/
  ├── Top pickup zones    → s3://.../pickup_zones/
  ├── Top dropoff zones   → s3://.../dropoff_zones/
  ├── Trips by hour       → s3://.../hourly_trips/
  └── Trips by day        → s3://.../days_trips/
```

## Running the Job

### Prerequisites
- Apache Spark installed, or run via AWS EMR / Databricks
- AWS credentials configured with S3 read/write access on `nyc-taxi-trip-data-epita`

### Local (with PySpark installed)

```bash
pip install pyspark
spark-submit spark_analytics.py
```

### On AWS EMR

Upload `spark_analytics.py` to S3 and submit as an EMR step:

```bash
aws emr add-steps --cluster-id <cluster-id> \
  --steps Type=Spark,Name="NYC Taxi Analytics",\
ActionOnFailure=CONTINUE,\
Args=[--deploy-mode,cluster,s3://your-bucket/spark_analytics.py]
```

## Dataset

NYC Taxi Trip Dataset (`raw/train.csv`) with columns:
- `id`, `pickup_datetime`, `dropoff_datetime`
- `pickup_latitude`, `pickup_longitude`
- `dropoff_latitude`, `dropoff_longitude`
- `trip_duration` (seconds)

## Output Schema

| Output | Columns |
|--------|---------|
| aggregates | total_trips, avg_haversine_km, avg_manhattan_km |
| pickup/dropoff zones | lat, lon, count |
| hourly trips | hour, num_trips, avg_trip_duration |
| daily trips | day, num_trips, avg_trip_duration_seconds |

## Team

Built by **Ganpat Patel** and Group 2
EPITA MS — Semester 2 | Big Data Infrastructure & Cloud Computing
