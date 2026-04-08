from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum,avg, hour, dayofweek, round as spark_round
from pyspark.sql.types import DoubleType
from pyspark.sql.functions import udf
import math

def haversine(lat1, lon1, lat2, lon2):
    R = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)
    a = math.sin(delta_phi / 2)**2 + \
        math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2)**2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return R * c

def manhattan(lat1, lon1, lat2, lon2):
    return abs(lat1 - lat2) + abs(lon1 - lon2)

from pyspark.sql.functions import udf
from pyspark.sql.types import DoubleType

haversine_udf = udf(haversine, DoubleType())
manhattan_udf = udf(manhattan, DoubleType())

def main():
    spark = SparkSession.builder.appName("NYC Taxi Trip Analytics").getOrCreate()

    df = spark.read.option("header", True).csv("s3://nyc-taxi-trip-data-epita/raw/train.csv")

    df = df.withColumn("pickup_latitude", col("pickup_latitude").cast("double")) \
           .withColumn("pickup_longitude", col("pickup_longitude").cast("double")) \
           .withColumn("dropoff_latitude", col("dropoff_latitude").cast("double")) \
           .withColumn("dropoff_longitude", col("dropoff_longitude").cast("double")) \
           .withColumn("trip_duration", col("trip_duration").cast("int")) \
           .withColumn("pickup_datetime", col("pickup_datetime").cast("timestamp")) \
           .withColumn("dropoff_datetime", col("dropoff_datetime").cast("timestamp"))

    df = df.withColumn("haversine_distance", haversine_udf(
        col("pickup_latitude"), col("pickup_longitude"),
        col("dropoff_latitude"), col("dropoff_longitude")
    ))
    df = df.withColumn("manhattan_distance", manhattan_udf(
        col("pickup_latitude"), col("pickup_longitude"),
        col("dropoff_latitude"), col("dropoff_longitude")
    ))

    agg_df = df.select("id", "haversine_distance", "manhattan_distance").agg(
        count("id").alias("total_trips"),
        spark_round(sum("haversine_distance"), 2).alias("avg_haversine_km"),
        spark_round(sum("manhattan_distance"), 2).alias("avg_manhattan_km")
    )

    pickup_zone = df.groupBy(
        spark_round("pickup_latitude", 2).alias("lat"),
        spark_round("pickup_longitude", 2).alias("lon")
    ).count().orderBy(col("count").desc()).limit(10)

    dropoff_zone = df.groupBy(
        spark_round("dropoff_latitude", 2).alias("lat"),
        spark_round("dropoff_longitude", 2).alias("lon")
    ).count().orderBy(col("count").desc()).limit(10)

    trip_by_hour = df.withColumn("hour", hour("pickup_datetime")).groupBy("hour").agg(
        count("*").alias("num_trips"),
        spark_round(avg("trip_duration"), 2).alias("avg_trip_duration")
    ).orderBy("hour")

    trip_by_day = df.withColumn("day", dayofweek("pickup_datetime")) \
        .groupBy("day") \
        .agg(
            count("*").alias("num_trips"),
            spark_round(avg("trip_duration"), 2).alias("avg_trip_duration_seconds")
        ).orderBy("day")

    
    agg_df.coalesce(1).write.mode("overwrite").option("header", True).csv("s3://nyc-taxi-trip-data-epita/processed/sparkApp/aggregates/")
    pickup_zone.coalesce(1).write.mode("overwrite").option("header", True).csv("s3://nyc-taxi-trip-data-epita/processed/sparkApp/pickup_zones/")
    dropoff_zone.coalesce(1).write.mode("overwrite").option("header", True).csv("s3://nyc-taxi-trip-data-epita/processed/sparkApp/dropoff_zones/")
    trip_by_hour.coalesce(1).write.mode("overwrite").option("header", True).csv("s3://nyc-taxi-trip-data-epita/processed/sparkApp/hourly_trips/")
    trip_by_day.coalesce(1).write.mode("overwrite").option("header", True).csv("s3://nyc-taxi-trip-data-epita/processed/sparkApp/days_trips/")
    

    spark.stop()

if __name__ == "__main__":
    main()
