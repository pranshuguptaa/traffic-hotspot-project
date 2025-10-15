#!/usr/bin/env python3
"""
Enrich accident data with weather information.
This script joins cleaned accident data with synthetic weather data
based on timestamp and location proximity.
"""

import os
os.environ['JAVA_HOME'] = '/opt/homebrew/opt/openjdk@17'

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round as spark_round, broadcast, when, lit, concat
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

def create_spark_session():
    """Create Spark session configured for cluster processing."""
    return SparkSession.builder \
        .appName("WeatherEnrichment") \
        .master("local[*]") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .getOrCreate()

def load_weather_data(spark, weather_path):
    """Load weather data from HDFS."""
    print(f"🌤️  Loading weather data from: {weather_path}")
    
    weather_df = spark.read.parquet(weather_path)
    print(f"📊 Loaded {weather_df.count()} weather records")
    
    # Show sample weather data
    print("👀 Sample weather data:")
    weather_df.show(5, truncate=False)
    
    return weather_df

def load_accident_data(spark, accident_path):
    """Load cleaned accident data from HDFS."""
    print(f"🚗 Loading accident data from: {accident_path}")
    
    accident_df = spark.read.parquet(accident_path)
    print(f"📊 Loaded {accident_df.count()} accident records")
    
    return accident_df

def create_location_grid_key(df, lat_col, lon_col):
    """Create a grid key for location-based joining."""
    # Round coordinates to create a grid (approximately 1km resolution)
    return df.withColumn(
        "grid_lat", spark_round(col(lat_col), 2)
    ).withColumn(
        "grid_lon", spark_round(col(lon_col), 2)
    )

def create_timestamp_key(df, timestamp_col):
    """Create a timestamp key for time-based joining."""
    # Round timestamp to nearest hour for joining
    return df.withColumn(
        "timestamp_hour", 
        concat(
            col(timestamp_col).cast("timestamp").cast("string").substr(1, 13),
            lit(":00:00")
        ).cast("timestamp")
    )

def enrich_accidents_with_weather(accident_df, weather_df):
    """Join accident data with weather data based on location and time."""
    
    print("🔗 Enriching accident data with weather information...")
    
    # Create grid keys for both datasets
    accident_with_grid = create_location_grid_key(accident_df, "latitude", "longitude")
    weather_with_grid = create_location_grid_key(weather_df, "grid_lat", "grid_lon")
    
    # Create timestamp keys
    accident_with_time = create_timestamp_key(accident_with_grid, "timestamp")
    weather_with_time = create_timestamp_key(weather_with_grid, "timestamp")
    
    # Rename timestamp in weather df to avoid conflicts
    weather_with_time_renamed = weather_with_time.withColumnRenamed("timestamp", "weather_timestamp")
    
    # Join on grid location and timestamp
    enriched_df = accident_with_time.join(
        broadcast(weather_with_time_renamed),
        ["grid_lat", "grid_lon", "timestamp_hour"],
        "left"
    )
    
    print(f"📈 After enrichment: {enriched_df.count()} records")
    
    # Handle cases where no weather data was found - add default values
    enriched_df = enriched_df.withColumn(
        "weather_condition",
        when(col("weather_condition").isNull(), "Unknown").otherwise(col("weather_condition"))
    ).withColumn(
        "temperature_celsius",
        when(col("temperature_celsius").isNull(), 15.0).otherwise(col("temperature_celsius"))
    ).withColumn(
        "precipitation_mm",
        when(col("precipitation_mm").isNull(), 0.0).otherwise(col("precipitation_mm"))
    ).withColumn(
        "visibility_meters",
        when(col("visibility_meters").isNull(), 10000.0).otherwise(col("visibility_meters"))
    )
    
    # Add weather-based risk indicators
    enriched_df = enriched_df.withColumn(
        "is_adverse_weather",
        when(col("weather_condition").isin(["Rain", "Snow", "Fog", "Storm", "Hail"]), True)
        .otherwise(False)
    ).withColumn(
        "is_low_visibility",
        when(col("visibility_meters") < 1000, True)
        .otherwise(False)
    ).withColumn(
        "is_heavy_precipitation",
        when(col("precipitation_mm") > 5.0, True)
        .otherwise(False)
    )
    
    # Add temperature categories
    enriched_df = enriched_df.withColumn(
        "temperature_category",
        when(col("temperature_celsius") < 0, "Freezing")
        .when(col("temperature_celsius") < 10, "Cold")
        .when(col("temperature_celsius") < 20, "Mild")
        .when(col("temperature_celsius") < 30, "Warm")
        .otherwise("Hot")
    )
    
    return enriched_df

def save_enriched_data(enriched_df, output_path):
    """Save enriched data to HDFS."""
    print(f"💾 Saving enriched data to: {output_path}")
    
    # Write to HDFS
    enriched_df.write.mode("overwrite").parquet(output_path)
    
    # Also save locally for backup
    local_path = "/Users/pranshugupta/Desktop/traffic-hotspot-project/processed_data/accidents_with_weather"
    enriched_df.write.mode("overwrite").parquet(local_path)
    print(f"💾 Also saved locally at: {local_path}")
    
    print("✅ Enriched data saved successfully!")

def analyze_enrichment_results(enriched_df):
    """Analyze the results of weather enrichment."""
    
    print("\n📊 Weather Enrichment Analysis:")
    print("=" * 50)
    
    # Check enrichment coverage
    total_records = enriched_df.count()
    records_with_weather = enriched_df.filter(col("weather_condition") != "Unknown").count()
    coverage_percentage = (records_with_weather / total_records) * 100
    
    print(f"📈 Total records: {total_records:,}")
    print(f"🌤️  Records with weather data: {records_with_weather:,}")
    print(f"📊 Coverage: {coverage_percentage:.1f}%")
    
    # Weather condition distribution
    print("\n🌦️  Weather condition distribution:")
    weather_dist = enriched_df.groupBy("weather_condition").count().orderBy("count", ascending=False)
    weather_dist.show()
    
    # Adverse weather analysis
    print("\n⚠️  Adverse weather conditions:")
    adverse_weather = enriched_df.filter(col("is_adverse_weather") == True).count()
    print(f"🚨 Accidents in adverse weather: {adverse_weather:,} ({adverse_weather/total_records*100:.1f}%)")
    
    # Low visibility analysis
    low_visibility = enriched_df.filter(col("is_low_visibility") == True).count()
    print(f"🌫️  Accidents in low visibility: {low_visibility:,} ({low_visibility/total_records*100:.1f}%)")
    
    # Temperature analysis
    print("\n🌡️  Temperature distribution:")
    temp_dist = enriched_df.groupBy("temperature_category").count().orderBy("count", ascending=False)
    temp_dist.show()
    
    # Sample enriched records
    print("\n👀 Sample enriched records:")
    enriched_df.select(
        "collision_index", "timestamp", "latitude", "longitude",
        "weather_condition", "temperature_celsius", "precipitation_mm",
        "is_adverse_weather", "is_low_visibility"
    ).show(10, truncate=False)

def main():
    """Main function to enrich accident data with weather."""
    
    print("🌦️  Traffic Accident Weather Enrichment")
    print("=" * 50)
    
    # Create Spark session
    spark = create_spark_session()
    print("✅ Spark session created successfully!")
    
    try:
        # Define paths
        accident_path = "/Users/pranshugupta/Desktop/traffic-hotspot-project/processed_data/processed/accidents_clean"
        weather_path = "/Users/pranshugupta/Desktop/traffic-hotspot-project/processed_data/weather_synthetic.parquet"
        output_path = "/Users/pranshugupta/Desktop/traffic-hotspot-project/processed_data/processed/accidents_enriched"
        
        # Load data
        accident_df = load_accident_data(spark, accident_path)
        weather_df = load_weather_data(spark, weather_path)
        
        # Enrich accident data with weather
        enriched_df = enrich_accidents_with_weather(accident_df, weather_df)
        
        # Analyze results
        analyze_enrichment_results(enriched_df)
        
        # Save enriched data
        save_enriched_data(enriched_df, output_path)
        
        print("\n🎉 Weather enrichment completed successfully!")
        print(f"📁 Enriched data available at: {output_path}")
        
    except Exception as e:
        print(f"❌ Error during enrichment: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
