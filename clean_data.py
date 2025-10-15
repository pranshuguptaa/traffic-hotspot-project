import os
# Unset conflicting Hadoop environment variables
os.environ.pop('HADOOP_HOME', None)
os.environ.pop('HADOOP_CONF_DIR', None)
os.environ['JAVA_HOME'] = '/opt/homebrew/opt/openjdk@17'

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, year, month, dayofweek, hour, concat_ws, when, lit, regexp_replace, try_to_timestamp

def clean_accident_data(input_path, output_path):
    """
    Loads raw accident data, cleans it, selects relevant columns,
    and saves the result to HDFS as a Parquet file.
    """
    spark = SparkSession.builder \
        .appName("RoadAccidentDataCleaning") \
        .master("local[*]") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()

    print("✅ Spark Session Created successfully!")

    # Load the raw CSV data with explicit schema to avoid timestamp conversion issues
    from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
    
    schema = StructType([
        StructField("collision_index", StringType(), True),
        StructField("collision_year", IntegerType(), True),
        StructField("collision_ref_no", StringType(), True),
        StructField("location_easting_osgr", StringType(), True),
        StructField("location_northing_osgr", StringType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("police_force", IntegerType(), True),
        StructField("collision_severity", IntegerType(), True),
        StructField("number_of_vehicles", IntegerType(), True),
        StructField("number_of_casualties", IntegerType(), True),
        StructField("date", StringType(), True),
        StructField("day_of_week", IntegerType(), True),
        StructField("time", StringType(), True),  # Keep as string to avoid timestamp conversion
        StructField("local_authority_district", StringType(), True),
        StructField("local_authority_ons_district", StringType(), True),
        StructField("local_authority_highway", StringType(), True),
        StructField("local_authority_highway_current", StringType(), True),
        StructField("first_road_class", IntegerType(), True),
        StructField("first_road_number", IntegerType(), True),
        StructField("road_type", IntegerType(), True),
        StructField("speed_limit", IntegerType(), True),
        StructField("junction_detail_historic", IntegerType(), True),
        StructField("junction_detail", IntegerType(), True),
        StructField("junction_control", IntegerType(), True),
        StructField("second_road_class", IntegerType(), True),
        StructField("second_road_number", IntegerType(), True),
        StructField("pedestrian_crossing_human_control_historic", IntegerType(), True),
        StructField("pedestrian_crossing_physical_facilities_historic", IntegerType(), True),
        StructField("pedestrian_crossing", IntegerType(), True),
        StructField("light_conditions", StringType(), True),
        StructField("weather_conditions", StringType(), True),
        StructField("road_surface_conditions", StringType(), True),
        StructField("special_conditions_at_site", IntegerType(), True),
        StructField("carriageway_hazards_historic", IntegerType(), True),
        StructField("carriageway_hazards", IntegerType(), True),
        StructField("urban_or_rural_area", IntegerType(), True),
        StructField("did_police_officer_attend_scene_of_accident", IntegerType(), True),
        StructField("trunk_road_flag", IntegerType(), True),
        StructField("lsoa_of_accident_location", StringType(), True),
        StructField("enhanced_severity_collision", IntegerType(), True),
        StructField("collision_injury_based", IntegerType(), True),
        StructField("collision_adjusted_severity_serious", DoubleType(), True),
        StructField("collision_adjusted_severity_slight", DoubleType(), True)
    ])
    
    df = spark.read.csv(input_path, header=True, schema=schema)
    print(f"📄 Loaded {df.count()} raw records.")

    # 1. Select only the columns we need for hotspot analysis
    columns_to_keep = [
        "collision_index",
        "longitude",
        "latitude",
        "date",
        "time",
        "day_of_week",
        "collision_severity",
        "weather_conditions",
        "road_surface_conditions",
        "light_conditions"
    ]
    df_selected = df.select(*columns_to_keep)
    print("✂️ Selected relevant columns.")

    # 2. Handle missing or invalid data and validate GPS coordinates
    df_filtered = df_selected.na.drop(subset=["longitude", "latitude"])
    
    # Filter for valid UK coordinates (approximate bounds)
    df_filtered = df_filtered.filter(
        (col("latitude") >= 49.8) & (col("latitude") <= 60.9) &
        (col("longitude") >= -8.2) & (col("longitude") <= 1.8)
    )
    print(f"🧹 Filtered out records with missing/invalid GPS data. {df_filtered.count()} records remaining.")

    # 3. Enhanced Feature Engineering
    # Handle timestamp parsing with error tolerance using try_to_timestamp
    df_transformed = df_filtered.withColumn(
        "timestamp",
        try_to_timestamp(concat_ws(" ", col("date"), col("time")), lit("dd/MM/yyyy HH:mm"))
    ).filter(col("timestamp").isNotNull())  # Filter out invalid timestamps
    
    # Add temporal features
    df_final = (df_transformed
        .withColumn("hour_of_day", hour(col("timestamp")))
        .withColumn("day_of_week", dayofweek(col("timestamp")))
        .withColumn("month", month(col("timestamp")))
        .withColumn("year", year(col("timestamp")))
        .withColumn("is_weekend", when(col("day_of_week").isin([1, 7]), True).otherwise(False))
    )
    
    # Add time of day categories
    df_final = df_final.withColumn(
        "time_of_day_category",
        when(col("hour_of_day").between(6, 11), "Morning")
        .when(col("hour_of_day").between(12, 16), "Afternoon")
        .when(col("hour_of_day").between(17, 21), "Evening")
        .otherwise("Night")
    )
    
    # Standardize categorical values
    df_final = df_final.withColumn(
        "weather_conditions",
        when(col("weather_conditions") == "Fine no high winds", "Clear")
        .when(col("weather_conditions") == "Raining no high winds", "Rain")
        .when(col("weather_conditions") == "Snowing no high winds", "Snow")
        .when(col("weather_conditions") == "Fog or mist", "Fog")
        .when(col("weather_conditions") == "Other", "Other")
        .otherwise(col("weather_conditions"))
    )
    
    print("✨ Engineered new features: timestamp, hour_of_day, day_of_week, month, year, is_weekend, time_of_day_category")
    
    print("👀 Here is a sample of the clean and transformed data:")
    df_final.show(5, truncate=False)

    # 4. Save the clean data to HDFS as Parquet
    df_final.write.mode("overwrite").parquet(output_path)
    print(f"💾 Clean data saved to HDFS at: {output_path}")
    
    # Also save locally for backup
    local_output_path = "/Users/pranshugupta/traffic-hotspot-project/processed_data/accidents_clean"
    df_final.write.mode("overwrite").parquet(local_output_path)
    print(f"💾 Clean data also saved locally at: {local_output_path}")

    spark.stop()

if __name__ == '__main__':
    # Use local paths for processing
    raw_data_path = "/Users/pranshugupta/Desktop/traffic-hotspot-project/data/accidents_2023.csv"
    clean_data_output_path = "/Users/pranshugupta/Desktop/traffic-hotspot-project/processed_data/processed/accidents_clean"
    clean_accident_data(raw_data_path, clean_data_output_path)