#!/usr/bin/env python3
"""
Create Hive external tables over Parquet data in HDFS.
This script sets up data warehousing tables for analytical queries.
"""

import os
os.environ['JAVA_HOME'] = '/opt/homebrew/opt/openjdk@17'

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

def create_spark_session():
    """Create Spark session with Hive support."""
    return SparkSession.builder \
        .appName("HiveTableCreation") \
        .master("spark://spark-master:7077") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("hive.metastore.uris", "thrift://hive-metastore:9083") \
        .enableHiveSupport() \
        .getOrCreate()

def create_database(spark, database_name="traffic_safety"):
    """Create Hive database if it doesn't exist."""
    print(f"🗄️  Creating database: {database_name}")
    
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database_name}")
    spark.sql(f"USE {database_name}")
    print(f"✅ Database '{database_name}' created/verified")

def create_accidents_table(spark, table_name="accidents_enriched"):
    """Create external table for enriched accident data."""
    print(f"📊 Creating table: {table_name}")
    
    # Drop table if exists
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    
    # Create external table
    create_table_sql = f"""
    CREATE EXTERNAL TABLE {table_name} (
        collision_index STRING,
        longitude DOUBLE,
        latitude DOUBLE,
        timestamp TIMESTAMP,
        day_of_week INT,
        hour_of_day INT,
        month INT,
        year INT,
        is_weekend BOOLEAN,
        time_of_day_category STRING,
        collision_severity INT,
        weather_conditions STRING,
        road_surface_conditions STRING,
        light_conditions STRING,
        temperature_celsius DOUBLE,
        precipitation_mm DOUBLE,
        visibility_meters DOUBLE,
        is_adverse_weather BOOLEAN,
        is_low_visibility BOOLEAN,
        is_heavy_precipitation BOOLEAN,
        temperature_category STRING,
        grid_lat DOUBLE,
        grid_lon DOUBLE,
        timestamp_hour TIMESTAMP
    )
    STORED AS PARQUET
    LOCATION 'hdfs://namenode:9000/data/enriched/accidents_with_weather'
    """
    
    spark.sql(create_table_sql)
    print(f"✅ Table '{table_name}' created successfully")
    
    # Verify table creation
    count_sql = f"SELECT COUNT(*) as record_count FROM {table_name}"
    result = spark.sql(count_sql).collect()[0]
    print(f"📊 Table contains {result['record_count']} records")

def create_hotspots_table(spark, table_name="hotspots"):
    """Create external table for hotspot results."""
    print(f"🎯 Creating table: {table_name}")
    
    # Drop table if exists
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    
    # Create external table
    create_table_sql = f"""
    CREATE EXTERNAL TABLE {table_name} (
        cluster_id INT,
        hotspot_id STRING,
        centroid_lat DOUBLE,
        centroid_lon DOUBLE,
        total_accidents INT,
        fatal_accidents INT,
        serious_accidents INT,
        slight_accidents INT,
        severity_weighted_score DOUBLE,
        dominant_weather STRING,
        dominant_hour INT,
        dominant_day INT,
        weekend_percentage DOUBLE,
        adverse_weather_percentage DOUBLE,
        dominant_time_category STRING,
        severity_score_normalized DOUBLE,
        frequency_score_normalized DOUBLE,
        risk_score DOUBLE,
        dominant_time_description STRING,
        last_calculated TIMESTAMP
    )
    STORED AS PARQUET
    LOCATION 'hdfs://namenode:9000/data/results/hotspots'
    """
    
    spark.sql(create_table_sql)
    print(f"✅ Table '{table_name}' created successfully")
    
    # Verify table creation
    count_sql = f"SELECT COUNT(*) as hotspot_count FROM {table_name}"
    result = spark.sql(count_sql).collect()[0]
    print(f"🎯 Table contains {result['hotspot_count']} hotspots")

def create_partitioned_accidents_table(spark, table_name="accidents_partitioned"):
    """Create partitioned table for better query performance."""
    print(f"📊 Creating partitioned table: {table_name}")
    
    # Drop table if exists
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    
    # Create partitioned external table
    create_table_sql = f"""
    CREATE EXTERNAL TABLE {table_name} (
        collision_index STRING,
        longitude DOUBLE,
        latitude DOUBLE,
        timestamp TIMESTAMP,
        day_of_week INT,
        hour_of_day INT,
        collision_severity INT,
        weather_conditions STRING,
        road_surface_conditions STRING,
        light_conditions STRING,
        temperature_celsius DOUBLE,
        precipitation_mm DOUBLE,
        visibility_meters DOUBLE,
        is_adverse_weather BOOLEAN,
        is_low_visibility BOOLEAN,
        is_heavy_precipitation BOOLEAN,
        temperature_category STRING,
        grid_lat DOUBLE,
        grid_lon DOUBLE,
        timestamp_hour TIMESTAMP
    )
    PARTITIONED BY (year INT, month INT)
    STORED AS PARQUET
    LOCATION 'hdfs://namenode:9000/data/enriched/accidents_with_weather_partitioned'
    """
    
    spark.sql(create_table_sql)
    print(f"✅ Partitioned table '{table_name}' created successfully")

def run_sample_queries(spark):
    """Run sample analytical queries to test the tables."""
    print("\n🔍 Running sample analytical queries...")
    
    # Query 1: Top 10 hotspots by risk score
    print("\n1️⃣ Top 10 Hotspots by Risk Score:")
    top_hotspots_sql = """
    SELECT hotspot_id, risk_score, total_accidents, dominant_weather, dominant_time_description
    FROM hotspots 
    ORDER BY risk_score DESC 
    LIMIT 10
    """
    spark.sql(top_hotspots_sql).show(10, truncate=False)
    
    # Query 2: Weather conditions analysis
    print("\n2️⃣ Weather Conditions in Accidents:")
    weather_analysis_sql = """
    SELECT weather_conditions, COUNT(*) as accident_count,
           AVG(risk_score) as avg_risk_score
    FROM accidents_enriched a
    JOIN hotspots h ON (
        ABS(a.latitude - h.centroid_lat) < 0.01 AND 
        ABS(a.longitude - h.centroid_lon) < 0.01
    )
    GROUP BY weather_conditions
    ORDER BY accident_count DESC
    """
    spark.sql(weather_analysis_sql).show(10, truncate=False)
    
    # Query 3: Time patterns analysis
    print("\n3️⃣ Time Patterns in Accidents:")
    time_analysis_sql = """
    SELECT time_of_day_category, day_of_week, COUNT(*) as accident_count
    FROM accidents_enriched
    GROUP BY time_of_day_category, day_of_week
    ORDER BY accident_count DESC
    LIMIT 10
    """
    spark.sql(time_analysis_sql).show(10, truncate=False)
    
    # Query 4: Severity analysis by weather
    print("\n4️⃣ Accident Severity by Weather Conditions:")
    severity_weather_sql = """
    SELECT weather_conditions, 
           SUM(CASE WHEN collision_severity = 1 THEN 1 ELSE 0 END) as fatal,
           SUM(CASE WHEN collision_severity = 2 THEN 1 ELSE 0 END) as serious,
           SUM(CASE WHEN collision_severity = 3 THEN 1 ELSE 0 END) as slight
    FROM accidents_enriched
    GROUP BY weather_conditions
    ORDER BY fatal DESC
    """
    spark.sql(severity_weather_sql).show(10, truncate=False)
    
    # Query 5: Hotspot risk distribution
    print("\n5️⃣ Hotspot Risk Score Distribution:")
    risk_distribution_sql = """
    SELECT 
        CASE 
            WHEN risk_score >= 8 THEN 'Very High (8-10)'
            WHEN risk_score >= 6 THEN 'High (6-8)'
            WHEN risk_score >= 4 THEN 'Medium (4-6)'
            WHEN risk_score >= 2 THEN 'Low (2-4)'
            ELSE 'Very Low (0-2)'
        END as risk_category,
        COUNT(*) as hotspot_count
    FROM hotspots
    GROUP BY 
        CASE 
            WHEN risk_score >= 8 THEN 'Very High (8-10)'
            WHEN risk_score >= 6 THEN 'High (6-8)'
            WHEN risk_score >= 4 THEN 'Medium (4-6)'
            WHEN risk_score >= 2 THEN 'Low (2-4)'
            ELSE 'Very Low (0-2)'
        END
    ORDER BY hotspot_count DESC
    """
    spark.sql(risk_distribution_sql).show(10, truncate=False)

def create_views(spark):
    """Create useful views for common queries."""
    print("\n📋 Creating analytical views...")
    
    # View 1: High-risk hotspots
    high_risk_view_sql = """
    CREATE OR REPLACE VIEW high_risk_hotspots AS
    SELECT * FROM hotspots 
    WHERE risk_score >= 7.0
    ORDER BY risk_score DESC
    """
    spark.sql(high_risk_view_sql)
    print("✅ Created view: high_risk_hotspots")
    
    # View 2: Weather-related accidents
    weather_accidents_view_sql = """
    CREATE OR REPLACE VIEW weather_accidents AS
    SELECT * FROM accidents_enriched
    WHERE is_adverse_weather = true OR is_low_visibility = true
    """
    spark.sql(weather_accidents_view_sql)
    print("✅ Created view: weather_accidents")
    
    # View 3: Weekend accidents
    weekend_accidents_view_sql = """
    CREATE OR REPLACE VIEW weekend_accidents AS
    SELECT * FROM accidents_enriched
    WHERE is_weekend = true
    """
    spark.sql(weekend_accidents_view_sql)
    print("✅ Created view: weekend_accidents")

def main():
    """Main function to create Hive tables and run sample queries."""
    
    print("🗄️  Hive Data Warehouse Setup")
    print("=" * 50)
    
    # Create Spark session with Hive support
    spark = create_spark_session()
    print("✅ Spark session with Hive support created!")
    
    try:
        # Create database
        create_database(spark, "traffic_safety")
        
        # Create tables
        create_accidents_table(spark, "accidents_enriched")
        create_hotspots_table(spark, "hotspots")
        create_partitioned_accidents_table(spark, "accidents_partitioned")
        
        # Create analytical views
        create_views(spark)
        
        # Run sample queries
        run_sample_queries(spark)
        
        print("\n🎉 Hive data warehouse setup completed successfully!")
        print("📊 Tables created:")
        print("   - accidents_enriched: Enriched accident data with weather")
        print("   - hotspots: Identified accident hotspots with risk scores")
        print("   - accidents_partitioned: Partitioned version for better performance")
        print("\n📋 Views created:")
        print("   - high_risk_hotspots: Hotspots with risk score >= 7.0")
        print("   - weather_accidents: Accidents in adverse weather conditions")
        print("   - weekend_accidents: Weekend accident records")
        
        print("\n💡 You can now run analytical queries using:")
        print("   - Hive CLI: docker exec -it hive-server hive")
        print("   - Spark SQL: spark.sql('SELECT * FROM traffic_safety.hotspots')")
        print("   - Beeline: docker exec -it hive-server beeline -u jdbc:hive2://localhost:10000")
        
    except Exception as e:
        print(f"❌ Error during Hive setup: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
