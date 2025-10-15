#!/usr/bin/env python3
"""
Identify traffic accident hotspots using DBSCAN clustering.
This script performs geospatial clustering on accident data to identify
high-risk areas and calculates risk scores based on frequency and severity.
"""

import os
os.environ['JAVA_HOME'] = '/opt/homebrew/opt/openjdk@17'

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, max as spark_max, min as spark_min, 
                                when, lit, concat, row_number, desc, asc
from pyspark.sql.window import Window
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
import numpy as np
from sklearn.cluster import DBSCAN
from sklearn.preprocessing import StandardScaler
import pandas as pd

def create_spark_session():
    """Create Spark session configured for cluster processing."""
    return SparkSession.builder \
        .appName("HotspotIdentification") \
        .master("spark://spark-master:7077") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .getOrCreate()

def load_enriched_data(spark, data_path):
    """Load enriched accident data with weather information."""
    print(f"📊 Loading enriched accident data from: {data_path}")
    
    df = spark.read.parquet(data_path)
    print(f"📈 Loaded {df.count()} enriched accident records")
    
    # Show sample data
    print("👀 Sample enriched data:")
    df.select("collision_index", "timestamp", "latitude", "longitude", 
              "collision_severity", "weather_condition", "temperature_celsius").show(5, truncate=False)
    
    return df

def prepare_data_for_clustering(df):
    """Prepare accident data for DBSCAN clustering."""
    print("🔧 Preparing data for clustering...")
    
    # Select relevant columns and filter out null coordinates
    clustering_data = df.select(
        "collision_index", "latitude", "longitude", "collision_severity",
        "weather_condition", "timestamp", "hour_of_day", "day_of_week",
        "is_weekend", "time_of_day_category", "is_adverse_weather"
    ).filter(
        col("latitude").isNotNull() & col("longitude").isNotNull()
    )
    
    print(f"📍 {clustering_data.count()} records with valid coordinates")
    
    # Convert to Pandas for DBSCAN (since DBSCAN is not available in Spark MLlib)
    pandas_df = clustering_data.toPandas()
    print(f"🐼 Converted to Pandas DataFrame: {pandas_df.shape}")
    
    return pandas_df

def perform_dbscan_clustering(pandas_df, eps=0.005, min_samples=10):
    """
    Perform DBSCAN clustering on accident locations.
    
    Args:
        pandas_df: Pandas DataFrame with accident data
        eps: Maximum distance between two samples for one to be considered in the neighborhood
        min_samples: Minimum number of samples in a neighborhood for a core point
    
    Returns:
        DataFrame with cluster labels
    """
    print(f"🔍 Performing DBSCAN clustering (eps={eps}, min_samples={min_samples})...")
    
    # Prepare coordinates for clustering
    coordinates = pandas_df[['latitude', 'longitude']].values
    
    # Apply DBSCAN clustering
    dbscan = DBSCAN(eps=eps, min_samples=min_samples, metric='haversine')
    cluster_labels = dbscan.fit_predict(coordinates)
    
    # Add cluster labels to the dataframe
    pandas_df['cluster_label'] = cluster_labels
    
    # Count clusters and noise points
    n_clusters = len(set(cluster_labels)) - (1 if -1 in cluster_labels else 0)
    n_noise = list(cluster_labels).count(-1)
    
    print(f"🎯 Found {n_clusters} clusters and {n_noise} noise points")
    print(f"📊 Cluster distribution:")
    cluster_counts = pd.Series(cluster_labels).value_counts().sort_index()
    print(cluster_counts.head(10))
    
    return pandas_df

def calculate_hotspot_metrics(pandas_df):
    """Calculate metrics for each identified hotspot."""
    print("📊 Calculating hotspot metrics...")
    
    # Filter out noise points (cluster_label = -1)
    clustered_data = pandas_df[pandas_df['cluster_label'] != -1].copy()
    
    if len(clustered_data) == 0:
        print("⚠️  No clusters found!")
        return pd.DataFrame()
    
    # Group by cluster and calculate metrics
    hotspot_metrics = []
    
    for cluster_id in clustered_data['cluster_label'].unique():
        cluster_data = clustered_data[clustered_data['cluster_label'] == cluster_id]
        
        # Basic metrics
        total_accidents = len(cluster_data)
        
        # Calculate centroid
        centroid_lat = cluster_data['latitude'].mean()
        centroid_lon = cluster_data['longitude'].mean()
        
        # Severity analysis
        severity_counts = cluster_data['collision_severity'].value_counts()
        fatal_count = severity_counts.get(1, 0)  # Assuming 1 = Fatal
        serious_count = severity_counts.get(2, 0)   # Assuming 2 = Serious
        slight_count = severity_counts.get(3, 0)   # Assuming 3 = Slight
        
        # Calculate severity-weighted score
        severity_weights = {1: 3, 2: 2, 3: 1}  # Fatal=3, Serious=2, Slight=1
        severity_weighted_score = sum(
            severity_counts.get(severity, 0) * weight 
            for severity, weight in severity_weights.items()
        )
        
        # Weather analysis
        weather_counts = cluster_data['weather_condition'].value_counts()
        dominant_weather = weather_counts.index[0] if len(weather_counts) > 0 else "Unknown"
        
        # Time analysis
        hour_counts = cluster_data['hour_of_day'].value_counts()
        dominant_hour = hour_counts.index[0] if len(hour_counts) > 0 else 12
        
        day_counts = cluster_data['day_of_week'].value_counts()
        dominant_day = day_counts.index[0] if len(day_counts) > 0 else 1
        
        # Weekend analysis
        weekend_accidents = cluster_data['is_weekend'].sum()
        weekend_percentage = (weekend_accidents / total_accidents) * 100
        
        # Adverse weather analysis
        adverse_weather_accidents = cluster_data['is_adverse_weather'].sum()
        adverse_weather_percentage = (adverse_weather_accidents / total_accidents) * 100
        
        # Time category analysis
        time_category_counts = cluster_data['time_of_day_category'].value_counts()
        dominant_time_category = time_category_counts.index[0] if len(time_category_counts) > 0 else "Unknown"
        
        hotspot_metrics.append({
            'cluster_id': cluster_id,
            'hotspot_id': f"HS_{cluster_id:03d}",
            'centroid_lat': centroid_lat,
            'centroid_lon': centroid_lon,
            'total_accidents': total_accidents,
            'fatal_accidents': fatal_count,
            'serious_accidents': serious_count,
            'slight_accidents': slight_count,
            'severity_weighted_score': severity_weighted_score,
            'dominant_weather': dominant_weather,
            'dominant_hour': dominant_hour,
            'dominant_day': dominant_day,
            'weekend_percentage': weekend_percentage,
            'adverse_weather_percentage': adverse_weather_percentage,
            'dominant_time_category': dominant_time_category
        })
    
    metrics_df = pd.DataFrame(hotspot_metrics)
    print(f"🎯 Calculated metrics for {len(metrics_df)} hotspots")
    
    return metrics_df

def calculate_risk_scores(metrics_df):
    """Calculate normalized risk scores for hotspots."""
    print("📊 Calculating risk scores...")
    
    if len(metrics_df) == 0:
        return metrics_df
    
    # Normalize severity weighted score (0-10 scale)
    max_severity_score = metrics_df['severity_weighted_score'].max()
    min_severity_score = metrics_df['severity_weighted_score'].min()
    
    if max_severity_score > min_severity_score:
        metrics_df['severity_score_normalized'] = (
            (metrics_df['severity_weighted_score'] - min_severity_score) / 
            (max_severity_score - min_severity_score) * 10
        )
    else:
        metrics_df['severity_score_normalized'] = 5.0
    
    # Normalize accident frequency (0-10 scale)
    max_accidents = metrics_df['total_accidents'].max()
    min_accidents = metrics_df['total_accidents'].min()
    
    if max_accidents > min_accidents:
        metrics_df['frequency_score_normalized'] = (
            (metrics_df['total_accidents'] - min_accidents) / 
            (max_accidents - min_accidents) * 10
        )
    else:
        metrics_df['frequency_score_normalized'] = 5.0
    
    # Calculate combined risk score (weighted average)
    metrics_df['risk_score'] = (
        metrics_df['severity_score_normalized'] * 0.6 + 
        metrics_df['frequency_score_normalized'] * 0.4
    )
    
    # Round risk score to 1 decimal place
    metrics_df['risk_score'] = metrics_df['risk_score'].round(1)
    
    # Sort by risk score
    metrics_df = metrics_df.sort_values('risk_score', ascending=False).reset_index(drop=True)
    
    print("🎯 Risk scores calculated and hotspots ranked")
    print(f"📊 Risk score range: {metrics_df['risk_score'].min():.1f} - {metrics_df['risk_score'].max():.1f}")
    
    return metrics_df

def create_dominant_conditions_summary(metrics_df):
    """Create a summary of dominant conditions for each hotspot."""
    print("📋 Creating dominant conditions summary...")
    
    def create_time_description(hour, day, time_category):
        """Create a human-readable time description."""
        day_names = {1: "Sunday", 2: "Monday", 3: "Tuesday", 4: "Wednesday", 
                    5: "Thursday", 6: "Friday", 7: "Saturday"}
        
        day_name = day_names.get(day, "Unknown")
        
        if time_category == "Evening" and 17 <= hour <= 19:
            return f"Evening Rush Hour ({hour:02d}:00-{hour+2:02d}:00)"
        elif time_category == "Morning" and 7 <= hour <= 9:
            return f"Morning Rush Hour ({hour:02d}:00-{hour+2:02d}:00)"
        else:
            return f"{time_category} ({hour:02d}:00)"
    
    metrics_df['dominant_time_description'] = metrics_df.apply(
        lambda row: create_time_description(
            row['dominant_hour'], row['dominant_day'], row['dominant_time_category']
        ), axis=1
    )
    
    return metrics_df

def save_hotspot_results(spark, metrics_df, output_path):
    """Save hotspot results to HDFS."""
    print(f"💾 Saving hotspot results to: {output_path}")
    
    # Convert back to Spark DataFrame
    spark_df = spark.createDataFrame(metrics_df)
    
    # Add timestamp for when analysis was performed
    from pyspark.sql.functions import current_timestamp
    spark_df = spark_df.withColumn("last_calculated", current_timestamp())
    
    # Write to HDFS
    spark_df.write.mode("overwrite").parquet(output_path)
    
    # Also save locally for backup
    local_path = "/Users/pranshugupta/Desktop/traffic-hotspot-project/processed_data/hotspots"
    spark_df.write.mode("overwrite").parquet(local_path)
    print(f"💾 Also saved locally at: {local_path}")
    
    print("✅ Hotspot results saved successfully!")

def analyze_hotspot_results(metrics_df):
    """Analyze and display hotspot results."""
    print("\n🎯 Hotspot Analysis Results:")
    print("=" * 60)
    
    if len(metrics_df) == 0:
        print("⚠️  No hotspots identified!")
        return
    
    print(f"🎯 Total hotspots identified: {len(metrics_df)}")
    print(f"📊 Total accidents in hotspots: {metrics_df['total_accidents'].sum()}")
    print(f"🚨 Fatal accidents in hotspots: {metrics_df['fatal_accidents'].sum()}")
    print(f"⚠️  Serious accidents in hotspots: {metrics_df['serious_accidents'].sum()}")
    
    print(f"\n📈 Risk Score Statistics:")
    print(f"   Highest risk score: {metrics_df['risk_score'].max():.1f}")
    print(f"   Lowest risk score: {metrics_df['risk_score'].min():.1f}")
    print(f"   Average risk score: {metrics_df['risk_score'].mean():.1f}")
    
    print(f"\n🏆 Top 10 Highest Risk Hotspots:")
    top_10 = metrics_df.head(10)
    for idx, row in top_10.iterrows():
        print(f"   {row['hotspot_id']}: Risk {row['risk_score']:.1f} | "
              f"{row['total_accidents']} accidents | "
              f"{row['dominant_weather']} | {row['dominant_time_description']}")
    
    print(f"\n🌦️  Weather Conditions in Hotspots:")
    weather_dist = metrics_df['dominant_weather'].value_counts()
    for weather, count in weather_dist.items():
        print(f"   {weather}: {count} hotspots")
    
    print(f"\n⏰ Time Patterns in Hotspots:")
    time_dist = metrics_df['dominant_time_category'].value_counts()
    for time_cat, count in time_dist.items():
        print(f"   {time_cat}: {count} hotspots")

def main():
    """Main function to identify traffic accident hotspots."""
    
    print("🎯 Traffic Accident Hotspot Identification")
    print("=" * 50)
    
    # Create Spark session
    spark = create_spark_session()
    print("✅ Spark session created successfully!")
    
    try:
        # Define paths
        enriched_data_path = "hdfs://namenode:9000/data/enriched/accidents_with_weather"
        output_path = "hdfs://namenode:9000/data/results/hotspots"
        
        # Load enriched accident data
        enriched_df = load_enriched_data(spark, enriched_data_path)
        
        # Prepare data for clustering
        pandas_df = prepare_data_for_clustering(enriched_df)
        
        if len(pandas_df) == 0:
            print("❌ No valid data for clustering!")
            return
        
        # Perform DBSCAN clustering
        clustered_df = perform_dbscan_clustering(pandas_df, eps=0.005, min_samples=10)
        
        # Calculate hotspot metrics
        metrics_df = calculate_hotspot_metrics(clustered_df)
        
        if len(metrics_df) == 0:
            print("⚠️  No hotspots identified with current parameters!")
            print("💡 Try reducing min_samples or increasing eps for more clusters")
            return
        
        # Calculate risk scores
        metrics_df = calculate_risk_scores(metrics_df)
        
        # Create dominant conditions summary
        metrics_df = create_dominant_conditions_summary(metrics_df)
        
        # Analyze results
        analyze_hotspot_results(metrics_df)
        
        # Save results
        save_hotspot_results(spark, metrics_df, output_path)
        
        print("\n🎉 Hotspot identification completed successfully!")
        print(f"📁 Results available at: {output_path}")
        
    except Exception as e:
        print(f"❌ Error during hotspot identification: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
