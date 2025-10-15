#!/usr/bin/env python3
"""
Generate synthetic weather data for traffic accident analysis.
This script creates realistic weather data that can be joined with accident records
based on timestamp and location.
"""

import os
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import random
from pathlib import Path

# Set random seed for reproducibility
np.random.seed(42)
random.seed(42)

def generate_weather_conditions():
    """Generate realistic weather conditions with UK-appropriate distributions."""
    
    # UK weather patterns (approximate probabilities)
    weather_conditions = {
        'Clear': 0.35,      # Clear skies
        'Cloudy': 0.25,     # Overcast
        'Rain': 0.20,       # Light to moderate rain
        'Fog': 0.08,        # Fog/mist
        'Snow': 0.05,       # Snow/sleet
        'Storm': 0.04,      # Heavy rain/storms
        'Hail': 0.03        # Hail/sleet
    }
    
    return np.random.choice(
        list(weather_conditions.keys()),
        p=list(weather_conditions.values())
    )

def generate_temperature(weather_condition, month):
    """Generate temperature based on weather condition and month (UK climate)."""
    
    # Base temperature by month (UK averages)
    monthly_temps = {
        1: 4, 2: 5, 3: 7, 4: 10, 5: 13, 6: 16,
        7: 18, 8: 18, 9: 15, 10: 11, 11: 7, 12: 5
    }
    
    base_temp = monthly_temps[month]
    
    # Adjust temperature based on weather condition
    weather_adjustments = {
        'Clear': 2,     # Slightly warmer on clear days
        'Cloudy': 0,    # Normal temperature
        'Rain': -1,     # Slightly cooler with rain
        'Fog': -2,     # Cooler with fog
        'Snow': -5,    # Much cooler with snow
        'Storm': -1,   # Cooler with storms
        'Hail': -3     # Cooler with hail
    }
    
    adjustment = weather_adjustments.get(weather_condition, 0)
    temp = base_temp + adjustment + np.random.normal(0, 3)  # Add some variance
    
    return round(temp, 1)

def generate_precipitation(weather_condition):
    """Generate precipitation amount based on weather condition."""
    
    precipitation_ranges = {
        'Clear': (0, 0),
        'Cloudy': (0, 0.5),
        'Rain': (1, 15),
        'Fog': (0, 0.2),
        'Snow': (0.5, 8),
        'Storm': (10, 50),
        'Hail': (0.5, 5)
    }
    
    min_precip, max_precip = precipitation_ranges.get(weather_condition, (0, 0))
    return round(np.random.uniform(min_precip, max_precip), 1)

def generate_visibility(weather_condition):
    """Generate visibility based on weather condition."""
    
    visibility_ranges = {
        'Clear': (8000, 15000),
        'Cloudy': (5000, 10000),
        'Rain': (1000, 5000),
        'Fog': (100, 1000),
        'Snow': (500, 3000),
        'Storm': (500, 2000),
        'Hail': (1000, 3000)
    }
    
    min_vis, max_vis = visibility_ranges.get(weather_condition, (1000, 10000))
    return round(np.random.uniform(min_vis, max_vis), 0)

def create_location_grid():
    """Create a grid of locations covering the UK for weather data."""
    
    # UK approximate bounds
    min_lat, max_lat = 49.8, 60.9
    min_lon, max_lon = -8.2, 1.8
    
    # Create a 20x20 grid
    lat_points = np.linspace(min_lat, max_lat, 20)
    lon_points = np.linspace(min_lon, max_lon, 20)
    
    locations = []
    for lat in lat_points:
        for lon in lon_points:
            locations.append({
                'grid_lat': round(lat, 3),
                'grid_lon': round(lon, 3)
            })
    
    return locations

def generate_weather_data():
    """Generate comprehensive weather dataset."""
    
    print("🌤️  Generating synthetic weather data...")
    
    # Date range for 2023
    start_date = datetime(2023, 1, 1)
    end_date = datetime(2023, 12, 31)
    
    # Generate hourly timestamps
    timestamps = []
    current = start_date
    while current <= end_date:
        timestamps.append(current)
        current += timedelta(hours=1)
    
    print(f"📅 Generated {len(timestamps)} hourly timestamps for 2023")
    
    # Create location grid
    locations = create_location_grid()
    print(f"🗺️  Created {len(locations)} location grid points")
    
    # Generate weather data for each timestamp and location
    weather_records = []
    
    for i, timestamp in enumerate(timestamps):
        if i % 1000 == 0:
            print(f"⏳ Processing timestamp {i+1}/{len(timestamps)}")
            
        for location in locations:
            weather_condition = generate_weather_conditions()
            temperature = generate_temperature(weather_condition, timestamp.month)
            precipitation = generate_precipitation(weather_condition)
            visibility = generate_visibility(weather_condition)
            
            weather_records.append({
                'timestamp': timestamp,
                'grid_lat': location['grid_lat'],
                'grid_lon': location['grid_lon'],
                'weather_condition': weather_condition,
                'temperature_celsius': temperature,
                'precipitation_mm': precipitation,
                'visibility_meters': visibility,
                'year': timestamp.year,
                'month': timestamp.month,
                'day': timestamp.day,
                'hour': timestamp.hour
            })
    
    print(f"📊 Generated {len(weather_records)} weather records")
    return weather_records

def save_weather_data(weather_records, output_path):
    """Save weather data to Parquet format."""
    
    print("💾 Saving weather data...")
    
    # Create DataFrame
    df = pd.DataFrame(weather_records)
    
    # Add some additional derived features
    df['is_weekend'] = df['timestamp'].dt.dayofweek >= 5
    df['season'] = df['month'].map({
        12: 'Winter', 1: 'Winter', 2: 'Winter',
        3: 'Spring', 4: 'Spring', 5: 'Spring',
        6: 'Summer', 7: 'Summer', 8: 'Summer',
        9: 'Autumn', 10: 'Autumn', 11: 'Autumn'
    })
    
    # Create time-based categories
    def categorize_time(hour):
        if 6 <= hour < 12:
            return 'Morning'
        elif 12 <= hour < 17:
            return 'Afternoon'
        elif 17 <= hour < 22:
            return 'Evening'
        else:
            return 'Night'
    
    df['time_category'] = df['hour'].apply(categorize_time)
    
    # Save to Parquet
    df.to_parquet(output_path, index=False)
    print(f"✅ Weather data saved to: {output_path}")
    print(f"📈 Dataset shape: {df.shape}")
    
    # Display sample data
    print("\n📋 Sample weather data:")
    print(df.head(10))
    
    # Display summary statistics
    print("\n📊 Weather condition distribution:")
    print(df['weather_condition'].value_counts())
    
    print("\n🌡️  Temperature statistics:")
    print(df['temperature_celsius'].describe())
    
    return df

def upload_to_hdfs(local_path, hdfs_path):
    """Upload weather data to HDFS."""
    
    print(f"📤 Uploading weather data to HDFS: {hdfs_path}")
    
    try:
        # Create HDFS directory
        hdfs_dir = os.path.dirname(hdfs_path)
        create_cmd = f"docker exec namenode hadoop fs -mkdir -p {hdfs_dir}"
        subprocess.run(create_cmd, shell=True, check=True)
        
        # Upload file
        upload_cmd = f"docker exec namenode hadoop fs -put {local_path} {hdfs_path}"
        result = subprocess.run(upload_cmd, shell=True, capture_output=True, text=True)
        
        if result.returncode == 0:
            print(f"✅ Successfully uploaded to HDFS: {hdfs_path}")
            return True
        else:
            print(f"❌ Upload failed: {result.stderr}")
            return False
            
    except Exception as e:
        print(f"❌ Error uploading to HDFS: {e}")
        return False

def main():
    """Main function to generate and save weather data."""
    
    print("🌦️  Traffic Hotspot Weather Data Generator")
    print("=" * 50)
    
    # Generate weather data
    weather_records = generate_weather_data()
    
    # Save locally first
    project_root = Path(__file__).parent
    local_output = project_root / "processed_data" / "weather_synthetic.parquet"
    local_output.parent.mkdir(exist_ok=True)
    
    df = save_weather_data(weather_records, local_output)
    
    # Upload to HDFS if containers are running
    try:
        import subprocess
        result = subprocess.run("docker ps --filter name=namenode --format '{{.Names}}'", 
                              shell=True, capture_output=True, text=True)
        if "namenode" in result.stdout:
            hdfs_path = "/data/raw/weather_synthetic.parquet"
            upload_to_hdfs(local_output, hdfs_path)
        else:
            print("ℹ️  HDFS containers not running - data saved locally only")
    except Exception as e:
        print(f"ℹ️  Could not upload to HDFS: {e}")
    
    print("\n🎉 Weather data generation completed!")
    print(f"📁 Local file: {local_output}")
    print("💡 This data will be used to enrich accident records with weather conditions")

if __name__ == "__main__":
    main()
