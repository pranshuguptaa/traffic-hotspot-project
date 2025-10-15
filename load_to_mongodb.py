#!/usr/bin/env python3
"""
Load hotspot results to MongoDB with geospatial indexing.
This script transforms hotspot data into MongoDB documents optimized for
geospatial queries and creates appropriate indexes.
"""

import os
import sys
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError
import pandas as pd
from pathlib import Path

def connect_to_mongodb(connection_string="mongodb://mongo:27017"):
    """Connect to MongoDB and return client and database."""
    print(f"🔗 Connecting to MongoDB at: {connection_string}")
    
    try:
        client = MongoClient(connection_string, serverSelectionTimeoutMS=5000)
        # Test connection
        client.admin.command('ping')
        print("✅ Successfully connected to MongoDB")
        
        # Get database
        db = client.traffic_safety
        return client, db
        
    except (ConnectionFailure, ServerSelectionTimeoutError) as e:
        print(f"❌ Failed to connect to MongoDB: {e}")
        print("💡 Make sure MongoDB container is running: docker-compose up -d mongo")
        sys.exit(1)
    except Exception as e:
        print(f"❌ Unexpected error connecting to MongoDB: {e}")
        sys.exit(1)

def load_hotspot_data_from_parquet(parquet_path):
    """Load hotspot data from Parquet file."""
    print(f"📊 Loading hotspot data from: {parquet_path}")
    
    try:
        # Try to load from HDFS first, then local backup
        if os.path.exists(parquet_path):
            df = pd.read_parquet(parquet_path)
        else:
            # Try local backup
            local_path = "/Users/pranshugupta/Desktop/traffic-hotspot-project/processed_data/hotspots"
            if os.path.exists(local_path):
                df = pd.read_parquet(local_path)
                print(f"📁 Loaded from local backup: {local_path}")
            else:
                print(f"❌ No hotspot data found at {parquet_path} or {local_path}")
                return None
        
        print(f"📈 Loaded {len(df)} hotspot records")
        return df
        
    except Exception as e:
        print(f"❌ Error loading hotspot data: {e}")
        return None

def transform_to_mongodb_documents(df):
    """Transform DataFrame to MongoDB document format."""
    print("🔄 Transforming data to MongoDB document format...")
    
    documents = []
    
    for _, row in df.iterrows():
        # Create geospatial point (longitude, latitude for MongoDB)
        location = {
            "type": "Point",
            "coordinates": [float(row['centroid_lon']), float(row['centroid_lat'])]
        }
        
        # Create severity breakdown
        severity_breakdown = {
            "fatal": int(row.get('fatal_accidents', 0)),
            "serious": int(row.get('serious_accidents', 0)),
            "slight": int(row.get('slight_accidents', 0))
        }
        
        # Create dominant conditions
        dominant_conditions = {
            "time_of_day": row.get('dominant_time_description', 'Unknown'),
            "day_of_week": int(row.get('dominant_day', 1)),
            "weather": row.get('dominant_weather', 'Unknown'),
            "time_category": row.get('dominant_time_category', 'Unknown')
        }
        
        # Create risk indicators
        risk_indicators = {
            "weekend_percentage": float(row.get('weekend_percentage', 0)),
            "adverse_weather_percentage": float(row.get('adverse_weather_percentage', 0)),
            "severity_score": float(row.get('severity_score_normalized', 0)),
            "frequency_score": float(row.get('frequency_score_normalized', 0))
        }
        
        # Create document
        document = {
            "hotspot_id": row['hotspot_id'],
            "cluster_id": int(row['cluster_id']),
            "location": location,
            "risk_score": float(row['risk_score']),
            "total_accidents": int(row['total_accidents']),
            "severity_breakdown": severity_breakdown,
            "dominant_conditions": dominant_conditions,
            "risk_indicators": risk_indicators,
            "last_calculated": datetime.now(),
            "metadata": {
                "created_at": datetime.now(),
                "data_source": "traffic_hotspot_analysis",
                "version": "1.0"
            }
        }
        
        documents.append(document)
    
    print(f"📄 Created {len(documents)} MongoDB documents")
    return documents

def create_geospatial_indexes(db):
    """Create geospatial and other indexes for optimal query performance."""
    print("🗂️  Creating MongoDB indexes...")
    
    collection = db.hotspots
    
    try:
        # Create 2dsphere index for geospatial queries
        collection.create_index([("location", "2dsphere")])
        print("✅ Created 2dsphere index on location field")
        
        # Create compound index for risk score and total accidents
        collection.create_index([("risk_score", -1), ("total_accidents", -1)])
        print("✅ Created compound index on risk_score and total_accidents")
        
        # Create index on hotspot_id for fast lookups
        collection.create_index("hotspot_id", unique=True)
        print("✅ Created unique index on hotspot_id")
        
        # Create index on dominant weather conditions
        collection.create_index("dominant_conditions.weather")
        print("✅ Created index on dominant weather conditions")
        
        # Create index on time category
        collection.create_index("dominant_conditions.time_category")
        print("✅ Created index on time category")
        
        # List all indexes
        indexes = collection.list_indexes()
        print(f"\n📋 All indexes in hotspots collection:")
        for index in indexes:
            print(f"   - {index['name']}: {index['key']}")
            
    except Exception as e:
        print(f"❌ Error creating indexes: {e}")

def load_documents_to_mongodb(db, documents):
    """Load documents into MongoDB collection."""
    print("💾 Loading documents to MongoDB...")
    
    collection = db.hotspots
    
    try:
        # Clear existing data
        result = collection.delete_many({})
        print(f"🗑️  Cleared {result.deleted_count} existing documents")
        
        # Insert new documents
        if documents:
            result = collection.insert_many(documents)
            print(f"✅ Inserted {len(result.inserted_ids)} documents")
            
            # Verify insertion
            count = collection.count_documents({})
            print(f"📊 Total documents in collection: {count}")
        else:
            print("⚠️  No documents to insert")
            
    except Exception as e:
        print(f"❌ Error loading documents to MongoDB: {e}")
        raise

def test_geospatial_queries(db):
    """Test geospatial queries to verify functionality."""
    print("\n🔍 Testing geospatial queries...")
    
    collection = db.hotspots
    
    try:
        # Query 1: Find hotspots within a bounding box (London area)
        london_bbox = {
            "location": {
                "$geoWithin": {
                    "$box": [
                        [-0.5, 51.3],  # Southwest corner
                        [0.2, 51.7]    # Northeast corner
                    ]
                }
            }
        }
        
        london_hotspots = collection.find(london_bbox).limit(5)
        london_count = collection.count_documents(london_bbox)
        print(f"🏙️  Hotspots in London area: {london_count}")
        
        # Query 2: Find hotspots near a specific point (within 10km)
        central_london = {
            "location": {
                "$near": {
                    "$geometry": {
                        "type": "Point",
                        "coordinates": [-0.1276, 51.5074]  # Central London
                    },
                    "$maxDistance": 10000  # 10km in meters
                }
            }
        }
        
        nearby_hotspots = list(collection.find(central_london).limit(3))
        print(f"📍 Hotspots near Central London: {len(nearby_hotspots)}")
        
        # Query 3: Top 10 highest risk hotspots
        top_risk = list(collection.find().sort("risk_score", -1).limit(10))
        print(f"🏆 Top 10 highest risk hotspots:")
        for hotspot in top_risk:
            print(f"   {hotspot['hotspot_id']}: Risk {hotspot['risk_score']:.1f} | "
                  f"{hotspot['total_accidents']} accidents | "
                  f"{hotspot['dominant_conditions']['weather']}")
        
        # Query 4: Hotspots by weather condition
        weather_stats = collection.aggregate([
            {"$group": {
                "_id": "$dominant_conditions.weather",
                "count": {"$sum": 1},
                "avg_risk": {"$avg": "$risk_score"}
            }},
            {"$sort": {"count": -1}}
        ])
        
        print(f"\n🌦️  Hotspots by weather condition:")
        for stat in weather_stats:
            print(f"   {stat['_id']}: {stat['count']} hotspots, avg risk {stat['avg_risk']:.1f}")
            
    except Exception as e:
        print(f"❌ Error testing geospatial queries: {e}")

def create_sample_queries_file():
    """Create a file with sample MongoDB queries."""
    queries_content = """
# MongoDB Sample Queries for Traffic Hotspots

## 1. Find all hotspots with risk score > 8
db.hotspots.find({"risk_score": {"$gt": 8}}).sort({"risk_score": -1})

## 2. Find hotspots within 5km of a specific location
db.hotspots.find({
  "location": {
    "$near": {
      "$geometry": {
        "type": "Point",
        "coordinates": [-0.1276, 51.5074]  // Central London
      },
      "$maxDistance": 5000  // 5km in meters
    }
  }
})

## 3. Find hotspots in a bounding box
db.hotspots.find({
  "location": {
    "$geoWithin": {
      "$box": [
        [-0.5, 51.3],  // Southwest corner
        [0.2, 51.7]    // Northeast corner
      ]
    }
  }
})

## 4. Find hotspots with adverse weather conditions
db.hotspots.find({
  "dominant_conditions.weather": {
    "$in": ["Rain", "Snow", "Fog", "Storm"]
  }
})

## 5. Aggregate hotspots by weather condition
db.hotspots.aggregate([
  {
    "$group": {
      "_id": "$dominant_conditions.weather",
      "count": {"$sum": 1},
      "avg_risk": {"$avg": "$risk_score"},
      "total_accidents": {"$sum": "$total_accidents"}
    }
  },
  {"$sort": {"count": -1}}
])

## 6. Find high-risk hotspots in evening rush hour
db.hotspots.find({
  "risk_score": {"$gt": 7},
  "dominant_conditions.time_category": "Evening"
})

## 7. Count hotspots by risk category
db.hotspots.aggregate([
  {
    "$bucket": {
      "groupBy": "$risk_score",
      "boundaries": [0, 2, 4, 6, 8, 10],
      "default": "Other",
      "output": {
        "count": {"$sum": 1},
        "avg_accidents": {"$avg": "$total_accidents"}
      }
    }
  }
])
"""
    
    queries_file = Path("/Users/pranshugupta/Desktop/traffic-hotspot-project/mongodb_queries.md")
    with open(queries_file, 'w') as f:
        f.write(queries_content)
    
    print(f"📝 Sample queries saved to: {queries_file}")

def main():
    """Main function to load hotspot data to MongoDB."""
    
    print("🍃 MongoDB Hotspot Data Loader")
    print("=" * 50)
    
    # Connect to MongoDB
    client, db = connect_to_mongodb()
    
    try:
        # Load hotspot data
        hotspot_df = load_hotspot_data_from_parquet("/Users/pranshugupta/Desktop/traffic-hotspot-project/processed_data/hotspots")
        
        if hotspot_df is None:
            print("❌ No hotspot data available to load")
            return
        
        # Transform to MongoDB documents
        documents = transform_to_mongodb_documents(hotspot_df)
        
        # Load to MongoDB
        load_documents_to_mongodb(db, documents)
        
        # Create indexes
        create_geospatial_indexes(db)
        
        # Test queries
        test_geospatial_queries(db)
        
        # Create sample queries file
        create_sample_queries_file()
        
        print("\n🎉 MongoDB loading completed successfully!")
        print("📊 Data is now available for geospatial queries")
        print("🔍 Use the sample queries in mongodb_queries.md to explore the data")
        
    except Exception as e:
        print(f"❌ Error during MongoDB loading: {e}")
        raise
    finally:
        client.close()

if __name__ == "__main__":
    main()
