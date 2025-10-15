#!/usr/bin/env python3
"""
Validate pipeline results and run data quality checks.
This script performs comprehensive validation of the traffic hotspot analysis pipeline
including data quality checks, performance tests, and sample queries.
"""

import os
import sys
import subprocess
import time
from datetime import datetime
from pathlib import Path
import pandas as pd
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure

class PipelineValidator:
    """Validates the complete traffic hotspot analysis pipeline."""
    
    def __init__(self):
        self.project_root = Path(__file__).parent
        self.validation_results = {}
        self.start_time = datetime.now()
        
    def log_validation(self, test_name, status, details=""):
        """Log validation test results."""
        timestamp = datetime.now().strftime("%H:%M:%S")
        status_icon = "✅" if status else "❌"
        print(f"[{timestamp}] {status_icon} {test_name}: {'PASS' if status else 'FAIL'}")
        if details:
            print(f"    {details}")
        
        self.validation_results[test_name] = {
            "status": status,
            "details": details,
            "timestamp": timestamp
        }
    
    def check_docker_containers(self):
        """Validate that all required Docker containers are running."""
        print("\n🐳 Checking Docker Containers...")
        
        required_containers = [
            "namenode", "datanode", "spark-master", "spark-worker",
            "hive-metastore", "hive-server", "mongo"
        ]
        
        try:
            result = subprocess.run(
                "docker ps --format '{{.Names}}'", 
                shell=True, capture_output=True, text=True
            )
            running_containers = result.stdout.strip().split('\n')
            
            all_running = True
            for container in required_containers:
                if container not in running_containers:
                    self.log_validation(
                        f"Container {container}", 
                        False, 
                        "Container not running"
                    )
                    all_running = False
                else:
                    self.log_validation(f"Container {container}", True)
            
            return all_running
            
        except Exception as e:
            self.log_validation("Docker Container Check", False, str(e))
            return False
    
    def check_hdfs_data(self):
        """Validate HDFS data availability and structure."""
        print("\n📁 Checking HDFS Data...")
        
        hdfs_paths = [
            "/data/raw/accidents_2023.csv",
            "/data/raw/weather_synthetic.parquet",
            "/data/processed/accidents_clean",
            "/data/enriched/accidents_with_weather",
            "/data/results/hotspots"
        ]
        
        all_paths_exist = True
        
        for path in hdfs_paths:
            try:
                # Check if path exists in HDFS
                cmd = f"docker exec namenode hadoop fs -test -e {path}"
                result = subprocess.run(cmd, shell=True, capture_output=True)
                
                if result.returncode == 0:
                    # Get file size
                    size_cmd = f"docker exec namenode hadoop fs -du -h {path}"
                    size_result = subprocess.run(size_cmd, shell=True, capture_output=True, text=True)
                    size_info = size_result.stdout.strip()
                    
                    self.log_validation(f"HDFS Path {path}", True, size_info)
                else:
                    self.log_validation(f"HDFS Path {path}", False, "Path not found")
                    all_paths_exist = False
                    
            except Exception as e:
                self.log_validation(f"HDFS Path {path}", False, str(e))
                all_paths_exist = False
        
        return all_paths_exist
    
    def check_hive_tables(self):
        """Validate Hive table creation and data accessibility."""
        print("\n🗄️  Checking Hive Tables...")
        
        try:
            # Test Hive connection and table existence
            hive_cmd = """
            docker exec hive-server hive -e "
            USE traffic_safety;
            SHOW TABLES;
            SELECT COUNT(*) FROM accidents_enriched;
            SELECT COUNT(*) FROM hotspots;
            "
            """
            
            result = subprocess.run(hive_cmd, shell=True, capture_output=True, text=True)
            
            if result.returncode == 0:
                output = result.stdout
                if "accidents_enriched" in output and "hotspots" in output:
                    self.log_validation("Hive Tables", True, "Tables exist and accessible")
                    return True
                else:
                    self.log_validation("Hive Tables", False, "Tables not found in output")
                    return False
            else:
                self.log_validation("Hive Tables", False, f"Hive query failed: {result.stderr}")
                return False
                
        except Exception as e:
            self.log_validation("Hive Tables", False, str(e))
            return False
    
    def check_mongodb_data(self):
        """Validate MongoDB data and geospatial indexes."""
        print("\n🍃 Checking MongoDB Data...")
        
        try:
            # Connect to MongoDB
            client = MongoClient("mongodb://mongo:27017", serverSelectionTimeoutMS=5000)
            client.admin.command('ping')
            
            db = client.traffic_safety
            collection = db.hotspots
            
            # Check document count
            doc_count = collection.count_documents({})
            if doc_count > 0:
                self.log_validation("MongoDB Documents", True, f"{doc_count} documents found")
            else:
                self.log_validation("MongoDB Documents", False, "No documents found")
                return False
            
            # Check geospatial index
            indexes = list(collection.list_indexes())
            has_2dsphere = any("2dsphere" in str(index.get("key", {})) for index in indexes)
            
            if has_2dsphere:
                self.log_validation("MongoDB Geospatial Index", True, "2dsphere index found")
            else:
                self.log_validation("MongoDB Geospatial Index", False, "2dsphere index not found")
                return False
            
            # Test geospatial query
            test_query = {
                "location": {
                    "$near": {
                        "$geometry": {
                            "type": "Point",
                            "coordinates": [-0.1276, 51.5074]
                        },
                        "$maxDistance": 10000
                    }
                }
            }
            
            nearby_count = collection.count_documents(test_query)
            self.log_validation("MongoDB Geospatial Query", True, f"{nearby_count} nearby hotspots found")
            
            client.close()
            return True
            
        except ConnectionFailure:
            self.log_validation("MongoDB Connection", False, "Cannot connect to MongoDB")
            return False
        except Exception as e:
            self.log_validation("MongoDB Data", False, str(e))
            return False
    
    def check_data_quality(self):
        """Perform data quality checks on the results."""
        print("\n🔍 Checking Data Quality...")
        
        try:
            # Check local backup files
            local_hotspots = self.project_root / "processed_data" / "hotspots"
            if local_hotspots.exists():
                df = pd.read_parquet(local_hotspots)
                
                # Check for required columns
                required_columns = [
                    "hotspot_id", "risk_score", "total_accidents", 
                    "centroid_lat", "centroid_lon", "dominant_weather"
                ]
                
                missing_columns = [col for col in required_columns if col not in df.columns]
                if not missing_columns:
                    self.log_validation("Hotspot Data Schema", True, f"All required columns present")
                else:
                    self.log_validation("Hotspot Data Schema", False, f"Missing columns: {missing_columns}")
                    return False
                
                # Check data ranges
                if df['risk_score'].min() >= 0 and df['risk_score'].max() <= 10:
                    self.log_validation("Risk Score Range", True, f"Range: {df['risk_score'].min():.1f} - {df['risk_score'].max():.1f}")
                else:
                    self.log_validation("Risk Score Range", False, "Risk scores outside expected range 0-10")
                    return False
                
                # Check for null values in critical fields
                null_counts = df[required_columns].isnull().sum()
                if null_counts.sum() == 0:
                    self.log_validation("Data Completeness", True, "No null values in critical fields")
                else:
                    self.log_validation("Data Completeness", False, f"Null values found: {null_counts.to_dict()}")
                    return False
                
                # Check coordinate validity (UK bounds)
                valid_coords = (
                    (df['centroid_lat'] >= 49.8) & (df['centroid_lat'] <= 60.9) &
                    (df['centroid_lon'] >= -8.2) & (df['centroid_lon'] <= 1.8)
                ).all()
                
                if valid_coords:
                    self.log_validation("Coordinate Validity", True, "All coordinates within UK bounds")
                else:
                    self.log_validation("Coordinate Validity", False, "Some coordinates outside UK bounds")
                    return False
                
                return True
            else:
                self.log_validation("Local Data Files", False, "Hotspot data file not found")
                return False
                
        except Exception as e:
            self.log_validation("Data Quality Check", False, str(e))
            return False
    
    def run_performance_tests(self):
        """Run performance tests on the pipeline components."""
        print("\n⚡ Running Performance Tests...")
        
        performance_results = {}
        
        # Test 1: Hive query performance
        try:
            start_time = time.time()
            hive_cmd = """
            docker exec hive-server hive -e "
            USE traffic_safety;
            SELECT COUNT(*) FROM accidents_enriched;
            "
            """
            result = subprocess.run(hive_cmd, shell=True, capture_output=True, text=True)
            hive_time = time.time() - start_time
            
            if result.returncode == 0 and hive_time < 120:  # 2 minutes
                self.log_validation("Hive Query Performance", True, f"Query completed in {hive_time:.1f}s")
                performance_results["hive_query_time"] = hive_time
            else:
                self.log_validation("Hive Query Performance", False, f"Query took {hive_time:.1f}s (expected < 120s)")
                performance_results["hive_query_time"] = hive_time
                
        except Exception as e:
            self.log_validation("Hive Query Performance", False, str(e))
            performance_results["hive_query_time"] = None
        
        # Test 2: MongoDB geospatial query performance
        try:
            start_time = time.time()
            client = MongoClient("mongodb://mongo:27017", serverSelectionTimeoutMS=5000)
            db = client.traffic_safety
            collection = db.hotspots
            
            # Test geospatial query
            query = {
                "location": {
                    "$near": {
                        "$geometry": {
                            "type": "Point",
                            "coordinates": [-0.1276, 51.5074]
                        },
                        "$maxDistance": 5000
                    }
                }
            }
            
            list(collection.find(query).limit(10))
            mongo_time = time.time() - start_time
            
            if mongo_time < 0.2:  # 200ms
                self.log_validation("MongoDB Geospatial Performance", True, f"Query completed in {mongo_time*1000:.1f}ms")
                performance_results["mongo_query_time"] = mongo_time
            else:
                self.log_validation("MongoDB Geospatial Performance", False, f"Query took {mongo_time*1000:.1f}ms (expected < 200ms)")
                performance_results["mongo_query_time"] = mongo_time
            
            client.close()
            
        except Exception as e:
            self.log_validation("MongoDB Geospatial Performance", False, str(e))
            performance_results["mongo_query_time"] = None
        
        return performance_results
    
    def run_sample_queries(self):
        """Run sample analytical queries to validate functionality."""
        print("\n📊 Running Sample Queries...")
        
        try:
            # Sample Hive queries
            hive_queries = [
                "SELECT COUNT(*) as total_accidents FROM accidents_enriched",
                "SELECT COUNT(*) as total_hotspots FROM hotspots",
                "SELECT weather_conditions, COUNT(*) as count FROM accidents_enriched GROUP BY weather_conditions ORDER BY count DESC LIMIT 5",
                "SELECT hotspot_id, risk_score, total_accidents FROM hotspots ORDER BY risk_score DESC LIMIT 5"
            ]
            
            for i, query in enumerate(hive_queries, 1):
                try:
                    hive_cmd = f'docker exec hive-server hive -e "USE traffic_safety; {query}"'
                    result = subprocess.run(hive_cmd, shell=True, capture_output=True, text=True)
                    
                    if result.returncode == 0:
                        self.log_validation(f"Hive Query {i}", True, "Query executed successfully")
                    else:
                        self.log_validation(f"Hive Query {i}", False, f"Query failed: {result.stderr}")
                except Exception as e:
                    self.log_validation(f"Hive Query {i}", False, str(e))
            
            # Sample MongoDB queries
            try:
                client = MongoClient("mongodb://mongo:27017", serverSelectionTimeoutMS=5000)
                db = client.traffic_safety
                collection = db.hotspots
                
                # Query 1: Top 5 highest risk hotspots
                top_risk = list(collection.find().sort("risk_score", -1).limit(5))
                self.log_validation("MongoDB Query 1", True, f"Found {len(top_risk)} high-risk hotspots")
                
                # Query 2: Weather distribution
                weather_stats = list(collection.aggregate([
                    {"$group": {"_id": "$dominant_conditions.weather", "count": {"$sum": 1}}},
                    {"$sort": {"count": -1}}
                ]))
                self.log_validation("MongoDB Query 2", True, f"Weather stats: {len(weather_stats)} categories")
                
                # Query 3: Geospatial query
                nearby = list(collection.find({
                    "location": {
                        "$near": {
                            "$geometry": {"type": "Point", "coordinates": [-0.1276, 51.5074]},
                            "$maxDistance": 10000
                        }
                    }
                }).limit(3))
                self.log_validation("MongoDB Query 3", True, f"Found {len(nearby)} nearby hotspots")
                
                client.close()
                
            except Exception as e:
                self.log_validation("MongoDB Sample Queries", False, str(e))
                
        except Exception as e:
            self.log_validation("Sample Queries", False, str(e))
    
    def generate_validation_report(self):
        """Generate a comprehensive validation report."""
        print("\n📋 Generating Validation Report...")
        
        total_tests = len(self.validation_results)
        passed_tests = sum(1 for result in self.validation_results.values() if result["status"])
        failed_tests = total_tests - passed_tests
        
        report_content = f"""
# Traffic Hotspot Pipeline Validation Report

**Validation Date:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
**Total Tests:** {total_tests}
**Passed:** {passed_tests}
**Failed:** {failed_tests}
**Success Rate:** {(passed_tests/total_tests)*100:.1f}%

## Test Results:

"""
        
        for test_name, result in self.validation_results.items():
            status = "✅ PASS" if result["status"] else "❌ FAIL"
            report_content += f"### {test_name}: {status}\n"
            if result["details"]:
                report_content += f"**Details:** {result['details']}\n"
            report_content += f"**Timestamp:** {result['timestamp']}\n\n"
        
        report_content += f"""
## Summary:

"""
        
        if failed_tests == 0:
            report_content += """
🎉 **All validation tests passed!**

The traffic hotspot analysis pipeline is working correctly:
- ✅ All Docker containers are running
- ✅ Data is properly stored in HDFS, Hive, and MongoDB
- ✅ Data quality checks passed
- ✅ Performance requirements met
- ✅ Sample queries executed successfully

**Next Steps:**
1. Use the identified hotspots for traffic safety analysis
2. Run additional analytical queries as needed
3. Consider building a visualization dashboard
4. Set up automated pipeline scheduling
"""
        else:
            report_content += f"""
⚠️ **{failed_tests} validation tests failed**

**Issues to Address:**
"""
            for test_name, result in self.validation_results.items():
                if not result["status"]:
                    report_content += f"- {test_name}: {result['details']}\n"
            
            report_content += """
**Recommended Actions:**
1. Check Docker container logs for errors
2. Verify data pipeline execution
3. Re-run failed components
4. Contact support if issues persist
"""
        
        # Save report
        report_file = self.project_root / "validation_report.md"
        with open(report_file, 'w') as f:
            f.write(report_content)
        
        print(f"📄 Validation report saved to: {report_file}")
        
        return failed_tests == 0
    
    def run_complete_validation(self):
        """Run all validation tests."""
        print("🔍 Traffic Hotspot Pipeline Validation")
        print("=" * 50)
        
        # Run all validation tests
        self.check_docker_containers()
        self.check_hdfs_data()
        self.check_hive_tables()
        self.check_mongodb_data()
        self.check_data_quality()
        self.run_performance_tests()
        self.run_sample_queries()
        
        # Generate report
        success = self.generate_validation_report()
        
        return success

def main():
    """Main function to run pipeline validation."""
    
    print("🔍 Traffic Hotspot Pipeline Validator")
    print("=" * 50)
    
    validator = PipelineValidator()
    
    try:
        success = validator.run_complete_validation()
        
        if success:
            print("\n🎉 All validation tests passed!")
            print("✅ Your traffic hotspot analysis pipeline is working correctly!")
        else:
            print("\n❌ Some validation tests failed!")
            print("📋 Check the validation report for details")
            print("🔧 Fix the issues and re-run validation")
            
    except KeyboardInterrupt:
        print("\n⏹️  Validation interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"\n💥 Unexpected error during validation: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
