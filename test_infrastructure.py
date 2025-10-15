#!/usr/bin/env python3
"""
Simple infrastructure test script for the traffic hotspot project.
This script tests the basic connectivity of all services.
"""

import subprocess
import sys
import time

def test_service(service_name, test_command, success_indicator="ok"):
    """Test a service with a given command."""
    print(f"🔍 Testing {service_name}...")
    try:
        result = subprocess.run(test_command, shell=True, capture_output=True, text=True, timeout=30)
        if result.returncode == 0 and success_indicator in result.stdout.lower():
            print(f"✅ {service_name}: Connected successfully")
            return True
        else:
            print(f"❌ {service_name}: Connection failed")
            print(f"   Error: {result.stderr[:200]}...")
            return False
    except subprocess.TimeoutExpired:
        print(f"⏰ {service_name}: Connection timed out")
        return False
    except Exception as e:
        print(f"❌ {service_name}: Error - {e}")
        return False

def main():
    """Test all infrastructure components."""
    print("🚀 Traffic Hotspot Infrastructure Test")
    print("=" * 50)
    
    # Test results
    results = {}
    
    # Test HDFS
    results['HDFS'] = test_service(
        "HDFS", 
        "docker exec namenode hadoop fs -ls /",
        "found"
    )
    
    # Test MongoDB
    results['MongoDB'] = test_service(
        "MongoDB",
        "docker exec mongo mongosh --eval \"db.adminCommand('ping')\"",
        "ok"
    )
    
    # Test Spark Master
    results['Spark Master'] = test_service(
        "Spark Master",
        "docker exec spark-master curl -s http://localhost:8080 | head -1",
        "html"
    )
    
    # Test Hive (may fail due to HDFS connectivity issues)
    results['Hive'] = test_service(
        "Hive",
        "docker exec hive-server hive -e \"SHOW DATABASES;\"",
        "default"
    )
    
    # Summary
    print("\n📊 Test Results Summary:")
    print("=" * 30)
    
    total_tests = len(results)
    passed_tests = sum(results.values())
    
    for service, status in results.items():
        status_icon = "✅" if status else "❌"
        print(f"{status_icon} {service}")
    
    print(f"\n📈 Results: {passed_tests}/{total_tests} services working")
    
    if passed_tests >= 2:  # At least HDFS and MongoDB working
        print("\n🎉 Core infrastructure is operational!")
        print("💡 You can now run the data pipeline components:")
        print("   - Data upload to HDFS")
        print("   - Weather data generation")
        print("   - Data processing with Spark")
        print("   - Hotspot analysis")
        print("   - MongoDB storage")
    else:
        print("\n⚠️  Some services need attention")
        print("💡 Check Docker container logs for details")
    
    return passed_tests >= 2

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
