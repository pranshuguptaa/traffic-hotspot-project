import os
os.environ['JAVA_HOME'] = '/opt/homebrew/opt/openjdk@17'

from pyspark.sql import SparkSession

# Create a simple test script
spark = SparkSession.builder \
    .appName("SimpleTest") \
    .master("local[*]") \
    .getOrCreate()

print("✅ Spark Session Created successfully!")
print(f'Spark Version: {spark.version}')

# Test loading the CSV file
try:
    df = spark.read.csv("/app/data/accidents_2023.csv", header=True, inferSchema=True)
    print(f"✅ Successfully loaded {df.count()} rows from CSV file")
    print("Columns:", df.columns[:5], "...")  # Show first 5 columns
    df.show(3)
except Exception as e:
    print(f"❌ Error loading CSV file: {e}")

spark.stop()
print("✅ Script completed successfully!")
