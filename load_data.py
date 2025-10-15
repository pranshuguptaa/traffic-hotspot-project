import os
# Unset conflicting Hadoop environment variables
os.environ.pop('HADOOP_HOME', None)
os.environ.pop('HADOOP_CONF_DIR', None)
os.environ['JAVA_HOME'] = '/opt/homebrew/opt/openjdk@17'

from pyspark.sql import SparkSession

def main():
    """
    Main function to initialize Spark, load data, and perform basic inspection.
    """
    # Initialize a Spark Session
    # The master is set to the name of our Spark master container in docker-compose
    spark = SparkSession.builder \
        .appName("RoadAccidentDataLoad") \
        .master("local[*]") \
        .getOrCreate()

    print("✅ Spark Session Created successfully!")

    # Define the path to our data file inside the container
    # This path works because we mapped our project folder to /app
    file_path = "/Users/pranshugupta/traffic-hotspot-project/data/accidents_2023.csv"

    # Read the CSV file into a Spark DataFrame
    # header=True tells Spark to use the first row as the column names
    # inferSchema=True tells Spark to automatically guess the data type of each column
    accidents_df = spark.read.csv(file_path, header=True, inferSchema=True)

    print(f"📄 Successfully loaded {accidents_df.count()} rows.")

    # Let's inspect the data
    print("🔎 Here is the schema (column names and data types):")
    accidents_df.printSchema()

    print("👀 And here are the first 5 rows of the data:")
    accidents_df.show(5)

    # Stop the Spark session to release resources
    spark.stop()

if __name__ == '__main__':
    main()