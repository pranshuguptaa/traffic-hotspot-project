#!/usr/bin/env python3
"""
Upload raw CSV data to HDFS for processing in the traffic hotspot pipeline.
This script uploads the accidents_2023.csv file to HDFS for distributed processing.
"""

import os
import subprocess
import sys
from pathlib import Path

def upload_to_hdfs(local_file_path, hdfs_path, container_file_path=None):
    """
    Upload a local file to HDFS using hadoop fs -put command.
    
    Args:
        local_file_path (str): Path to the local file to upload
        hdfs_path (str): HDFS destination path
    """
    try:
        # Check if local file exists
        if not os.path.exists(local_file_path):
            print(f"❌ Error: Local file {local_file_path} does not exist")
            return False
            
        # Create HDFS directory if it doesn't exist
        hdfs_dir = os.path.dirname(hdfs_path)
        create_dir_cmd = f"docker exec namenode hadoop fs -mkdir -p {hdfs_dir}"
        print(f"📁 Creating HDFS directory: {hdfs_dir}")
        subprocess.run(create_dir_cmd, shell=True, check=True)
        
        # Upload file to HDFS
        file_path_to_use = container_file_path if container_file_path else local_file_path
        upload_cmd = f"docker exec namenode hadoop fs -put {file_path_to_use} {hdfs_path}"
        print(f"📤 Uploading {file_path_to_use} to {hdfs_path}")
        result = subprocess.run(upload_cmd, shell=True, capture_output=True, text=True)
        
        if result.returncode == 0:
            print(f"✅ Successfully uploaded to {hdfs_path}")
            
            # Verify upload by listing the file
            verify_cmd = f"docker exec namenode hadoop fs -ls {hdfs_path}"
            verify_result = subprocess.run(verify_cmd, shell=True, capture_output=True, text=True)
            if verify_result.returncode == 0:
                print(f"📋 File verification successful:")
                print(verify_result.stdout)
            return True
        else:
            print(f"❌ Upload failed: {result.stderr}")
            return False
            
    except subprocess.CalledProcessError as e:
        print(f"❌ Error executing HDFS command: {e}")
        return False
    except Exception as e:
        print(f"❌ Unexpected error: {e}")
        return False

def main():
    """Main function to upload accident data to HDFS."""
    print("🚀 Starting HDFS upload process...")
    
    # Define paths
    project_root = Path(__file__).parent.parent
    local_file = project_root / "data" / "accidents_2023.csv"
    hdfs_path = "/data/raw/accidents_2023.csv"
    
    # Use container path for Docker execution
    container_file_path = f"/app/data/accidents_2023.csv"
    
    print(f"📂 Project root: {project_root}")
    print(f"📄 Local file: {local_file}")
    print(f"🎯 HDFS destination: {hdfs_path}")
    
    # Check if Docker containers are running
    try:
        result = subprocess.run("docker ps --filter name=namenode --format '{{.Names}}'", 
                              shell=True, capture_output=True, text=True)
        if "namenode" not in result.stdout:
            print("❌ Error: namenode container is not running")
            print("Please start the containers with: docker-compose up -d")
            sys.exit(1)
    except Exception as e:
        print(f"❌ Error checking Docker containers: {e}")
        sys.exit(1)
    
    # Upload the file
    success = upload_to_hdfs(str(local_file), hdfs_path, container_file_path)
    
    if success:
        print("🎉 HDFS upload completed successfully!")
        print(f"📊 Data is now available at: hdfs://namenode:9000{hdfs_path}")
    else:
        print("💥 HDFS upload failed!")
        sys.exit(1)

if __name__ == "__main__":
    main()
