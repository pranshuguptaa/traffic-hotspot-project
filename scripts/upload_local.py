#!/usr/bin/env python3
"""
Simple script to copy data to local processed_data directory.
This is a workaround for HDFS connectivity issues.
"""

import os
import shutil
from pathlib import Path

def upload_to_local(local_file_path, target_path):
    """
    Copy a local file to the processed_data directory.
    
    Args:
        local_file_path (str): Path to the local file to copy
        target_path (str): Target path in processed_data directory
    
    Returns:
        bool: True if copy successful, False otherwise
    """
    try:
        # Check if local file exists
        if not os.path.exists(local_file_path):
            print(f"❌ Error: Local file {local_file_path} does not exist")
            return False
            
        # Create target directory if it doesn't exist
        target_dir = os.path.dirname(target_path)
        os.makedirs(target_dir, exist_ok=True)
        print(f"📁 Creating directory: {target_dir}")
        
        # Copy file to target
        shutil.copy2(local_file_path, target_path)
        print(f"📤 Copied {local_file_path} to {target_path}")
        print(f"✅ Successfully uploaded to {target_path}")
        return True
            
    except Exception as e:
        print(f"❌ Upload failed: {e}")
        return False

def main():
    """Main function to upload accident data."""
    print("🚀 Starting local upload process...")
    
    # Define paths
    project_root = Path(__file__).parent.parent
    local_file = project_root / "data" / "accidents_2023.csv"
    target_path = project_root / "processed_data" / "raw" / "accidents_2023.csv"
    
    print(f"📂 Project root: {project_root}")
    print(f"📄 Local file: {local_file}")
    print(f"🎯 Target destination: {target_path}")
    
    # Upload the file
    success = upload_to_local(str(local_file), str(target_path))
    
    if success:
        print("🎉 Local upload completed successfully!")
        print(f"📊 Data is now available at: {target_path}")
    else:
        print("💥 Local upload failed!")
        exit(1)

if __name__ == "__main__":
    main()
