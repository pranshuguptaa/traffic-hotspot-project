#!/usr/bin/env python3
"""
Master pipeline orchestrator for traffic hotspot analysis.
This script runs the complete end-to-end data pipeline:
1. Upload raw data to HDFS
2. Generate synthetic weather data
3. Clean accident data
4. Enrich with weather
5. Identify hotspots with DBSCAN
6. Create Hive tables
7. Load results to MongoDB
"""

import os
import sys
import subprocess
import time
import logging
from datetime import datetime
from pathlib import Path

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('pipeline.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

class PipelineOrchestrator:
    """Orchestrates the complete traffic hotspot analysis pipeline."""
    
    def __init__(self):
        self.start_time = datetime.now()
        self.project_root = Path(__file__).parent
        self.logger = logger
        
    def log_step(self, step_name, status="STARTED"):
        """Log pipeline step with timestamp."""
        timestamp = datetime.now().strftime("%H:%M:%S")
        self.logger.info(f"[{timestamp}] {step_name}: {status}")
        
    def check_docker_containers(self):
        """Check if required Docker containers are running."""
        self.log_step("Docker Container Check")
        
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
            
            missing_containers = []
            for container in required_containers:
                if container not in running_containers:
                    missing_containers.append(container)
            
            if missing_containers:
                self.logger.error(f"❌ Missing containers: {missing_containers}")
                self.logger.info("💡 Start containers with: docker-compose up -d")
                return False
            else:
                self.logger.info("✅ All required containers are running")
                return True
                
        except Exception as e:
            self.logger.error(f"❌ Error checking containers: {e}")
            return False
    
    def run_step(self, step_name, script_path, *args):
        """Run a pipeline step and handle errors."""
        self.log_step(step_name, "STARTED")
        
        try:
            # Build command
            cmd = [sys.executable, str(script_path)] + list(args)
            
            # Run the script
            result = subprocess.run(
                cmd, 
                cwd=self.project_root,
                capture_output=True, 
                text=True,
                timeout=1800  # 30 minute timeout
            )
            
            if result.returncode == 0:
                self.log_step(step_name, "COMPLETED")
                self.logger.info(f"✅ {step_name} completed successfully")
                if result.stdout:
                    self.logger.info(f"Output: {result.stdout[-500:]}")  # Last 500 chars
                return True
            else:
                self.log_step(step_name, "FAILED")
                self.logger.error(f"❌ {step_name} failed with return code {result.returncode}")
                self.logger.error(f"Error: {result.stderr}")
                return False
                
        except subprocess.TimeoutExpired:
            self.log_step(step_name, "TIMEOUT")
            self.logger.error(f"⏰ {step_name} timed out after 30 minutes")
            return False
        except Exception as e:
            self.log_step(step_name, "ERROR")
            self.logger.error(f"❌ {step_name} failed with exception: {e}")
            return False
    
    def step_1_upload_data(self):
        """Step 1: Upload raw accident data to local storage."""
        self.log_step("Step 1: Data Upload to Local Storage")
        
        script_path = self.project_root / "scripts" / "upload_local.py"
        return self.run_step("Data Upload", script_path)
    
    def step_2_generate_weather(self):
        """Step 2: Generate synthetic weather data."""
        self.log_step("Step 2: Weather Data Generation")
        
        script_path = self.project_root / "generate_weather_data.py"
        return self.run_step("Weather Generation", script_path)
    
    def step_3_clean_data(self):
        """Step 3: Clean and process accident data."""
        self.log_step("Step 3: Data Cleaning")
        
        script_path = self.project_root / "clean_data.py"
        return self.run_step("Data Cleaning", script_path)
    
    def step_4_enrich_weather(self):
        """Step 4: Enrich accident data with weather information."""
        self.log_step("Step 4: Weather Enrichment")
        
        script_path = self.project_root / "enrich_with_weather.py"
        return self.run_step("Weather Enrichment", script_path)
    
    def step_5_identify_hotspots(self):
        """Step 5: Identify accident hotspots using DBSCAN clustering."""
        self.log_step("Step 5: Hotspot Identification")
        
        script_path = self.project_root / "identify_hotspots.py"
        return self.run_step("Hotspot Identification", script_path)
    
    def step_6_create_hive_tables(self):
        """Step 6: Create Hive tables for data warehousing."""
        self.log_step("Step 6: Hive Table Creation")
        
        script_path = self.project_root / "create_hive_tables.py"
        return self.run_step("Hive Table Creation", script_path)
    
    def step_7_load_mongodb(self):
        """Step 7: Load hotspot results to MongoDB."""
        self.log_step("Step 7: MongoDB Loading")
        
        script_path = self.project_root / "load_to_mongodb.py"
        return self.run_step("MongoDB Loading", script_path)
    
    def run_validation(self):
        """Run validation checks on the pipeline results."""
        self.log_step("Pipeline Validation")
        
        try:
            # Check if validation script exists
            validation_script = self.project_root / "validate_results.py"
            if validation_script.exists():
                return self.run_step("Validation", validation_script)
            else:
                self.logger.info("ℹ️  Validation script not found, skipping validation")
                return True
        except Exception as e:
            self.logger.error(f"❌ Validation failed: {e}")
            return False
    
    def run_complete_pipeline(self):
        """Run the complete end-to-end pipeline."""
        self.logger.info("🚀 Starting Traffic Hotspot Analysis Pipeline")
        self.logger.info("=" * 60)
        
        # Check prerequisites
        if not self.check_docker_containers():
            self.logger.error("❌ Pipeline aborted: Missing Docker containers")
            return False
        
        # Define pipeline steps
        steps = [
            ("Upload Data to Local Storage", self.step_1_upload_data),
            ("Generate Weather Data", self.step_2_generate_weather),
            ("Clean Accident Data", self.step_3_clean_data),
            ("Enrich with Weather", self.step_4_enrich_weather),
            ("Identify Hotspots", self.step_5_identify_hotspots),
            ("Create Hive Tables", self.step_6_create_hive_tables),
            ("Load to MongoDB", self.step_7_load_mongodb)
        ]
        
        # Track success/failure
        results = {}
        
        # Run each step
        for step_name, step_function in steps:
            self.logger.info(f"\n🔄 Executing: {step_name}")
            success = step_function()
            results[step_name] = success
            
            if not success:
                self.logger.error(f"❌ Pipeline failed at step: {step_name}")
                self.logger.info("🛑 Stopping pipeline due to failure")
                break
            
            # Add delay between steps
            time.sleep(2)
        
        # Run validation if all steps succeeded
        if all(results.values()):
            self.logger.info("\n✅ All pipeline steps completed successfully!")
            self.run_validation()
        
        # Generate summary report
        self.generate_summary_report(results)
        
        return all(results.values())
    
    def generate_summary_report(self, results):
        """Generate a summary report of the pipeline execution."""
        self.logger.info("\n📊 Pipeline Execution Summary")
        self.logger.info("=" * 60)
        
        total_steps = len(results)
        successful_steps = sum(results.values())
        failed_steps = total_steps - successful_steps
        
        self.logger.info(f"📈 Total Steps: {total_steps}")
        self.logger.info(f"✅ Successful: {successful_steps}")
        self.logger.info(f"❌ Failed: {failed_steps}")
        
        if failed_steps > 0:
            self.logger.info("\n❌ Failed Steps:")
            for step_name, success in results.items():
                if not success:
                    self.logger.info(f"   - {step_name}")
        
        # Calculate total runtime
        end_time = datetime.now()
        runtime = end_time - self.start_time
        self.logger.info(f"\n⏱️  Total Runtime: {runtime}")
        
        # Generate report file
        report_content = f"""
# Traffic Hotspot Pipeline Execution Report

**Execution Date:** {self.start_time.strftime('%Y-%m-%d %H:%M:%S')}
**Total Runtime:** {runtime}

## Step Results:
"""
        
        for step_name, success in results.items():
            status = "✅ SUCCESS" if success else "❌ FAILED"
            report_content += f"- {step_name}: {status}\n"
        
        report_content += f"""
## Summary:
- Total Steps: {total_steps}
- Successful: {successful_steps}
- Failed: {failed_steps}
- Success Rate: {(successful_steps/total_steps)*100:.1f}%

## Next Steps:
"""
        
        if failed_steps == 0:
            report_content += """
1. ✅ Pipeline completed successfully!
2. 📊 Data is available in HDFS, Hive, and MongoDB
3. 🔍 Run sample queries to explore the results
4. 📈 Use the identified hotspots for traffic safety analysis
"""
        else:
            report_content += """
1. ❌ Some pipeline steps failed
2. 🔧 Check the logs for error details
3. 🔄 Fix issues and re-run failed steps
4. 📞 Contact support if issues persist
"""
        
        # Save report
        report_file = self.project_root / "pipeline_report.md"
        with open(report_file, 'w') as f:
            f.write(report_content)
        
        self.logger.info(f"📄 Detailed report saved to: {report_file}")

def main():
    """Main function to run the complete pipeline."""
    
    print("🎯 Traffic Hotspot Analysis Pipeline")
    print("=" * 50)
    
    # Create orchestrator
    orchestrator = PipelineOrchestrator()
    
    try:
        # Run complete pipeline
        success = orchestrator.run_complete_pipeline()
        
        if success:
            print("\n🎉 Pipeline completed successfully!")
            print("📊 Your traffic hotspot analysis is ready!")
            print("\n📁 Data Locations:")
            print("   - HDFS: hdfs://namenode:9000/data/")
            print("   - Hive: traffic_safety database")
            print("   - MongoDB: traffic_safety.hotspots collection")
            print("\n🔍 Next Steps:")
            print("   1. Explore the data using sample queries")
            print("   2. Visualize hotspots on a map")
            print("   3. Use insights for traffic safety planning")
        else:
            print("\n❌ Pipeline failed!")
            print("📋 Check the logs for error details")
            print("🔧 Fix issues and re-run the pipeline")
            
    except KeyboardInterrupt:
        print("\n⏹️  Pipeline interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"\n💥 Unexpected error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
