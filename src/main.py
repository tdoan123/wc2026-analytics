import os
import subprocess
import sys

def run_script(script_path):
    print(f"\n{'='*50}\nRUNNING: {script_path}\n{'='*50}")
    # Run the script using the current python executable
    result = subprocess.run([sys.executable, script_path])
    if result.returncode != 0:
        print(f"Error executing {script_path}. Halting pipeline.")
        sys.exit(1)

def run_pipeline():
    print("Starting Vancouver WC2026 Analytics Data Lakehouse Pipeline...")
    
    # 1. Provide a hook to regenerate synthetic data if the script exists
    if os.path.exists("src/ingest/generate_synthetic.py"):
        run_script("src/ingest/generate_synthetic.py")
    else:
        print("Skipping generation: src/ingest/generate_synthetic.py not found.")

    # 2. Bronze
    run_script("src/bronze/bronze_layer.py")
    
    # 3. Silver
    run_script("src/silver/silver_layer.py")
    
    # 4. Gold
    run_script("src/gold/gold_layer.py")
    
    # 5. Association Rules
    run_script("src/analytics/association_rules.py")
    
    # 6. Ad Engine
    run_script("src/recommendations/ad_engine.py")
    
    # 7. SQL Analytics & Dashboard JSON compiler
    run_script("src/sql_analytics.py")
    
    print("\n" + "="*50)
    print("PIPELINE COMPLETE!")
    print("To view the dashboard, run: python -m http.server 8080")
    print("Then open your browser to: http://localhost:8080/dashboard/")
    print("="*50 + "\n")

if __name__ == "__main__":
    run_pipeline()
