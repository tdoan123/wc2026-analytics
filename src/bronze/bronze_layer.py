import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name

def process_bronze():
    # 1. Initialize Spark Session
    spark = SparkSession.builder \
        .appName("WC2026_Bronze_Layer") \
        .getOrCreate()

    # Create output directory if it doesn't exist
    os.makedirs("output/bronze", exist_ok=True)

    datasets = [
        "fans", 
        "ticket_purchases", 
        "venue_visits", 
        "transit_usage", 
        "merchant_spending"
    ]

    for dataset in datasets:
        print(f"Processing bronze layer for {dataset}...")
        
        # Paths
        input_path = f"data/raw/{dataset}.csv"
        output_path = f"output/bronze/{dataset}"

        # 2. Read the Raw CSV
        df = spark.read.csv(input_path, header=True, inferSchema=True)

        # 3. Add ingestion metadata columns
        df_bronze = df \
            .withColumn("ingested_at", current_timestamp()) \
            .withColumn("source_file", input_file_name())

        # 4. Write exactly as-is to Parquet
        df_bronze.write.parquet(output_path, mode="overwrite")
        
        print(f"Successfully wrote {df_bronze.count()} rows to {output_path}")

    print("Bronze layer processing complete.")
    spark.stop()

if __name__ == "__main__":
    process_bronze()
