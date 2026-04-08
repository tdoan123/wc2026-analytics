import os
import json
import pandas as pd
from pyspark.sql import SparkSession

def process_sql():
    print("Initializing SQL Analytics...")
    spark = SparkSession.builder.appName("WC2026_SQL_Analytics").getOrCreate()
    os.makedirs("output/sql", exist_ok=True)
    os.makedirs("output/dashboard_data", exist_ok=True)

    print("Loading Gold Tables...")
    try:
        match_revenue = spark.read.parquet("output/gold/match_revenue")
        fan_segments = spark.read.parquet("output/gold/fan_segments")
        venue_performance = spark.read.parquet("output/gold/venue_performance")
        daily_trends = spark.read.parquet("output/gold/daily_trends")
        
        match_revenue.createOrReplaceTempView("match_revenue")
        fan_segments.createOrReplaceTempView("fan_segments")
        venue_performance.createOrReplaceTempView("venue_performance")
        daily_trends.createOrReplaceTempView("daily_trends")
    except Exception as e:
        print(f"Error loading Gold tables. Ensure gold_layer.py ran successfully. {e}")
        return

    # 1. Top Matches by Revenue
    top_matches = spark.sql("""
        SELECT match_id, total_revenue, avg_ticket_price, tickets_sold 
        FROM match_revenue 
        ORDER BY total_revenue DESC
    """)
    top_matches.toPandas().to_csv("output/sql/top_matches.csv", index=False)

    # 2. Daily Trends Export
    trends = spark.sql("SELECT * FROM daily_trends ORDER BY date ASC")
    trends_pd = trends.toPandas()
    trends_pd.to_csv("output/sql/daily_trends.csv", index=False)

    # 3. Venue Performance
    venues = spark.sql("SELECT * FROM venue_performance ORDER BY total_visits DESC")
    venues_pd = venues.toPandas()
    venues_pd.to_csv("output/sql/venue_performance.csv", index=False)

    # Compile Dashboard Data
    print("Compiling JSON for Dashboard...")
    
    # Calculate KPIs
    kpi_revenue = match_revenue.agg({"total_revenue": "sum"}).collect()[0][0]
    kpi_fans = match_revenue.agg({"unique_fans": "sum"}).collect()[0][0]
    kpi_visits = venue_performance.agg({"total_visits": "sum"}).collect()[0][0]
    
    # We'll map matches so the bar chart knows what to plot
    match_pd = top_matches.toPandas()
    
    dashboard_data = {
        "kpis": {
            "total_revenue": float(kpi_revenue) if kpi_revenue else 0,
            "total_fans": int(kpi_fans) if kpi_fans else 0,
            "total_visits": int(kpi_visits) if kpi_visits else 0
        },
        "charts": {
            "matches": {
                "labels": match_pd['match_id'].tolist(),
                "revenue": match_pd['total_revenue'].tolist()
            },
            "trends": {
                "labels": trends_pd['date'].astype(str).tolist(),
                "daily_spend": trends_pd['total_daily_spend'].tolist()
            },
            "venues": {
                "labels": venues_pd['venue'].tolist(),
                "visits": venues_pd['total_visits'].tolist()
            }
        }
    }
    
    # Pull reports directly from the file system for the dashboard
    reports = []
    if os.path.exists("output/reports"):
        for file in os.listdir("output/reports"):
            if file.endswith(".json"):
                with open(os.path.join("output/reports", file), "r") as f:
                    reports.append(json.load(f))
                    
    dashboard_data["sponsor_reports"] = reports

    with open("output/dashboard_data/dashboard.json", "w") as f:
        json.dump(dashboard_data, f, indent=4)
        
    print("Saved output/dashboard_data/dashboard.json")
    print("SQL Analytics complete.")
    spark.stop()

if __name__ == "__main__":
    process_sql()
